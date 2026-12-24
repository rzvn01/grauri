#!/usr/bin/env python3
"""Sends the same random requests, right and wrong ones, to two versions and compares status,
answers, order and error texts. usage: regress.py <older binary> <newer binary> [rounds] [seed]
With PARTS=8, the newer one divides its collections. Every round has changes, a restart and
about 300 requests that read. Then come larger collections: requests at the same time, limits,
and the search index. LARGE is the number of points there, 0 leaves them out. PORT is the first
of four ports."""
import atexit, copy, http.client, json, os, random, re, subprocess, sys, tempfile, threading, time, uuid, warnings

# Both servers are here, but the client for gRPC would ask a proxy.
os.environ["no_proxy"] = os.environ["NO_PROXY"] = "127.0.0.1"
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")

old, new = sys.argv[1:3]
ROUNDS, SEED = (int(x) for x in (sys.argv[3:5] + ["4", "1"][len(sys.argv[3:5]):]))
PARTS, PORT, LARGE = (int(os.environ.get(k, d)) for k, d in (("PARTS", 0), ("PORT", 8450), ("LARGE", 400_000)))
KEY = "a-long-test-key"
# All that a formula says about a point that it cannot give a score to.
FAILS = re.compile(r"no value for `[^`]+` in a payload nor in `defaults`|`[^`]+` is not a (number|date|geo point)|.+ gives a value that is not finite")
R, N, CODES = random.Random(SEED), 400, 3000
WORDS = "red green blue robot arm belt motor the".split()
DENSE, NAMES = ["cos", "dot", "eu", "man", "half"], ["cos", "dot", "eu", "man", "half", "rows", "words", "plain"]
data, servers, counts, failed = [tempfile.mkdtemp(), tempfile.mkdtemp()], [None, None], {}, []
# Keys that see only some points, one of each server.
limited = []


@atexit.register
def end():
    [s.kill() for s in servers if s]


def send(i, method, path, body=None, key=KEY):
    c = http.client.HTTPConnection("127.0.0.1", PORT + 2 * i, timeout=90)
    c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", "api-key": key})
    r = c.getresponse()
    status, out = r.status, json.loads(r.read())
    c.close()
    return status, out.get("result") if status == 200 else out.get("status")


def start():
    for i, binary in enumerate((old, new)):
        env = {"GRAURI_DATA": data[i], "GRAURI_ADDRESS": f"127.0.0.1:{PORT + 2 * i}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{PORT + 2 * i + 1}", "GRAURI_API_KEY": KEY}
        if i and PARTS:
            env["GRAURI_DIVIDE"] = "1"
        servers[i] = subprocess.Popen([binary], env=env, stdout=subprocess.DEVNULL, stderr=open(data[i] + ".log", "a"))
    for i in (0, 1):
        for _ in range(600):
            assert servers[i].poll() is None, open(data[i] + ".log").read()[-500:]
            try:
                send(i, "GET", "/collections")
                break
            except OSError:
                time.sleep(0.05)


def restart():
    for s in servers:
        s.terminate()
        s.wait()
    start()


def near(a, b):
    return isinstance(a, (int, float)) and isinstance(b, (int, float)) and abs(a - b) <= 1e-5 * max(1, abs(a))


def alike(a, b, limit, everything):
    """For scores of words: older versions add them up in random order, so the last digits
    differ, and with them the order of points that are as good."""
    a, b = a["points"], b["points"]
    if len(a) != len(b) or not all(near(x["score"], y["score"]) for x, y in zip(a, b)):
        return False
    rest = lambda p: json.dumps({k: v for k, v in p.items() if k != "score"}, sort_keys=True)
    by_id = lambda rows: {str(p["id"]): p for p in rows}
    x, y = by_id(a), by_id(b)
    if len(y) != len(b):
        return False
    if len(a) == limit and x.keys() != y.keys():
        # The list was cut among points that are as good. The others must be such points too.
        x = by_id(everything()["points"])
        must = {k for k, p in by_id(a).items() if not near(p["score"], a[-1]["score"])}
        if not must <= y.keys():
            return False
    return all(k in x and rest(x[k]) == rest(p) and near(x[k]["score"], p["score"]) for k, p in y.items())


def same(kind, method, path, body=None, words=False, formula=False, only_some=False):
    keys = limited if only_some else [KEY, KEY]
    a, b = (send(i, method, path, body, keys[i]) for i in (0, 1))
    everything = lambda: send(0, method, path, {**body, "limit": 10_000}, keys[0])[1]
    return compare(kind, a, b, f"{method} {path} {json.dumps(body)[:1500]}", words and (body.get("limit"), everything), formula)


def compare(kind, a, b, what, words=False, formula=False):
    n = counts.setdefault(kind, [0, 0, 0])
    n[0] += 1
    n[1] += a[0] != 200
    n[2] += a[0] == 200 and a[1] in ([], {"points": []}, {"groups": []}, {"hits": []}, {"count": 0})
    if a == b:
        return a
    if words and a[0] == b[0] == 200 and alike(a[1], b[1], *words):
        return a
    # Older versions name any of several points that a formula fails for.
    fails = lambda x: x[0] == 400 and FAILS.fullmatch(x[1]["error"])
    if formula and fails(a) and fails(b):
        return a
    failed.append(kind)
    if len(failed) <= 20:
        print(f"DIFFERENT {kind}: {what}\n   older {str(a)[:600]}\n   newer {str(b)[:600]}", flush=True)
    return a


def together(kind, path, bodies, only_some=False):
    """Sends all of them at once, first to one server, then to the other."""
    keys, answers = limited if only_some else [KEY, KEY], []
    for i in (0, 1):
        out, begin = [None] * len(bodies), threading.Barrier(len(bodies))

        def ask(k):
            begin.wait()
            out[k] = send(i, "POST", path, bodies[k], keys[i])

        threads = [threading.Thread(target=ask, args=(k,)) for k in range(len(bodies))]
        [t.start() for t in threads], [t.join() for t in threads]
        answers.append(out)
    for body, a, b in zip(bodies, *answers):
        compare(kind, a, b, f"{len(bodies)} at once: {path} {json.dumps(body)[:500]}")


def by_grpc(kind, ask):
    """The same request through the client, for both servers. None if the client cannot say it."""
    answers = []
    for i in (0, 1):
        try:
            x = ask(QdrantClient(url=f"http://127.0.0.1:{PORT + 2 * i}", grpc_port=PORT + 2 * i + 1, prefer_grpc=True, api_key=KEY, timeout=60, check_compatibility=False))
            answers.append((200, json.loads(json.dumps(x, default=lambda o: o.model_dump() if hasattr(o, "model_dump") else str(o)))))
        except Exception as e:
            # A server that cannot be reached is no answer that could be compared.
            if not hasattr(e, "code") or e.code().name not in ("INVALID_ARGUMENT", "NOT_FOUND"):
                raise
            answers.append((e.code().name, e.details()))
    compare(kind, *answers, "over gRPC")


def model(cls, v):
    try:
        return cls.model_validate(v) if v else None
    except ValueError:
        return None


# ---------- random data ----------

often = lambda percent: R.random() * 100 < percent
some = lambda most, f: [f() for _ in range(R.randint(0, most))]
pid = lambda i: str(uuid.UUID(int=i * 7919 + 1)) if i % 3 == 0 else i
any_id = lambda most=N + 30: pid(R.randrange(most))
# Few different numbers, so that many scores are equal.
dense = lambda n=4: [R.randrange(4) - 1.5 for _ in range(n)]


def sparse():
    ids = sorted({R.randrange(12) for _ in range(R.randrange(6))})
    return {"indices": ids, "values": [R.randint(1, 3) / 2 for _ in ids]}


def vector(name):
    return sparse() if name in ("words", "plain") else [dense(3) for _ in range(R.randint(1, 3))] if name == "rows" else dense()


def payload():
    p = {"n": R.randrange(9), "city": R.choice(["Cluj", "Bonn", "Ulm"]), "text": " ".join(some(6, lambda: R.choice(WORDS))), "tags": some(3, lambda: R.choice(WORDS)),
         "price": R.randrange(6) / 4, "day": f"2026-01-0{R.randint(1, 5)}", "other": pid(R.randrange(30)), "deep": {"a": [{"b": R.randrange(3)}, {"b": R.randrange(3)}]}}
    if often(20):
        p["note"] = None
    if often(20):
        p["n"] = [R.randrange(9), R.randrange(9)]
    return p


point = lambda i: {"id": pid(i), "vector": {n: vector(n) for n in NAMES if often(85)}, "payload": payload()}


def condition(depth):
    kinds = [
        lambda: {"key": "city", "match": {"value": R.choice(["Cluj", "Bonn", "Rome"])}},
        lambda: {"key": "n", "range": {"gte": R.randrange(5), "lt": R.randint(3, 8)}},
        lambda: {"key": "tags", "match": {"any": [R.choice(WORDS), R.choice(WORDS)]}},
        lambda: {"key": "text", "match": {"text": R.choice(WORDS)}},
        lambda: {"has_id": some(40, any_id)},
        lambda: {"has_vector": R.choice(NAMES)},
        lambda: {"is_empty": {"key": "tags"}},
        lambda: {"slice": {"total": 3, "index": R.randrange(3)}},
        lambda: {"key": "price", "range": {"gt": R.randrange(6) / 4}},
        lambda: {"nested": {"key": "deep.a", "filter": {"must": [{"key": "b", "match": {"value": R.randrange(3)}}]}}},
        lambda: {"key": "day", "range": {"gte": f"2026-01-0{R.randint(1, 5)}"}},
    ]
    return filters(depth - 1) if depth and often(15) else R.choice(kinds)()


def filters(depth=2):
    f = {k: some(2, lambda: condition(depth)) for k in ("must", "should", "must_not") if often(20 if k == "must_not" else 50)}
    if often(10):
        f["min_should"] = {"min_count": R.randint(1, 2), "conditions": some(3, lambda: condition(depth))}
    return f


# ---------- random requests ----------

example = lambda using: any_id(N if often(95) else N + 200) if often(60) else vector(using)


def query(depth):
    using = R.choice(NAMES)
    q = {"using": using, "limit": R.randrange(25)}
    if often(40):
        q["filter"] = filters()
    if often(20):
        q["score_threshold"] = R.randrange(5) - 1
    if often(30):
        q["params"] = {"exact": True}
    if depth and often(40):
        q["prefetch"] = [query(depth - 1) for _ in range(R.randint(1, 3))]
        total = {"sum": ["$score", {"mult": [0.5, "$score[1]"]}, {"mult": [2.0, {"key": "city", "match": {"value": "Ulm"}}]}, "price"]}
        q["query"] = R.choice([{"fusion": "rrf"}, {"rrf": {"k": R.randint(1, 60), "weights": [2.0, 0.5, 1.0]}}, {"fusion": "dbsf"}, {"dbsf": {"weights": [0.5, 2.0, 3.0]}},
            {"formula": total, "defaults": {"$score[1]": 0.25, "$score": 1.0, "price": 0.0}}, {"formula": {"sqrt": "price"}}, {"order_by": {"key": "n", "direction": "desc"}}, example(using)])
        return q
    if often(15) and using in ("words", "plain"):
        q.setdefault("params", {})["idf"] = {"corpus": filters(1)} if often(80) else {}
    if often(8):
        q["lookup_from"] = {"collection": "o", **({"vector": using} if often(70) else {})}
    pair = lambda: {"positive": example(using), "negative": example(using)}
    kinds = [
        lambda: None,
        lambda: {"order_by": {"key": R.choice(["n", "day", "price"]), "direction": R.choice(["asc", "desc"])}},
        lambda: {"order_by": {"key": "n", "start_from": R.randrange(9)}},
        lambda: {"nearest": example(using), "mmr": {"diversity": R.randrange(5) / 4, "candidates_limit": 40}},
        lambda: {"recommend": {"positive": some(3, lambda: example(using)), "negative": some(3, lambda: example(using)), "strategy": R.choice(["average_vector", "best_score", "sum_scores"])}},
        lambda: {"nearest": {"recommend": {"positive": [example(using)]}}},
        lambda: {"discover": {"target": example(using), "context": [pair() for _ in range(R.randint(1, 3))]}},
        lambda: {"context": [pair() for _ in range(R.randint(1, 3))]},
        lambda: {"relevance_feedback": {"target": example(using), "feedback": [{"example": example(using), "score": R.randrange(4)} for _ in range(R.randint(1, 3))],
                                        "strategy": {"naive": {"a": 1.0, "b": 0.5, "c": 0.25}}}},
        lambda: example(using),
    ]
    q["query"] = R.choice(kinds + kinds[4:5] * 2 + kinds[-1:] * 3)()
    return q


def shown(q):
    if often(40):
        q["offset"] = R.randrange(20)
    if often(40):
        q["with_payload"] = R.choice([True, ["n", "deep.a[].b"], {"exclude": ["text"]}])
    if often(20):
        q["with_vector"] = R.choice([True, ["eu", "words", "rows"]])
    return q


def broken(body):
    """Puts something odd in a random place."""
    out, places = copy.deepcopy(body), []

    def walk(v):
        for k in list(v) if isinstance(v, dict) else range(len(v)):
            places.append((v, k))
            if isinstance(v[k], (dict, list)):
                walk(v[k])

    walk(out)
    at, k = R.choice(places)
    odd = R.choice([None, -1, 0, 1.5, "abc", "", [], {}, [1, 2], {"x": 1}, True, 10**15, 999999, [[1.0]], "drop"])
    if odd == "drop":
        del at[k]
    else:
        at[k] = odd
    return out


def reads(rounds):
    for n in range(rounds):
        c = "/collections/" + R.choice(["c", "c", "d"])
        q = shown(query(3))
        has_formula = "formula" in json.dumps(q)
        same("query", "POST", c + "/points/query", q, formula=has_formula)
        same("wrong query", "POST", c + "/points/query", broken(q), formula=has_formula)
        if often(50):
            same("explain", "POST", "/collections/live/points/explain", {**q, "id": any_id()}, formula=has_formula)
        if often(50):
            g = {**q, "group_by": R.choice(["city", "n", "tags", "other"]), "group_size": R.randint(1, 4)}
            if often(50):
                g["with_lookup"] = {"collection": "o", "with_vectors": True}
            same("groups", "POST", c + "/points/query/groups", g, formula=has_formula)
            same("wrong groups", "POST", c + "/points/query/groups", broken(g), formula=has_formula)
        text = shown({"using": "text", "limit": R.randrange(25), "query": {"text": {"query": " ".join(some(4, lambda: R.choice(WORDS))), "scoring": {"bm25": {"k": 1.2, "b": 0.75}}}}})
        text.pop("offset", 0)
        if often(50):
            text["filter"] = filters()
        same("words", "POST", c + "/points/query", text, words=True)
        if often(30):
            same("limited words", "POST", "/collections/c/points/query", text, words=True, only_some=True)
        if often(50):
            same("limited query", "POST", "/collections/c/points/query", q, formula=has_formula, only_some=True)
            same("limited explain", "POST", "/collections/c/points/explain", {**q, "id": any_id()}, formula=has_formula, only_some=True)
        if often(20):
            together("at once", c + "/points/query", [shown(query(1)) | {"query": dense(), "using": "dot"} for _ in range(8)])
        f = filters() if often(80) else None
        grpc(c[len("/collections/"):], f)
        rest = [("count", "/points/count", {"filter": f}), ("facet", "/facet", {"key": R.choice(["city", "tags", "n", "deep.a[].b"]), "filter": f, "limit": R.randint(1, 9)}),
            ("scroll", "/points/scroll", shown({"filter": f, "limit": R.randint(1, 500)}) | {"offset": any_id() if often(50) else None}),
            ("ordered", "/points/scroll", {"filter": f, "limit": R.randint(1, 50), "order_by": {"key": R.choice(["n", "day", "price"]), "direction": R.choice(["asc", "desc"])}}),
            ("retrieve", "/points", shown({"ids": some(30, any_id)}))]
        for kind, path, body in rest:
            same(kind, "POST", c + path, body)
            if often(30):
                same("limited " + kind, "POST", "/collections/c" + path, body, only_some=True)
            if often(30):
                same("wrong " + kind, "POST", c + path, broken(body))
        if n % 4 == 0:
            for kind in ("pairs", "offsets"):
                # The sample is random, unless it is everything.
                body = {"filter": {"must": [{"has_id": [pid(i) for i in range(N)]}]}, "using": R.choice(NAMES), "sample": 1000, "limit": R.randint(1, 5)}
                same("matrix", "POST", f"{c}/points/search/matrix/{kind}", body)
            batch = {"searches": some(4, lambda: query(1)), "on_error": R.choice(["fail_query", "fail_batch"])}
            same("batch", "POST", c + "/points/query/batch", batch, formula="formula" in json.dumps(batch))
            same("point", "GET", f"{c}/points/{any_id()}")
            same("older search", "POST", c + "/points/search", {"vector": {"name": "cos", "vector": dense()}, "limit": 7, "offset": 2})
    # Codes are compared one by one here, as the data is small, so the index has no part in it.
    # Divided collections make them from other vectors, so only originals can be compared.
    for name in ("int8", "two", "disk"):
        for _ in range(rounds // 4):
            q = {"query": [R.gauss(0, 1) for _ in range(128)], "limit": R.randint(1, 30), "params": {"exact": True} if PARTS else R.choice([{}, {}, {"quantization": {"rescore": False}}, {"quantization": {"oversampling": 2.0}}])}
            if often(30):
                q["filter"] = {"must": [{"key": "n", "range": {"lt": R.randint(1, 9)}}]}
            same("codes", "POST", f"/collections/{name}/points/query", q)


def grpc(c, f):
    """Only what the client has a model for, so filters it does not know are left out."""
    f = model(m.Filter, f)
    using, exact = R.choice(["cos", "dot", "eu", "man"]), m.SearchParams(exact=True)
    q, limit, some_ids = example(using), R.randint(1, 20), some(9, any_id)
    pre = [m.Prefetch(query=dense(), using=n, limit=R.randint(1, 30), filter=f) for n in ("cos", "eu")]
    reco = m.RecommendQuery(recommend=m.RecommendInput(positive=[example(using), dense()], negative=[example(using)], strategy=R.choice(["average_vector", "best_score"])))
    order = m.OrderBy(key=R.choice(["n", "day", "price"]), direction="desc")
    kinds = [
        ("query", lambda c_: c_.query_points(c, query=q, using=using, limit=limit, offset=3, query_filter=f, search_params=exact, with_payload=True)),
        ("fusion", lambda c_: c_.query_points(c, prefetch=pre, query=m.FusionQuery(fusion=m.Fusion.RRF), limit=limit)),
        ("recommend", lambda c_: c_.query_points(c, query=reco, using=using, limit=limit, query_filter=f)),
        ("scroll", lambda c_: c_.scroll(c, scroll_filter=f, limit=limit, with_vectors=True)),
        ("ordered", lambda c_: c_.scroll(c, scroll_filter=f, limit=limit, order_by=order)),
        ("count", lambda c_: c_.count(c, count_filter=f)),
        ("retrieve", lambda c_: c_.retrieve(c, some_ids, with_vectors=True)),
        ("groups", lambda c_: c_.query_points_groups(c, group_by="city", query=dense_q, using="cos", limit=3, group_size=2)),
        ("facet", lambda c_: c_.facet(c, "city", facet_filter=f)),
    ]
    dense_q = dense()
    for kind, ask in R.sample(kinds, 3):
        by_grpc("gRPC " + kind, ask)


def change(c):
    to = lambda: {"points": some(12, any_id)} if often(60) else {"filter": filters(1)}
    ids = lambda: {"points": some(9, any_id)}
    P = c + "/points"
    kinds = [
        lambda: ("PUT", P, {"points": [point(R.randrange(N + 20)) for _ in range(20)], "update_mode": R.choice(["upsert", "insert_only", "update_only"]), **({"update_filter": filters(1)} if often(30) else {})}),
        lambda: ("POST", P + "/delete", ids()),
        lambda: ("POST", P + "/payload", {"payload": {"n": R.randrange(9), "x": [1, 2]}, **to()}),
        lambda: ("POST", P + "/payload", {"payload": {"b": 1}, "key": "deep.c", **to()}),
        lambda: ("PUT", P + "/payload", {"payload": payload(), **ids()}),
        lambda: ("POST", P + "/payload/delete", {"keys": ["note", "deep.a[].b", "tags"], **ids()}),
        lambda: ("POST", P + "/payload/clear", ids()),
        lambda: ("PUT", P + "/vectors", {"points": [{"id": any_id(), "vector": {"eu": dense(), "words": sparse()}} for _ in range(R.randrange(4))]}),
        lambda: ("POST", P + "/vectors/delete", {"vector": ["dot", "plain"], **ids()}),
        lambda: ("POST", P + "/batch", {"operations": [{"delete": ids()}, {"upsert": {"points": [point(5), point(6)]}}, {"overwrite_payload": {"payload": payload(), "points": [pid(5)]}}]}),
    ]
    method, path, body = R.choice(kinds)()
    same("change", method, path + "?wait=true", body)
    # Not everything that is odd is refused, so both have to do the same with it.
    if often(40):
        same("wrong change", method, path + "?wait=true", broken(body))


def info():
    for c in ("c", "d", "o"):
        a, b = (send(i, "GET", "/collections/" + c)[1] for i in (0, 1))
        for x in (a, b):
            # The index is built in the background.
            x.pop("indexed_vectors_count")
            if PARTS:
                x["config"]["params"].pop("shard_number")
        if a != b:
            failed.append("info")
            print(f"DIFFERENT info {c}\n   older {a}\n   newer {b}", flush=True)


def create(name, config):
    for i in (0, 1):
        own = {**config, **({"shard_number": PARTS} if i and PARTS else {})}
        assert send(i, "PUT", "/collections/" + name, own)[0] == 200, name


start()
V = lambda d, **more: {"size": 4, "distance": d, **more}
config = {"vectors": {"cos": V("Cosine"), "dot": V("Dot"), "eu": V("Euclid"), "man": V("Manhattan"), "half": V("Dot", datatype="float16"),
    "rows": {"size": 3, "distance": "Cosine", "multivector_config": {"comparator": "max_sim"}}}, "sparse_vectors": {"words": {"modifier": "idf"}, "plain": {}}}
create("c", config), create("o", config), create("d", {**config, "on_disk_payload": True})
for i in (0, 1):
    # The other collection is there for examples and groups from elsewhere.
    rules = {"c": {"must": [{"key": "city", "match": {"any": ["Cluj", "Ulm"]}}]}, "o": {"must": [{"key": "n", "range": {"lt": 5}}]}}
    status, made = send(i, "POST", "/keys", {"name": "some", "role": "reader", "collections": ["c", "o"], "documents": rules})
    assert status == 200, made
    limited.append(made["key"])
same("alias", "POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "c", "alias_name": "live"}}]})
for name, more in (("int8", {"quantization_config": {"scalar": {"type": "int8"}}}), ("two", {"quantization_config": {"binary": {"encoding": "two_bits"}}}), ("disk", {})):
    create(name, {"vectors": {"size": 128, "distance": R.choice(["Cosine", "Dot", "Euclid"]), "on_disk": name == "disk"}, **more})
    for a in range(0, CODES, 500):
        same("upsert", "PUT", f"/collections/{name}/points?wait=true", {"points": [{"id": i, "vector": [round(R.gauss(0, 1), 3) for _ in range(128)], "payload": {"n": i % 10}} for i in range(a, a + 500)]})
reads(2)
for c in ("c", "d", "o"):
    for a in range(0, N, 100):
        same("upsert", "PUT", f"/collections/{c}/points?wait=true", {"points": [point(i) for i in range(a, a + 100) if c != "o" or i % 4 == 0]})
for k in range(ROUNDS):
    if k == 1:
        for f, kind in (("city", "keyword"), ("n", "integer"), ("price", "float"), ("tags", "keyword"), ("day", "datetime"), ("text", {"type": "text", "scoring": True})):
            for c in ("c", "d"):
                same("index", "PUT", f"/collections/{c}/index?wait=true", {"field_name": f, "field_schema": kind})
    if k == 2:
        # So many are deleted that the others get other slots.
        for c in ("c", "d"):
            for a in range(10_000, 24_000, 2000):
                same("upsert", "PUT", f"/collections/{c}/points?wait=true", {"points": [{"id": i, "vector": {"dot": dense()}, "payload": {"n": i % 9}} for i in range(a, a + 2000)]})
            same("delete", "POST", f"/collections/{c}/points/delete?wait=true", {"filter": {"must": [{"has_vector": "dot"}], "must_not": [{"has_id": [pid(i) for i in range(N + 20)]}]}})
    for _ in range(25):
        change("/collections/" + R.choice(["c", "d"]))
    if not PARTS:
        # Divided collections order equal scores by id, others in the order of arrival until a
        # restart puts them in that of the ids.
        reads(10)
    restart()
    reads(25)
    info()
    print(f"round {k + 1}: {sum(n[0] for n in counts.values())} requests, {len(failed)} different", flush=True)
def upload(name, rows):
    """Sent to both, but not compared."""
    for a in range(0, len(rows), 5000):
        body = {"points": rows[a:a + 5000]}
        for i in (0, 1):
            assert send(i, "PUT", f"/collections/{name}/points?wait=true", body)[0] == 200


def large():
    """Sizes at which limits act. All that the older version answers has to be answered, also if
    several ask at once."""
    create("large", {"vectors": {"size": 4, "distance": "Dot"}, "hnsw_config": {"m": 0}})
    upload("large", [{"id": i, "vector": [round(R.gauss(0, 1), 3) for _ in range(4)], "payload": {"g": i % 3, "n": i % 5000}} for i in range(LARGE)])
    P = "/collections/large/points"
    everything = lambda: {"query": [R.gauss(0, 1) for _ in range(4)]}
    together("large groups", P + "/query/groups", [{**everything(), "group_by": "g", "limit": 10, "group_size": 2} for _ in range(12)])
    together("large order", P + "/query", [{"query": {"order_by": {"key": "n", "start_from": k}}, "limit": 10} for k in range(8)])
    together("large order", P + "/scroll", [{"order_by": {"key": "n", "start_from": k}, "limit": 10} for k in range(8)])
    together("large offset", P + "/query", [{**everything(), "limit": 5, "offset": LARGE - 100 * k - 3} for k in range(8)])
    together("large offset", P + "/query", [{"limit": 5, "offset": o} for o in (LARGE - 2, LARGE // 2, 10**9)])
    together("large limit", P + "/query", [{**everything(), "limit": LARGE // 8} for _ in range(4)])
    together("large limit", P + "/scroll", [{"limit": LARGE // 8, "with_payload": False} for _ in range(4)])
    branch = lambda: {**everything(), "limit": 10_000}
    together("large fusion", P + "/query", [{"prefetch": [branch(), branch(), branch()], "query": {"fusion": "rrf"}, "limit": 10} for _ in range(16)])
    total = {"formula": {"sum": ["$score[0]", "$score[1]", "n"]}, "defaults": {"$score[0]": 0.0, "$score[1]": 0.0}}
    together("large formula", P + "/query", [{"prefetch": [branch(), branch()], "query": total, "limit": 10} for _ in range(8)])
    ids = lambda n: [R.randrange(LARGE) for _ in range(n)]
    for strategy in ("average_vector", "best_score"):
        together("large recommend", P + "/query", [{"query": {"recommend": {"positive": ids(200 if strategy == "best_score" else 20_000), "strategy": strategy}}, "limit": 10} for _ in range(4)])
    rest = {"filter": {"must": [{"key": "n", "range": {"lt": 2500}}]}}
    together("large count", P + "/count", [rest] * 8)
    # Vectors with many rows as examples, one after the other in a batch.
    create("rows", {"vectors": {"size": 128, "distance": "Dot", "multivector_config": {"comparator": "max_sim"}}})
    row = lambda: [round(R.gauss(0, 1), 2) for _ in range(128)]
    for k in range(12):
        upload("rows", [{"id": k, "vector": [row() for _ in range(1030 if k < 3 else 2)]}])
    small = {"filter": {"must": [{"has_id": list(range(3, 12))}]}, "limit": 3}
    same("large batch", "POST", "/collections/rows/points/query/batch", {"searches": [{"query": k % 3, **small} for k in range(400)]})


def with_index():
    """Every build gives another graph, so only how much of the right answer is found counts."""
    n, size = min(LARGE, 60_000), 32
    centers = [[R.gauss(0, 1) for _ in range(size)] for _ in range(200)]
    near_one = lambda: [round(x + R.gauss(0, 1), 3) for x in R.choice(centers)]
    create("indexed", {"vectors": {"size": size, "distance": "Cosine"}, "hnsw_config": {"full_scan_threshold": 10}})
    upload("indexed", [{"id": i, "vector": near_one(), "payload": {"n": i % 10}} for i in range(n)])
    for i in (0, 1):
        for _ in range(600):
            if send(i, "GET", "/collections/indexed")[1]["indexed_vectors_count"] >= n * 0.95:
                break
            time.sleep(0.5)
        else:
            sys.exit("the search index was not built")
    found = [0, 0]
    for k in range(200):
        q = {"query": near_one(), "limit": 10, **({"filter": {"must": [{"key": "n", "range": {"lt": 3}}]}} if k % 3 == 0 else {})}
        right = same("indexed, exact", "POST", "/collections/indexed/points/query", {**q, "params": {"exact": True}})[1]["points"]
        for i in (0, 1):
            points = send(i, "POST", "/collections/indexed/points/query", q)[1]["points"]
            found[i] += len({p["id"] for p in points} & {p["id"] for p in right})
    print(f"with the index, {found[0] / 20:.1f} % of the nearest points are found by the older version, {found[1] / 20:.1f} % by the newer one", flush=True)
    assert found[1] > found[0] - 40, "the newer version finds less"


if LARGE:
    large()
    with_index()
    print(f"large collections: {len(failed)} different", flush=True)
assert all(s.poll() is None for s in servers), "a server ended"
before, now = (open(d + ".log").read().count("panicked") for d in data)
assert now <= before, open(data[1] + ".log").read()[-1000:]
print("kind: requests, refused, empty\n" + "\n".join(f"   {k}: {n[0]}, {n[1]}, {n[2]}" for k, n in sorted(counts.items())))
total, errors, empty = (sum(n[i] for n in counts.values()) for i in range(3))
assert errors > 100, "too few mistakes were compared"
for k, n in counts.items():
    # Of the large requests there are few, and refusals would look the same in both versions.
    least = 0.5 if k.startswith("large") else 0.2 if "wrong" not in k and n[0] >= 20 else 0
    assert n[0] - n[1] - n[2] >= n[0] * least, f"too few real answers for {k}: {n}"
print(f"{total} requests, {len(failed)} different")
sys.exit(bool(failed))
