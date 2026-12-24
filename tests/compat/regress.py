#!/usr/bin/env python3
"""Sends the same random requests, right and wrong ones, to two versions and compares status,
answers, order and error texts. usage: regress.py <older binary> <newer binary> [rounds] [seed]
With PARTS=8, the newer one divides its collections. Every round has changes, a restart and
about 300 requests that read. PORT is the first of four ports."""
import atexit, copy, http.client, json, os, random, subprocess, sys, tempfile, time, uuid

old, new = sys.argv[1:3]
ROUNDS, SEED = (int(x) for x in (sys.argv[3:5] + ["4", "1"][len(sys.argv[3:5]):]))
PARTS, PORT = int(os.environ.get("PARTS", 0)), int(os.environ.get("PORT", 8450))
R, N, CODES = random.Random(SEED), 400, 3000
WORDS = "red green blue robot arm belt motor the".split()
DENSE, NAMES = ["cos", "dot", "eu", "man", "half"], ["cos", "dot", "eu", "man", "half", "rows", "words", "plain"]
data, servers, counts, failed = [tempfile.mkdtemp(), tempfile.mkdtemp()], [None, None], {}, []


@atexit.register
def end():
    [s.kill() for s in servers if s]


def send(i, method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", PORT + 2 * i, timeout=90)
    c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
    r = c.getresponse()
    status, out = r.status, json.loads(r.read())
    c.close()
    return status, out.get("result") if status == 200 else out.get("status")


def start():
    for i, binary in enumerate((old, new)):
        env = {"GRAURI_DATA": data[i], "GRAURI_ADDRESS": f"127.0.0.1:{PORT + 2 * i}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{PORT + 2 * i + 1}"}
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


def alike(a, b):
    """For scores of words: older versions add them up in random order, so the last digits
    differ, and with them the order of points that are as good."""
    a, b = a["points"], b["points"]
    if len(a) != len(b) or not all(near(x["score"], y["score"]) for x, y in zip(a, b)):
        return False
    rest = lambda p: json.dumps({k: v for k, v in p.items() if k != "score"}, sort_keys=True)
    # Of those that are as good as the last one, others may have been left out.
    sure = lambda rows: sorted(rest(p) for p in rows if not near(p["score"], a[-1]["score"]))
    return sure(a) == sure(b)


def same(kind, method, path, body=None, words=False, formula=False):
    a, b = send(0, method, path, body), send(1, method, path, body)
    n = counts.setdefault(kind, [0, 0, 0])
    n[0] += 1
    n[1] += a[0] != 200
    n[2] += a[0] == 200 and a[1] in ([], {"points": []}, {"groups": []}, {"hits": []}, {"count": 0})
    if a == b:
        return a
    if words and a[0] == b[0] == 200 and alike(a[1], b[1]):
        return a
    # Older versions name any of several points that a formula fails for.
    if formula and a[0] == b[0] == 400:
        return a
    failed.append(kind)
    if len(failed) <= 20:
        print(f"DIFFERENT {kind}: {method} {path} {json.dumps(body)[:1500]}\n   older {str(a)[:600]}\n   newer {str(b)[:600]}", flush=True)
    return a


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
        f = filters() if often(80) else None
        rest = [("count", "/points/count", {"filter": f}), ("facet", "/facet", {"key": R.choice(["city", "tags", "n", "deep.a[].b"]), "filter": f, "limit": R.randint(1, 9)}),
            ("scroll", "/points/scroll", shown({"filter": f, "limit": R.randint(1, 500)}) | {"offset": any_id() if often(50) else None}),
            ("ordered", "/points/scroll", {"filter": f, "limit": R.randint(1, 50), "order_by": {"key": R.choice(["n", "day", "price"]), "direction": R.choice(["asc", "desc"])}}),
            ("retrieve", "/points", shown({"ids": some(30, any_id)}))]
        for kind, path, body in rest:
            same(kind, "POST", c + path, body)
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
assert all(s.poll() is None for s in servers), "a server ended"
before, now = (open(d + ".log").read().count("panicked") for d in data)
assert now <= before, open(data[1] + ".log").read()[-1000:]
print("kind: requests, refused, empty\n" + "\n".join(f"   {k}: {n[0]}, {n[1]}, {n[2]}" for k, n in sorted(counts.items())))
total, errors, empty = (sum(n[i] for n in counts.values()) for i in range(3))
assert errors > 100 and errors + empty < total * 0.7, "too little was compared"
print(f"{total} requests, {len(failed)} different")
sys.exit(bool(failed))
