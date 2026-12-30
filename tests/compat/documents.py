#!/usr/bin/env python3
"""Keys that see only some points. Everything they get must be the same as from a collection
that has only these points, over REST and gRPC. usage: documents.py <grauri binary>"""
import atexit, base64, hashlib, hmac, http.client, json, os, random, re, signal, subprocess, sys, tempfile, time, warnings
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")
binary, KEY, PORT, SECOND = sys.argv[1], "a-long-test-key", 8500, 8510
data, R = tempfile.mkdtemp(), random.Random(5)
RULE = {"must": [{"key": "groups", "match": {"any": ["hr", "all"]}}]}
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def token(claims):
    signed = b64(b'{"alg":"HS256"}') + "." + b64(json.dumps(claims).encode())
    return signed + "." + b64(hmac.new(KEY.encode(), signed.encode(), hashlib.sha256).digest())


def send(method, path, body=None, key=KEY, port=PORT, raw=None, head=None, plain=False):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    who = {"cookie": key[7:], "x-grauri-page": "1"} if key.startswith("cookie:") else {"api-key": key} if key else {"x-grauri-page": "1"}
    c.request(method, path, raw if raw is not None else None if body is None else json.dumps(body), {"content-type": "application/json", **who, **(head or {})})
    r = c.getresponse()
    text = r.read().decode(errors="replace")
    if plain:
        return r.status, text, r.headers
    try:
        v = json.loads(text)
        return r.status, v.get("result", v.get("status"))
    except ValueError:
        return r.status, text


def start(port):
    env = {"GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_CACHE": tempfile.mkdtemp(), "GRAURI_API_KEY": KEY,
           "GRAURI_TOKENS": "true", "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2"}
    p = subprocess.Popen([binary], env=env, stdout=subprocess.DEVNULL, stderr=open(f"/tmp/documents-{port}.log", "w"))
    atexit.register(p.kill)
    for _ in range(100):
        try:
            if send("GET", "/readyz", port=port)[0] == 200:
                return p
        except OSError:
            pass
        time.sleep(0.1)
    sys.exit("does not start")


def ok(*a, **k):
    status, v = send(*a, **k)
    assert status == 200, (a[:2], status, v)
    return v


# --- Two sets of collections: `x` has hidden points as well, `x-only` has not. ---
WORDS = "report salary plan robot arm welding holiday contract".split()
HIDDEN = "zebra"
servers = [start(PORT), start(SECOND)]


def vec():
    return [round(R.uniform(-1, 1), 3) for _ in range(4)]


def make(n, scale=777.125):
    seen, hidden = [], []
    for i in range(n):
        text = " ".join(R.choice(WORDS) for _ in range(6))
        p = {"id": 2 * i, "vector": {"": vec(), "s": {"indices": sorted(R.sample(range(12), 4)), "values": [round(R.uniform(0.1, 1), 3) for _ in range(4)]}, "m": [vec(), vec()]},
             "payload": {"groups": R.choice([["hr"], ["all", "it"], "all"]), "n": R.randrange(50), "team": R.choice(["a", "b", "c"]), "text": text, "at": {"lat": R.uniform(0, 5), "lon": R.uniform(0, 5)}, "g": R.randrange(8)}}
        seen.append(p)
        # Nearer to every query, with rare and with common words, and before and after the others.
        big = [scale * x for x in vec()]
        q = json.loads(json.dumps(p))
        q.update(id=2 * i + 1 if i % 3 else f"00000000-0000-4000-8000-{i:012d}")
        q["vector"].update({"": big, "m": [big, big], "s": {"indices": list(range(14)), "values": [777.125] * 14}})
        q["payload"].update(groups=R.choice([["it"], [], None, "hr2", ["HR"], {"x": "hr"}]), team=R.choice(["a", HIDDEN]), text=f"{HIDDEN} {text} {text}", n=R.choice([-5, 7, 99]), g=R.randrange(12), secret=HIDDEN)
        if i % 5 == 0:
            del q["payload"]["groups"]
        hidden.append(q)
    return seen, hidden


settings = {"vectors": {"": {"size": 4, "distance": "Dot"}, "m": {"size": 4, "distance": "Dot", "multivector_config": {"comparator": "max_sim"}}}, "sparse_vectors": {"s": {"modifier": "idf"}}}
quantized = json.loads(json.dumps(settings))
quantized["vectors"][""]["quantization_config"] = {"scalar": {"type": "int8"}}
HID = set()


def fill(name, seen, hidden, config=settings):
    mixed, own = seen + hidden, {p["id"] for p in seen}
    R.shuffle(mixed)
    # In the same order, which decides between equal scores.
    for full, points in ((name, mixed), (name + "-only", [p for p in mixed if p["id"] in own])):
        ok("PUT", f"/collections/{full}", config)
        ok("PUT", f"/collections/{full}/index?wait=true", {"field_name": "text", "field_schema": {"type": "text", "tokenizer": "word", "scoring": True}})
        for i in range(0, len(points), 500):
            ok("PUT", f"/collections/{full}/points?wait=true", {"points": points[i:i + 500]})
    HID.update(str(p["id"]) for p in hidden)


seen, hidden = make(120)
fill("docs", seen, hidden)
fill("other", *make(120))
fill("small", *make(60), quantized)
status, v = send("GET", "/collections/docs")
assert v["points_count"] == 240, v

# Ids of `teams` are the values of `g`.
for full in ("teams", "teams-only"):
    ok("PUT", f"/collections/{full}", {"vectors": {}})
    ok("PUT", f"/collections/{full}/points?wait=true", {"points": [{"id": i, "vector": {}, "payload": {"groups": "hr" if i % 2 else "it", "name": f"team {i}" if i % 2 else HIDDEN}} for i in range(12) if i % 2 or full == "teams"]})

LIMITED = ["docs", "other", "small", "teams"]
documents = {c: RULE for c in LIMITED}
made = ok("POST", "/keys", {"name": "x", "role": "reader", "collections": LIMITED, "documents": documents})
first = ok("POST", "/users", {"action": "create", "username": "eve", "role": "reader", "collections": LIMITED, "documents": documents})["password"]


def sign_in(password):
    s, text, head = send("POST", "/auth/login", {"username": "eve", "password": password}, key="", plain=True)
    assert s == 200, text
    return "cookie:" + head["set-cookie"].split(";")[0]


s, text, head = send("POST", "/auth/password", {"password": first, "new": "a much longer one"}, key=sign_in(first), plain=True)
assert s == 200, text
KEYS = {"key": made["key"], "person": "cookie:" + head["set-cookie"].split(";")[0], "token": token({"access": [], "grauri_documents": documents})}

# --- Every request that reads. ---
hid, uuid = hidden[1]["id"], hidden[0]["id"]
gone = 4000001
near, sparse = [0.5, -0.2, 0.9, 0.1], {"indices": [1, 5, 13], "values": [1, 0.5, 2]}
secret = {"must": [{"key": "secret", "match": {"value": HIDDEN}}]}
P, all_ = "/collections/docs/points", {"with_payload": True, "with_vector": True}
q = lambda query, **k: ("POST", P + "/query", {"query": query, "limit": 30, **all_, **k})
READS = {
    "retrieve": ("POST", P, {"ids": [0, hid, uuid, 2, gone], **all_}),
    "retrieve one": ("GET", P + "/4", None),
    "count": ("POST", P + "/count", {}),
    "count estimated": ("POST", P + "/count", {"exact": False}),
    "count filter": ("POST", P + "/count", {"filter": {"must": [{"key": "team", "match": {"value": "a"}}]}}),
    "count hidden": ("POST", P + "/count", {"filter": secret}),
    "count without": ("POST", P + "/count", {"filter": {"must_not": secret["must"]}}),
    "count ids": ("POST", P + "/count", {"filter": {"must": [{"has_id": [0, 2, hid, uuid]}]}}),
    "count any of": ("POST", P + "/count", {"filter": {"should": [{"has_id": [hid]}, {"key": "n", "range": {"gt": -100}}, {"is_empty": {"key": "groups"}}]}}),
    "count at least": ("POST", P + "/count", {"filter": {"min_should": {"conditions": [], "min_count": 0}}}),
    "scroll": ("POST", P + "/scroll", {"limit": 7, **all_}),
    "scroll from": ("POST", P + "/scroll", {"limit": 7, "offset": 21}),
    "scroll all": ("POST", P + "/scroll", {"limit": 1000, **all_}),
    "scroll filter": ("POST", P + "/scroll", {"limit": 1000, "filter": {"must": [{"key": "text", "match": {"text": "robot"}}]}}),
    "scroll hidden": ("POST", P + "/scroll", {"limit": 1000, "filter": secret}),
    "scroll ordered": ("POST", P + "/scroll", {"limit": 50, "order_by": "n"}),
    "scroll down": ("POST", P + "/scroll", {"limit": 50, "order_by": {"key": "n", "direction": "desc", "start_from": 99}}),
    "facet": ("POST", "/collections/docs/facet", {"key": "team", "limit": 50}),
    "facet groups": ("POST", "/collections/docs/facet", {"key": "groups", "limit": 50, "exact": True}),
    "facet secret": ("POST", "/collections/docs/facet", {"key": "secret"}),
    "nearest": q(near),
    "nearest offset": q(near, offset=5),
    "nearest exact": q(near, params={"exact": True}),
    "nearest threshold": q(near, score_threshold=0.2),
    "nearest filter": q(near, filter={"must": [{"key": "team", "match": {"any": ["a", HIDDEN]}}]}),
    "nearest id": q(6),
    "nearest multi": q([near, near], using="m"),
    "nearest sparse": q(sparse, using="s"),
    "nearest corpus": q(sparse, using="s", params={"idf": {"corpus": {"must": [{"key": "n", "range": {"lt": 20}}]}}}),
    "nearest mmr": q({"nearest": near, "mmr": {"diversity": 0.5, "candidates_limit": 100}}),
    "nothing asked": ("POST", P + "/query", {"limit": 30}),
    "recommend": q({"recommend": {"positive": [2, near], "negative": [4]}}),
    "recommend best": q({"recommend": {"positive": [2, 8], "negative": [4], "strategy": "best_score"}}),
    "recommend sum": q({"recommend": {"positive": [2, 8], "strategy": "sum_scores"}}, using="s"),
    "discover": q({"discover": {"target": 2, "context": [{"positive": 4, "negative": near}]}}),
    "context": q({"context": [{"positive": 4, "negative": 6}]}, limit=1000),
    "order by": q({"order_by": {"key": "n", "direction": "desc"}}),
    "sample": q({"sample": "random"}, limit=1000),
    "text": q({"text": {"query": "robot salary " + HIDDEN, "scoring": {"bm25": {}}}}, using="text", limit=1000),
    "feedback": q({"relevance_feedback": {"target": near, "feedback": [{"example": 2, "score": 0.9}, {"example": 4, "score": 0.1}], "strategy": {"naive": {"a": 1, "b": 1, "c": 1}}}}),
    "rrf": q({"fusion": "rrf"}, prefetch=[{"query": near, "limit": 20}, {"query": sparse, "using": "s", "limit": 20}]),
    "dbsf": q({"fusion": "dbsf"}, prefetch=[{"query": near, "limit": 20}, {"query": {"text": {"query": "arm " + HIDDEN}}, "using": "text", "limit": 1000}]),
    "formula": q({"formula": {"sum": ["$score", {"mult": [0.1, "n"]}, {"key": "secret", "match": {"value": HIDDEN}}]}, "defaults": {"n": 0}}, prefetch={"query": near, "limit": 50}),
    "deep": q(near, prefetch={"prefetch": {"prefetch": {"query": sparse, "using": "s", "limit": 70}, "query": near, "limit": 60}, "query": {"recommend": {"positive": [2]}}, "limit": 40}),
    "deep filter": q({"fusion": "rrf"}, prefetch=[{"prefetch": [{"filter": secret, "limit": 50}], "query": near, "limit": 50}, {"filter": {"must": [{"has_id": [hid, uuid, 0]}]}, "limit": 50}]),
    "batch": ("POST", P + "/query/batch", {"searches": [{"query": near, "limit": 9, **all_}, {"query": sparse, "using": "s", "limit": 9}, {"filter": secret}, {"query": {"text": {"query": HIDDEN + " plan"}}, "using": "text", "limit": 1000}]}),
    "batch lookup": ("POST", P + "/query/batch", {"searches": [{"query": 2, "lookup_from": {"collection": "other"}}, {"query": near, "prefetch": [{"query": 4, "lookup_from": {"collection": "other"}}]}]}),
    "groups": ("POST", P + "/query/groups", {"query": near, "group_by": "g", "limit": 20, "group_size": 4, **all_}),
    "groups secret": ("POST", P + "/query/groups", {"query": near, "group_by": "secret", "limit": 20}),
    "groups lookup": ("POST", P + "/query/groups", {"query": near, "group_by": "g", "limit": 20, "group_size": 1, "with_lookup": "teams"}),
    "groups lookup part": ("POST", P + "/query/groups", {"query": near, "group_by": "g", "limit": 20, "with_lookup": {"collection": "teams", "with_payload": ["name"], "with_vectors": True}}),
    "groups example": ("POST", P + "/query/groups", {"query": 2, "group_by": "g", "limit": 20, "lookup_from": {"collection": "other"}}),
    "lookup from": q(2, lookup_from={"collection": "other"}),
    "lookup from name": q(2, using="s", lookup_from={"collection": "other", "vector": "s"}),
    "pairs": ("POST", P + "/search/matrix/pairs", {"sample": 1000, "limit": 5}),
    "pairs filter": ("POST", P + "/search/matrix/pairs", {"sample": 1000, "limit": 5, "filter": secret}),
    "offsets": ("POST", P + "/search/matrix/offsets", {"sample": 1000, "limit": 5}),
    "search": ("POST", P + "/search", {"vector": near, "limit": 30, **all_}),
    "search named": ("POST", P + "/search", {"vector": {"name": "s", "vector": sparse}, "limit": 30}),
    "search batch": ("POST", P + "/search/batch", {"searches": [{"vector": near, "limit": 5}, {"vector": near, "limit": 5, "filter": secret}]}),
    "search groups": ("POST", P + "/search/groups", {"vector": near, "limit": 9, "group_by": "g", "group_size": 2, "with_lookup": "teams"}),
    "old recommend": ("POST", P + "/recommend", {"positive": [2, 4], "negative": [8], "limit": 30}),
    "old recommend lookup": ("POST", P + "/recommend", {"positive": [2, 4], "limit": 30, "lookup_from": {"collection": "other"}}),
    "old recommend batch": ("POST", P + "/recommend/batch", {"searches": [{"positive": [2, 4], "negative": [8], "limit": 9}, {"positive": [2], "strategy": "best_score", "limit": 9, "filter": secret}, {"positive": [2], "limit": 30, "lookup_from": {"collection": "other"}}]}),
    "old recommend groups": ("POST", P + "/recommend/groups", {"positive": [2, 4], "limit": 20, "group_by": "g", "group_size": 4, "with_lookup": "teams", **all_}),
    "old recommend groups secret": ("POST", P + "/recommend/groups", {"positive": [2, 4], "limit": 20, "group_by": "secret"}),
    "old discover": ("POST", P + "/discover", {"target": 2, "context": [{"positive": 4, "negative": near}], "limit": 30, **all_}),
    "old discover lookup": ("POST", P + "/discover", {"target": 2, "limit": 30, "lookup_from": {"collection": "other"}}),
    "old discover batch": ("POST", P + "/discover/batch", {"searches": [{"target": near, "limit": 9, "filter": secret}, {"context": [{"positive": 4, "negative": 6}], "limit": 1000}]}),
    "exists": ("GET", "/collections/docs/exists", None),
    "aliases": ("GET", "/collections/docs/aliases", None),
    "quantized": ("POST", "/collections/small/points/query", {"query": near, "limit": 30}),
    "quantized raw": ("POST", "/collections/small/points/query", {"query": near, "limit": 30, "params": {"quantization": {"rescore": False}}}),
    "quantized feedback": ("POST", "/collections/small/points/query", {"query": {"recommend": {"positive": [2], "strategy": "best_score"}}, "limit": 30}),
}
# Why a visible point is or is not in a result, for each of the queries.
READS.update({f"explain {k}": ("POST", path.replace("/query", "/explain"), {**body, "id": 4}) for k, (_, path, body) in list(READS.items()) if path.endswith("/points/query")})


def twin(v):
    """The same request for the collections without hidden points."""
    # Scores from codes alone would show the scale of all vectors, so these keys get exact ones.
    text = json.dumps(v).replace('"rescore": false', '"rescore": true')
    for c in LIMITED:
        text = text.replace(f'/collections/{c}/', f'/collections/{c}-only/').replace(f'"collection": "{c}"', f'"collection": "{c}-only"').replace(f'"with_lookup": "{c}"', f'"with_lookup": "{c}-only"')
    return json.loads(text)


def same(a, b):
    if isinstance(a, float) or isinstance(b, float):
        return isinstance(a, (int, float)) and isinstance(b, (int, float)) and abs(a - b) <= 1e-4 * max(1, abs(a))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(same(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(same, a, b))
    return a == b


def tidy(v):
    """Equal scores come in any order."""
    if isinstance(v, dict):
        return {k: tidy(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        v = [tidy(x) for x in v]
        if v and all(isinstance(x, dict) and ("score" in x or "id" in x or "count" in x) for x in v):
            v.sort(key=lambda x: (-round(x.get("score") or x.get("count") or 0, 3), str(x.get("id", x.get("value", x.get("a")))), str(x.get("b"))))
    return v


def clean(what, v):
    """No trace of a hidden point."""
    # An explanation repeats the conditions of the request.
    text = re.sub(r'"condition": \{"key": "(team|secret)", "match": \{[^{}]*\}\}', "", json.dumps(v))
    assert HIDDEN not in text and "777.1" not in text, (what, text[:600])

    def walk(x, key=""):
        if isinstance(x, dict):
            [walk(y, k) for k, y in x.items()]
        elif isinstance(x, list):
            [walk(y, key) for y in x]
        elif key in ("id", "ids", "next_page_offset", "a", "b", "point_id") and not isinstance(x, bool):
            assert str(x) not in ID_CHECK, (what, x)
    walk(v)


ID_CHECK = HID
checked = 0


def compare(what, a, b):
    global checked
    # Groups and their members have ids of their own.
    if not (isinstance(a[1], dict) and "groups" in a[1]):
        clean(what, a)
    else:
        assert HIDDEN not in json.dumps(a) and "777.1" not in json.dumps(a), (what, a)
        clean(what, [g["hits"] for g in a[1]["groups"]])
    assert same(tidy(a), tidy(b)), f"{what}\n  limited {json.dumps(tidy(a))[:900]}\n  twin    {json.dumps(tidy(b))[:900]}"
    checked += 1


def reads(when):
    for name, key in KEYS.items():
        for port in (PORT, SECOND):
            for what, (method, path, body) in READS.items():
                method2, path2, body2 = twin([method, path, body])
                a = send(method, path, body, key, port)
                assert a[0] == 200, (what, a)
                compare(f"{when}, {name}, {port}: {what}", a, send(method2, path2, body2, KEY, port))
    print("documents:", when, checked, "answers are the same", flush=True)


time.sleep(1)
reads("without an index")

# A hidden point as an example, or by its id, is one that does not exist.
EXAMPLES = {
    "one": lambda i: ("GET", f"{P}/{i}", None),
    "nearest": lambda i: q(i),
    "recommend": lambda i: q({"recommend": {"positive": [2, i]}}),
    "negative": lambda i: q({"recommend": {"positive": [2], "negative": [i], "strategy": "best_score"}}),
    "discover": lambda i: q({"discover": {"target": i, "context": []}}),
    "context": lambda i: q({"context": [{"positive": 2, "negative": i}]}),
    "feedback": lambda i: q({"relevance_feedback": {"target": 2, "feedback": [{"example": i, "score": 1}], "strategy": {"naive": {"a": 1, "b": 1, "c": 1}}}}),
    "prefetch": lambda i: q(near, prefetch=[{"prefetch": [{"query": i}], "query": near}]),
    "lookup": lambda i: q(i, lookup_from={"collection": "other"}),
    "deep lookup": lambda i: q(near, prefetch=[{"query": i, "lookup_from": {"collection": "other"}}]),
    "wrong name": lambda i: q(i, using="none"),
    "batch": lambda i: ("POST", P + "/query/batch", {"searches": [{"query": i}, {"query": near}], "on_error": "fail_query"}),
    "groups": lambda i: ("POST", P + "/query/groups", {"query": i, "group_by": "g"}),
    "old": lambda i: ("POST", P + "/recommend", {"positive": [i]}),
    "old batch": lambda i: ("POST", P + "/recommend/batch", {"searches": [{"positive": [2]}, {"positive": [2], "negative": [i]}]}),
    "old groups": lambda i: ("POST", P + "/recommend/groups", {"positive": [i], "group_by": "g"}),
    "old discover": lambda i: ("POST", P + "/discover", {"target": i}),
    "old context": lambda i: ("POST", P + "/discover/batch", {"searches": [{"context": [{"positive": 2, "negative": i}]}]}),
    "nothing": lambda i: ("POST", P + "/scroll", {"limit": 3, "offset": i}),
}
no_uuid = "00000000-0000-4000-8000-00000000ffff"
for what, make_ in EXAMPLES.items():
    for i, other in ((hid, gone), (uuid, no_uuid)):
        if what == "nothing":
            continue
        for key in KEYS.values():
            a, b = send(*make_(i), key), send(*make_(other), key)
            blank = lambda v, i: re.sub(rf"(?<![\w.-]){i}(?![\w.-])", "?", json.dumps(v))
            assert blank(a, i) == blank(b, other), (what, a, b)
            assert what == "batch" or a[0] in (400, 404), (what, a)
            checked += 1
for body in ({"query": near}, {"filter": secret}, q({"fusion": "rrf"}, prefetch=[{"query": near}])[2]):
    for i, other in ((hid, gone), (uuid, no_uuid)):
        for key in KEYS.values():
            a, b = (send("POST", P + "/explain", {**body, "id": x}, key) for x in (i, other))
            assert a[0] == 200 and a[1]["reason"] == "missing" and json.dumps(a).replace(str(i), "?") == json.dumps(b).replace(str(other), "?"), (a, b)
            checked += 1
print("documents: hidden points as examples do not exist", flush=True)

# --- What says something about all points. ---
for key in KEYS.values():
    info = ok("GET", "/collections/docs", key=key)
    twin_ = ok("GET", "/collections/docs-only")
    assert info["points_count"] == 120 and info["indexed_vectors_count"] == 0 and info["payload_schema"] == twin_["payload_schema"], info
    about = ok("GET", "/info", key=key)
    assert "memory" not in about and "disk" not in about, about
    assert [c["name"] for c in ok("GET", "/collections", key=key)["collections"]] == LIMITED
    # Nothing about collections that the key does not have.
    assert ok("GET", "/cluster", key=key) == {"status": "disabled"} and ok("GET", "/issues", key=key) == {"issues": []}
    assert ok("GET", "/telemetry", key=key)["collections"] == {"number_of_collections": len(LIMITED)}
ok("POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "docs", "alias_name": "way"}}, {"create_alias": {"collection_name": "docs", "alias_name": "front"}}]})
file = ok("POST", "/collections/docs/snapshots")["name"]
whole = ok("POST", "/snapshots")["name"]
around = token({"access": [{"collection": "way", "access": "rw"}, {"collection": "docs-only", "access": "rw"}], "grauri_documents": {"docs": RULE}})
for name, key in {**KEYS, "alias": around}.items():
    for c in ["docs"] + ["way"] * (name == "alias"):
        P_ = f"/collections/{c}"
        for method, path, body in [
            ("GET", P_ + "/snapshots", None), ("POST", P_ + "/snapshots", None), ("GET", f"{P_}/snapshots/{file}", None), ("GET", f"{P_}/%73napshots/{file}", None), ("DELETE", f"{P_}/snapshots/{file}", None),
            ("PUT", P_ + "/snapshots/recover", {"location": "file:///x"}), ("POST", P_ + "/snapshots/upload", None), ("GET", "/snapshots", None), ("GET", f"/snapshots/{whole}", None), ("POST", "/snapshots", None),
            ("GET", "/metrics", None), ("GET", "/backups", None), ("POST", "/backups", {}), ("GET", "/backups/running", None), ("POST", "/backups/restore/preview", {"backup": "latest"}), ("PATCH", "/keys/x", {}), ("GET", "/users", None), ("GET", "/keys", None), ("POST", "/keys", {"name": "y", "role": "reader"}),
            ("PUT", P_ + "/points", {"points": [{"id": hid, "vector": near}], "update_mode": "insert_only"}), ("POST", P_ + "/points/delete", {"filter": secret}), ("POST", P_ + "/points/payload", {"payload": {"groups": "hr"}, "points": [hid]}),
            ("PUT", P_ + "/points/payload", {"payload": {"groups": "hr"}, "points": [hid]}), ("POST", P_ + "/points/payload/delete", {"keys": ["groups"], "points": [hid]}), ("POST", P_ + "/points/payload/clear", {"points": [hid]}),
            ("PUT", P_ + "/points/vectors", {"points": [{"id": hid, "vector": near}]}), ("POST", P_ + "/points/vectors/delete", {"points": [hid], "vector": ["s"]}), ("POST", P_ + "/points/batch", {"operations": [{"delete": {"points": [hid]}}]}),
            ("PUT", P_ + "/index", {"field_name": "groups", "field_schema": "keyword"}), ("DELETE", P_ + "/index/text", None), ("PUT", P_ + "/vectors/new", {"sparse": {}}), ("DELETE", P_ + "/vectors/s", None),
            ("PUT", P_, {"vectors": {}}), ("PATCH", P_, {}), ("DELETE", P_, None), ("POST", "/collections/aliases", {"actions": []}), ("GET", P_ + "/cluster", None), ("DELETE", "/issues", None), ("POST", "/cluster/recover", None),
            ("POST", P_ + "/points/other", {"query": near, "id": hid}), ("POST", P_ + "/points/query/explain", {"query": near}), ("POST", P_ + "/points/discover/groups", {"target": 2}), ("POST", P_ + "/points/new", {}), ("HEAD", P_ + "/points/1", None),
        ]:
            assert send(method, path, body, key)[0] == 403, (name, method, path)
            checked += 1
for i in (hid, uuid):
    assert ok("GET", f"/collections/docs/points/{i}")["payload"].get("secret") == HIDDEN
print("documents: everything else is refused", flush=True)

# Another name for the same collection does not lead around the rule. Other rights still work.
assert ok("POST", "/collections/way/points/count", {}, around)["count"] == 120
assert ok("POST", "/collections/docs-only/points/count", {}, around)["count"] == 120
assert ok("POST", "/collections/docs-only/points/query", {"query": hid - 1, "lookup_from": {"collection": "way"}}, around)
assert send("POST", "/collections/docs-only/points/query", {"query": hid, "lookup_from": {"collection": "way"}}, around)[0] == 404
clean("lookup", ok("POST", "/collections/docs-only/points/query/groups", {"query": near, "group_by": "g", "limit": 20, "with_lookup": "way"}, around)["groups"][0].get("lookup"))
ok("PUT", "/collections/docs-only/points?wait=true", {"points": [{"id": 9998, "vector": {}, "payload": {}}]}, around)
ok("POST", "/collections/docs-only/points/delete?wait=true", {"points": [9998]}, around)
ok("GET", "/collections/docs-only/snapshots", key=around)
by_alias = token({"access": [], "grauri_documents": {"front": RULE}})
assert ok("POST", "/collections/front/points/count", {}, by_alias)["count"] == 120 and send("POST", "/collections/docs/points/count", {}, by_alias)[0] == 403
few = token({"access": [], "grauri_documents": {"docs": RULE}})
for body in ({"query": 2, "lookup_from": {"collection": "other"}}, {"prefetch": {"prefetch": [{"query": 2, "lookup_from": {"collection": "other"}}]}, "query": near}, {"query": 2, "lookup_from": {"collection": "docs-only"}}):
    assert send("POST", P + "/query", body, few)[0] == 403 and send("POST", P + "/query/batch", {"searches": [body]}, few)[0] == 403
assert send("POST", P + "/query/groups", {"query": near, "group_by": "g", "with_lookup": {"collection": "teams"}}, few)[0] == 403

# --- Rules that are wrong give no access. ---
for claims in [
    {"grauri_documents": {"docs": RULE}}, {"access": "r", "grauri_documents": {"docs": RULE}}, {"access": "m", "grauri_documents": {"docs": RULE}}, {"access": [{"collection": "docs", "access": "r"}], "grauri_documents": {"docs": RULE}},
    *({"access": [], "grauri_documents": x} for x in (None, {}, [], "docs", {"docs": None}, {"docs": {}}, {"docs": {"must": []}}, {"docs": {"must": [{"key": "groups", "match": {}}]}}, {"docs": {"most": RULE["must"]}}, {"docs": RULE, "other": {}})),
    {"access": [], "grauri_document": {"docs": RULE}}, {"access": [{"collection": "docs", "access": "r", "payload": {"groups": "hr"}}]}, {"access": [{"collection": "docs", "access": "r", "documents": RULE}]},
]:
    assert send("POST", P + "/count", {}, token(claims))[0] in (401, 403), claims
for rules in ({"docs": {}}, {"docs": {"must": []}}, {"docs": {"must": [{"key": "groups", "range": {"at_least": 1}}]}}, {"none": RULE}, [], "x", {"docs": None}):
    assert send("POST", "/keys", {"name": "y", "role": "reader", "collections": ["docs"], "documents": rules})[0] == 400, rules
assert send("POST", "/keys", {"name": "y", "role": "editor", "collections": ["docs"], "documents": {"docs": RULE}})[0] == 400
assert send("POST", "/keys", {"name": "y", "role": "reader", "documents": {"docs": RULE}})[0] == 400
change = lambda **k: send("POST", "/users", {"action": "update", "username": "eve", **k})[0]
assert change(role="editor") == 400 and change(role="admin", collections=None) == 400 and change(collections=None) == 400
assert change(name="Eve", role="reader", collections=LIMITED) == 200, "as a client sends it that does not know rules"
assert ok("POST", P + "/count", {}, KEYS["person"])["count"] == 120
listed = ok("GET", "/keys")["keys"][0]
assert listed["collections"] == LIMITED and listed["documents"] == documents, listed
print("documents: rules that are not understood give no access", flush=True)

# --- A change of a point or of a rule counts at once. ---
ok("POST", P + "/payload?wait=true", {"payload": {"groups": ["hr"]}, "points": [hid]})
assert ok("GET", f"{P}/{hid}", key=KEYS["key"])["id"] == hid
ok("POST", P + "/payload?wait=true", {"payload": {"groups": ["it"]}, "points": [hid]})
assert send("GET", f"{P}/{hid}", key=KEYS["key"])[0] == 404
assert change(documents={**documents, "docs": {"must": [{"key": "groups", "match": {"any": []}}]}}) == 200 and ok("POST", P + "/count", {}, KEYS["person"])["count"] == 0
assert change(documents=documents) == 200

# --- gRPC ---
twins = {"docs": "docs-only", "other": "other-only", "teams": "teams-only"}
F = m.Filter(must=[m.FieldCondition(key="secret", match=m.MatchValue(value=HIDDEN))])
sv, pre = m.SparseVector(**sparse), m.Prefetch
CALLS = {
    "query": lambda c, n: c.query_points(n("docs"), query=near, limit=30, with_payload=True, with_vectors=True),
    "id": lambda c, n: c.query_points(n("docs"), query=6, limit=30),
    "sparse": lambda c, n: c.query_points(n("docs"), query=sv, using="s", limit=30),
    "filter": lambda c, n: c.query_points(n("docs"), query=near, query_filter=F),
    "recommend": lambda c, n: c.query_points(n("docs"), query=m.RecommendQuery(recommend=m.RecommendInput(positive=[2, near], negative=[4])), limit=30),
    "discover": lambda c, n: c.query_points(n("docs"), query=m.DiscoverQuery(discover=m.DiscoverInput(target=2, context=[m.ContextPair(positive=4, negative=6)])), limit=30),
    "context": lambda c, n: c.query_points(n("docs"), query=m.ContextQuery(context=[m.ContextPair(positive=4, negative=6)]), limit=1000),
    "order": lambda c, n: c.query_points(n("docs"), query=m.OrderByQuery(order_by="n"), limit=30),
    "sample": lambda c, n: c.query_points(n("docs"), query=m.SampleQuery(sample=m.Sample.RANDOM), limit=1000),
    "fusion": lambda c, n: c.query_points(n("docs"), prefetch=[pre(query=near, limit=20), pre(query=sv, using="s", limit=20, prefetch=[pre(query=near, limit=60)])], query=m.FusionQuery(fusion=m.Fusion.RRF), limit=30),
    "formula": lambda c, n: c.query_points(n("docs"), prefetch=pre(query=near, limit=50), query=m.FormulaQuery(formula=m.SumExpression(sum=["$score", "n"])), limit=30),
    "lookup": lambda c, n: c.query_points(n("docs"), query=2, lookup_from=m.LookupLocation(collection=n("other")), limit=30),
    "batch": lambda c, n: c.query_batch_points(n("docs"), [m.QueryRequest(query=near, limit=9), m.QueryRequest(filter=F)]),
    "groups": lambda c, n: c.query_points_groups(n("docs"), query=near, group_by="g", limit=20, with_lookup=n("teams")),
    "scroll": lambda c, n: c.scroll(n("docs"), limit=7, with_vectors=True),
    "scroll all": lambda c, n: c.scroll(n("docs"), limit=1000, with_vectors=True),
    "scroll order": lambda c, n: c.scroll(n("docs"), limit=50, order_by="n"),
    "retrieve": lambda c, n: c.retrieve(n("docs"), [0, 2, hid, uuid], with_vectors=True),
    "count": lambda c, n: c.count(n("docs")),
    "count filter": lambda c, n: c.count(n("docs"), count_filter=F),
    "facet": lambda c, n: c.facet(n("docs"), "team", limit=50),
    "pairs": lambda c, n: c.search_matrix_pairs(n("docs"), sample=1000, limit=5),
    "offsets": lambda c, n: c.search_matrix_offsets(n("docs"), sample=1000, limit=5),
    "exists": lambda c, n: c.collection_exists(n("docs")),
}
OLD = ("Search", "SearchBatch", "SearchGroups", "Recommend", "RecommendBatch", "RecommendGroups", "Discover", "DiscoverBatch")
REFUSED = {
    "upsert": lambda c: c.upsert("docs", [m.PointStruct(id=hid, vector=near)]), "delete": lambda c: c.delete("docs", [hid]), "payload": lambda c: c.set_payload("docs", {"groups": "hr"}, [hid]), "index": lambda c: c.create_payload_index("docs", "groups", "keyword"),
    "snapshot": lambda c: c.create_snapshot("docs"), "snapshots": lambda c: c.list_snapshots("docs"), "all snapshots": lambda c: c.list_full_snapshots(), "drop": lambda c: c.delete_collection("docs"), "clear": lambda c: c.clear_payload("docs", [hid]),
}


def plain(x):
    if hasattr(x, "model_dump"):
        x = x.model_dump()
    if isinstance(x, dict):
        return {k: plain(v) for k, v in x.items()}
    return [plain(v) for v in x] if isinstance(x, (list, tuple)) else x


connect = lambda key, port: QdrantClient(url=f"http://127.0.0.1:{port}", grpc_port=port + 1, prefer_grpc=True, api_key=key, check_compatibility=False, timeout=30)
mains = {p: connect(KEY, p) for p in (PORT, SECOND)}
before = checked


def old_calls(client, n):
    """Requests that the client does not send any more."""
    from qdrant_client import grpc as g
    s = client.grpc_points
    pid, more = lambda i: g.PointId(num=i), {"with_payload": g.WithPayloadSelector(enable=True), "limit": 30}
    search = lambda: g.SearchPoints(collection_name=n("docs"), vector=near, **more)
    rec = lambda i=2: g.RecommendPoints(collection_name=n("docs"), positive=[pid(i)], **more)
    dis = lambda i=2: g.DiscoverPoints(collection_name=n("docs"), target=g.TargetVector(single=g.VectorExample(id=pid(i))), **more)
    group = {"group_by": "g", "group_size": 2, "limit": 20, "with_lookup": g.WithLookup(collection=n("teams"), with_payload=g.WithPayloadSelector(enable=True))}
    asks = [search(), g.SearchBatchPoints(collection_name=n("docs"), search_points=[search()]), g.SearchPointGroups(collection_name=n("docs"), vector=near, **group), rec(), g.RecommendBatchPoints(collection_name=n("docs"), recommend_points=[rec()]),
            g.RecommendPointGroups(collection_name=n("docs"), positive=[pid(2)], **group), dis(), g.DiscoverBatchPoints(collection_name=n("docs"), discover_points=[dis()])]
    for name, a in zip(OLD, asks):
        yield name, re.sub(r"time: \S+", "", str(getattr(s, name)(a)))
    for name, a in (("Recommend", rec(hid)), ("Discover", dis(hid))):
        try:
            getattr(s, name)(a)
            raise AssertionError(name + " with a hidden example")
        except Exception as e:
            assert e.code().name == "NOT_FOUND", e


for name in ("key", "token"):
    for port in (PORT, SECOND):
        c, main = connect(KEYS[name], port), mains[port]
        for what, f in CALLS.items():
            a, b = plain(f(c, lambda x: x)), plain(f(main, lambda x: twins[x]))
            clean(what, a if what != "groups" else [g["hits"] for g in a["groups"]])
            assert same(tidy(a), tidy(b)), (name, port, what, str(tidy(a))[:600], str(tidy(b))[:600])
            checked += 1
        for (what, a), (_, b) in zip(old_calls(c, lambda x: x), old_calls(main, lambda x: twins[x])):
            assert HIDDEN not in a and a == b, (what, a[:600], b[:600])
            checked += 1
        assert c.get_collection("docs").points_count == 120
        for what, f in REFUSED.items():
            try:
                f(c)
                raise SystemExit(f"gRPC {what} was allowed")
            except Exception as e:
                assert e.code().name == "PERMISSION_DENIED", (what, e)
        try:
            c.query_points("docs", query=hid)
            raise SystemExit("a hidden example")
        except Exception as e:
            assert e.code().name == "NOT_FOUND", e
print("documents: gRPC", checked - before, "answers are the same", flush=True)

# --- With indexes, and with a graph. ---
for c in ("docs", "docs-only", "other", "other-only"):
    for field, kind in (("groups", "keyword"), ("team", "keyword"), ("n", "integer"), ("secret", "keyword"), ("g", "integer")):
        ok("PUT", f"/collections/{c}/index?wait=true", {"field_name": field, "field_schema": kind})
time.sleep(1)
reads("with indexes")
servers[0].send_signal(signal.SIGKILL)
servers[0].wait()
servers[0] = start(PORT)
for _ in range(100):
    if send("POST", "/collections/docs/points/count", {})[0] == 200:
        break
    time.sleep(0.1)
reads("after a restart")

seen, hidden = make(6000, 1)
for i, config in enumerate((settings, quantized)):
    config = {**config, "hnsw_config": {"full_scan_threshold": 10}}
    fill(f"big{i}", seen, hidden, config)
for _ in range(300):
    if all(ok("GET", f"/collections/big{i}")["indexed_vectors_count"] >= 11000 for i in (0, 1)):
        break
    time.sleep(0.5)
else:
    sys.exit("the search index was not built")
for i in (0, 1):
    part = token({"access": [], "grauri_documents": {f"big{i}": RULE}})
    # Few, some and most points are visible, which takes different ways through the index.
    rare = token({"access": [], "grauri_documents": {f"big{i}": {"must": [*RULE["must"], {"key": "n", "match": {"value": 7}}]}}})
    most = token({"access": [], "grauri_documents": {f"big{i}": {"must_not": [{"key": "secret", "match": {"value": HIDDEN}}, {"key": "n", "match": {"value": 7}}]}}})
    for indexed in (False, True):
        if indexed:
            for c in (f"big{i}", f"big{i}-only"):
                [ok("PUT", f"/collections/{c}/index?wait=true", {"field_name": f, "field_schema": k}) for f, k in (("groups", "keyword"), ("n", "integer"), ("team", "keyword"))]
        for key, own in ((part, {}), (rare, {"must": [{"key": "n", "match": {"value": 7}}]}), (most, {"must_not": [{"key": "n", "match": {"value": 7}}]})):
            found = usual = 0
            for k in range(40):
                body = {"query": vec(), "limit": 10, "with_payload": True, "params": {"quantization": {"rescore": bool(k % 2)}}}
                if k % 4 == 1:
                    body["filter"] = {"must": [{"key": "team", "match": {"any": ["a", HIDDEN]}}]}
                a = ok("POST", f"/collections/big{i}/points/query", body, key)["points"]
                seen_by = {"must": [RULE, *(f for f in (body.get("filter"), own) if f)]}
                c = ok("POST", f"/collections/big{i}/points/query", {**body, "filter": seen_by})["points"]
                clean("graph", a)
                body["filter"], body["params"] = {"must": [f for f in (body.get("filter"), own) if f]}, {"exact": True}
                b = ok("POST", f"/collections/big{i}-only/points/query", body)["points"]
                assert len(a) == len(b)
                usual += len({x["id"] for x in c} & {x["id"] for x in b}) / len(b)
                found += len({x["id"] for x in a} & {x["id"] for x in b}) / len(b)
            print(f"  found {found / 40:.1%} of the nearest points, with the rule as a normal filter {usual / 40:.1%}")
            assert found > min(38, usual - 1)
            checked += 40
print("documents: large collections", flush=True)
assert all(p.poll() is None for p in servers)
print(f"documents: ok, {checked} checks")
