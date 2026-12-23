#!/usr/bin/env python3
"""Why a point is missing from a result, and the check of the accuracy in the background.
Every answer is compared with a calculation of its own. usage: explain.py <grauri binary> [port]"""
import atexit, base64, hashlib, hmac, http.client, json, os, subprocess, sys, tempfile, time
import numpy as np

binary, PORT = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 8400
KEY, READ, N, DIM = "a-long-test-key", "a-read-only-key", 20000, 32
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def token(claims):
    signed = b64(b'{"alg":"HS256"}') + "." + b64(json.dumps(claims).encode())
    return signed + "." + b64(hmac.new(KEY.encode(), signed.encode(), hashlib.sha256).digest())


def start(port, where, **more):
    env = {"GRAURI_DATA": where, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_CACHE": f"/tmp/explain-cache-{port}",
           "GRAURI_API_KEY": KEY, "GRAURI_READ_ONLY_API_KEY": READ, "GRAURI_TOKENS": "true", **more}
    p = subprocess.Popen([binary], env=env, stdout=subprocess.DEVNULL, stderr=open(f"/tmp/explain-{port}.log", "w"))
    atexit.register(p.kill)
    for _ in range(300):
        try:
            if send("GET", "/readyz", port=port)[0] == 200:
                return p
        except OSError:
            pass
        assert p.poll() is None, open(f"/tmp/explain-{port}.log").read()[-300:]
        time.sleep(0.1)
    sys.exit("does not start")


def send(method, path, body=None, key=KEY, port=PORT):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", "api-key": key})
    r = c.getresponse()
    return r.status, r.read()


def ok(method, path, body=None, **more):
    status, r = send(method, path, body, **more)
    assert status == 200, (path, status, r[:300])
    return json.loads(r)["result"]


query = lambda c, body: [p["id"] for p in ok("POST", f"/collections/{c}/points/query", body)["points"]]
explain = lambda c, id, body: ok("POST", f"/collections/{c}/points/explain", {**body, "id": id})
done = lambda what: print("explain:", what, flush=True)


def indexed(c, port=PORT):
    for _ in range(600):
        if ok("GET", f"/collections/{c}", port=port)["indexed_vectors_count"] > N - 2000:
            return
        time.sleep(0.2)
    sys.exit("the index is not complete")


def metrics(c, port=PORT):
    lines = [l.rsplit(" ", 1) for l in send("GET", "/metrics", port=port)[1].decode().splitlines()]
    return [int(v) for n in ("checks", "expected", "found") for k, v in lines if k == f'grauri_recall_{n}_total{{collection="{c}"}}']


R = np.random.default_rng(3)
V = R.normal(size=(N, DIM)).astype(np.float32)
payload = lambda i: {"n": i, "tenth": i % 10, "tags": ["a", "b"] if i % 2 else ["c"], "empty": [], "nothing": None, "text": f"word{i % 50} common", "at": {"lat": 40 + i % 10, "lon": 20}, "parts": [{"x": 1, "y": i % 3}]}
terms = lambda i: {"indices": [i % 100, 100 + i % 7], "values": [1 + i % 5, 0.5]}
data = tempfile.mkdtemp()
p = start(PORT, data, GRAURI_RECALL_SECONDS="2")
weak = {"m": 4, "ef_construct": 8, "full_scan_threshold": 0}
for name, more in (("plain", {"hnsw_config": weak}), ("short", {"hnsw_config": {"m": 16, "full_scan_threshold": 0}, "quantization_config": {"binary": {}}}), ("exact", {})):
    ok("PUT", f"/collections/{name}", {"vectors": {"": {"size": DIM, "distance": "Euclid" if name == "exact" else "Dot"}, "more": {"size": 2, "distance": "Dot"}}, "sparse_vectors": {"s": {}}, **more})
    ok("PUT", f"/collections/{name}/index?wait=true", {"field_name": "text", "field_schema": {"type": "text", "scoring": True}})
    for a in range(0, N, 2000):
        ok("PUT", f"/collections/{name}/points?wait=true", {"points": [{"id": i, "vector": {"": V[i].tolist(), "s": terms(i)}, "payload": payload(i)} for i in range(a, a + 2000)]})
indexed("plain"), indexed("short")

# --- Places and scores, against numpy. ---
q = R.normal(size=DIM).astype(np.float32)
Q = {"query": q.tolist(), "limit": 10}
order = np.argsort(-(V @ q), kind="stable")
far = np.argsort(((V - q) ** 2).sum(1), kind="stable")
assert explain("plain", 10**9, Q) == {"id": 10**9, "exists": False, "returned": False, "reason": "missing", "message": "there is no point with this id"}
for c, right in (("plain", order), ("short", order), ("exact", far)):
    given = query(c, Q)
    for place in (0, 5, 9, 10, 700, N - 1):
        i = int(right[place])
        e = explain(c, i, Q)
        score = float(np.sqrt(((V[i] - q) ** 2).sum())) if c == "exact" else float(V[i] @ q)
        assert (e["rank"], e["ties"], e["compared"]) == (place + 1, 0, N) and abs(e["score"] - score) < 1e-3, (c, place, e)
        assert e["returned"] == (i in given) and e["place"] == (given.index(i) + 1 if i in given else None), e
        assert e["reason"] == (None if i in given else "rank" if place > 9 else e["reason"]) and e["exists"] and e["failed"] == [], e
e = explain("exact", int(far[3]), {**Q, "offset": 5})
assert (e["returned"], e["place"], e["reason"]) == (False, 4, "offset")
e = explain("exact", int(far[3]), {**Q, "score_threshold": 0.1})
assert (e["reason"], e["rank"]) == ("score_threshold", 4)
assert explain("exact", 5, {"query": 5})["reason"] == "example"
assert explain("exact", 5, {"query": [1, 1], "using": "more"})["reason"] == "no_vector"
done("places and scores")

# --- Each kind of condition. ---
fails = {
    "value": {"key": "tenth", "match": {"value": 3}}, "any": {"key": "tenth", "match": {"any": [3, 4]}}, "except": {"key": "tenth", "match": {"except": [7]}},
    "text": {"key": "text", "match": {"text": "missing"}}, "phrase": {"key": "text", "match": {"phrase": "common word7"}}, "prefix": {"key": "text", "match": {"prefix": "x"}},
    "range": {"key": "n", "range": {"gt": 7}}, "count": {"key": "tags", "values_count": {"gt": 2}}, "radius": {"key": "at", "geo_radius": {"center": {"lat": 0, "lon": 0}, "radius": 10}},
    "box": {"key": "at", "geo_bounding_box": {"top_left": {"lat": 1, "lon": 0}, "bottom_right": {"lat": 0, "lon": 1}}},
    "polygon": {"key": "at", "geo_polygon": {"exterior": {"points": [{"lat": 0, "lon": 0}, {"lat": 0, "lon": 1}, {"lat": 1, "lon": 1}, {"lat": 0, "lon": 0}]}}},
    "empty": {"is_empty": {"key": "n"}}, "null": {"is_null": {"key": "n"}}, "id": {"has_id": [8, 9]}, "vector": {"has_vector": "more"},
    "slice": None, "nested": {"nested": {"key": "parts", "filter": {"must": [{"key": "y", "match": {"value": 2}}]}}},
}
fails["slice"] = next(s for s in ({"slice": {"total": 2, "index": i}} for i in (0, 1)) if not ok("POST", "/collections/exact/points/count", {"filter": {"must": [s, {"has_id": [7]}]}})["count"])
good, bad = {"key": "n", "match": {"value": 7}}, {"key": "tenth", "match": {"value": 3}}
for kind, c in fails.items():
    for f, at, rule in (({"must": [good, c]}, "filter.must[1]", "must"), ({"must": c}, "filter.must", "must"), ({"must": [{"must": [good, c]}]}, "filter.must[0].must[1]", "must")):
        e = explain("exact", 7, {**Q, "filter": f})
        assert e["reason"] == "filter" and [(x["at"], x["rule"], x["condition"]) for x in e["failed"]] == [(at, rule, c)], (kind, e)
    e = explain("exact", 7, {**Q, "filter": {"should": [c, bad]}})
    [x] = e["failed"]
    assert (x["at"], x["needs"], x["matched"], [y["at"] for y in x["conditions"]]) == ("filter.should", 1, 0, ["filter.should[0]", "filter.should[1]"]), (kind, e)
    e = explain("exact", 7, {**Q, "filter": {"min_should": {"conditions": [good, c, bad], "min_count": 2}}})
    [x] = e["failed"]
    assert (x["at"], x["needs"], x["matched"], [y["condition"] for y in x["conditions"]]) == ("filter.min_should", 2, 1, [c, bad]), (kind, e)
    e = explain("exact", 7, {**Q, "filter": {"must_not": [bad, {"must_not": [c]}]}})
    assert [(x["at"], x["rule"]) for x in e["failed"]] == [("filter.must_not[1]", "must_not")], (kind, e)
    assert explain("exact", 7, {**Q, "filter": {"must_not": [c], "should": [c, good]}})["failed"] == []
e = explain("exact", 7, {**Q, "filter": {"must": bad}})
passing = [i for i in far if i % 10 == 3]
better = sum(1 for i in passing if ((V[i] - q) ** 2).sum() < ((V[7] - q) ** 2).sum())
assert e["failed"][0]["values"] == [7] and (e["rank"], e["compared"]) == (better + 1, len(passing)), e
e = explain("exact", int(passing[2]), {**Q, "limit": 2, "filter": {"must": bad}})
assert (e["reason"], e["rank"]) == ("rank", 3)
done(f"{len(fails)} kinds of conditions")

# --- What the index and short codes miss. ---
seen = {"plain": set(), "short": set()}
for c, params in (("plain", {"hnsw_ef": 1}), ("short", {"quantization": {"oversampling": 1}})):
    for _ in range(40):
        v = R.normal(size=DIM).astype(np.float32)
        body = {"query": v.tolist(), "limit": 10, "params": params}
        given = query(c, body)
        for i in np.argsort(-(V @ v))[:10].tolist():
            if i not in given:
                e = explain(c, i, body)
                assert e["rank"] <= 10 and e["reason"] in ("index", "compression"), e
                seen[c].add(e["reason"])
                exact = explain(c, i, {**body, "params": {"exact": True}})
                assert exact["returned"] and exact["place"] == exact["rank"] == e["rank"], exact
assert seen["plain"] == {"index"} and "compression" in seen["short"], seen
ok("PUT", "/collections/same", {"vectors": {"size": 2, "distance": "Dot"}})
ok("PUT", "/collections/same/points?wait=true", {"points": [{"id": i, "vector": [1, 1]} for i in range(50)]})
missing = next(i for i in range(50) if i not in query("same", {"query": [1, 1]}))
e = explain("same", missing, {"query": [1, 1]})
assert (e["reason"], e["rank"], e["ties"]) == ("ties", 1, 49), e
done(f"missed by the index or by codes: {seen}")

# --- Other kinds of queries. ---
ids = [int(i) for i in order[:3]]
kinds = {
    "recommend": {"recommend": {"positive": ids[:2], "negative": [ids[2]]}}, "best score": {"recommend": {"positive": ids, "strategy": "best_score"}},
    "discover": {"discover": {"target": ids[0], "context": [{"positive": ids[1], "negative": ids[2]}]}}, "context": {"context": [{"positive": ids[1], "negative": ids[2]}]},
    "feedback": {"relevance_feedback": {"target": ids[0], "feedback": [{"example": ids[1], "score": 1}, {"example": ids[2], "score": 0}], "strategy": {"naive": {"a": 1, "b": 1, "c": 1}}}},
    "sparse": {"indices": [7, 103], "values": [1, 1]}, "text": {"text": "word7 common"}, "order": {"order_by": {"key": "n", "direction": "desc"}}, "id order": None,
}
for kind, k in kinds.items():
    body = {"query": k, "using": {"sparse": "s", "text": "text"}.get(kind), "limit": 40, "params": {"exact": True}, "filter": {"must": [{"key": "tenth", "match": {"any": [1, 3, 7]}}]}}
    rows = ok("POST", "/collections/exact/points/query", {**body, "limit": N})["points"]
    for at in (0, 20, 39, 45, 60):
        e = explain("exact", rows[at]["id"], body)
        first = next(i for i, r in enumerate(rows) if r["score"] == rows[at]["score"]) if "order" not in kind else at
        ties = sum(r["score"] == rows[at]["score"] for r in rows) - 1 if "order" not in kind else 0
        assert (e["rank"], e["ties"], e["compared"]) == (first + 1, ties, len(rows)) and e["place"] == (at + 1 if at < 40 else None), (kind, at, e)
        assert e["reason"] == (None if at < 40 else "rank" if first >= 40 else "ties"), (kind, at, e)
        assert e["score"] is None if "order" in kind else abs(e["score"] - rows[at]["score"]) < 1e-5, (kind, e)
assert explain("exact", 8, {"query": {"indices": [7], "values": [1]}, "using": "s"})["reason"] == "no_match"
assert explain("exact", 8, {"query": {"text": "word7"}, "using": "text"})["reason"] == "no_match"
assert explain("exact", 8, {"query": {"sample": "random"}})["reason"] == "unexplained"
body = {"query": {"nearest": q.tolist(), "mmr": {"diversity": 0.9, "candidates_limit": 50}}, "limit": 10}
given = query("exact", body)
left = next(int(i) for i in far[:50] if i not in given)
assert explain("exact", left, body)["reason"] == "mmr" and explain("exact", int(far[60]), body)["reason"] == "rank" and explain("exact", given[4], body)["place"] == 5
done("other kinds of queries")

# --- Prefetch and fusion. ---
part = [{"query": q.tolist(), "limit": 30, "filter": {"must_not": [{"has_id": [int(far[2])]}]}}, {"query": {"indices": [7], "values": [1]}, "using": "s", "limit": 100}]
for fusion in ({"fusion": "rrf"}, {"fusion": "dbsf"}, {"rrf": {"k": 5, "weights": [1, 3]}}, {"formula": {"sum": ["$score[0]", "$score[1]"]}}, q.tolist()):
    body = {"prefetch": part, "query": fusion, "limit": 15}
    rows = query("exact", {**body, "limit": 1000})
    for i in (rows[0], rows[14], rows[-1]):
        e = explain("exact", i, body)
        assert e["place"] == (rows.index(i) + 1 if rows.index(i) < 15 else None) and e["rank"] <= rows.index(i) + 1 <= e["rank"] + e["ties"] and e["compared"] == len(rows), (fusion, e)
        dense, sparse = e["prefetch"]
        assert dense["rank"] == far.tolist().index(i) + (far.tolist().index(i) < 2) and dense["returned"] == (i in far[:31]), dense
        assert sparse["reason"] in ((None, "ties") if i % 100 == 7 else ("no_match",)), sparse
    e = explain("exact", int(far[2]), body)
    assert (e["reason"], e["prefetch"][0]["reason"], e["prefetch"][0]["failed"][0]["at"]) == ("prefetch", "filter", "prefetch[0].filter.must_not[0]"), e
    e = explain("exact", rows[0], {**body, "filter": {"must": bad}})
    assert e["reason"] == ("filter" if rows[0] % 10 != 3 else e["reason"]) and (rows[0] % 10 == 3 or e["prefetch"][0]["failed"][0]["at"] == "filter.must"), e
e = explain("exact", 5, {"prefetch": {"prefetch": part, "query": {"fusion": "rrf"}, "filter": {"must": bad}}, "query": q.tolist()})
assert e["prefetch"][0]["prefetch"][0]["failed"][0]["at"] == "prefetch.filter.must", e
done("prefetch and fusion")

# --- Rights. ---
only = token({"access": [{"collection": "exact", "access": "r"}]})
ask = lambda c, body, key: send("POST", f"/collections/{c}/points/explain", body, key)
assert ask("exact", {**Q, "id": 5}, only)[0] == ask("plain", {**Q, "id": 5}, READ)[0] == 200
other = {"lookup_from": {"collection": "plain"}, "query": 5}
for key, code in ((only, 403), (READ, 200)):
    assert ask("plain", {**Q, "id": 5}, key)[0] == code
    for body in (other, {"prefetch": [other], "query": {"fusion": "rrf"}}, {"prefetch": {"prefetch": other, "query": {"fusion": "rrf"}}, "query": q.tolist()}):
        assert ask("exact", {**body, "id": 6}, key)[0] == code, (body, code)
no = lambda name: ask(name, {**Q, "id": 5}, only)
assert no("plain")[0] == no("none")[0] == 403 and no("plain")[1].replace(b"plain", b"") == no("none")[1].replace(b"none", b"")
assert ask("exact", {**Q, "id": 5}, "wrong")[0] == 401
for body in (Q, {**Q, "id": "x"}, {**Q, "id": 5, "group_by": "n"}, {"id": 5, "query": [1]}, {**Q, "id": 5, "filter": {"must": [{"key": "a"}]}}, {"id": 5, "query": {"fusion": "rrf"}}):
    assert ask("exact", body, READ)[0] == 400, body
done("rights and mistakes")

# --- Limits. ---
begin = time.time()
s, r = ask("exact", {**Q, "id": 5, "filter": {"must": [{"is_empty": {"key": "zz"}}] * 200000}}, READ)
assert s == 400 and b"seconds" in r and time.time() - begin < 45, (s, r[:200])
s, r = ask("exact", {**Q, "id": 5, "filter": {"must": [bad] * 100000}}, READ)
assert s == 200 and len(json.loads(r)["result"]["failed"]) == 100 and len(r) < 50000, (s, len(r))
long = {"key": "n", "match": {"any": list(range(10**6, 10**6 + 5000))}}
assert "condition" not in explain("exact", 5, {**Q, "filter": {"must": long}})["failed"][0]
begin = time.time()
s, r = ask("exact", {"id": 5, "prefetch": [{**Q, "limit": N}] * 2000, "query": {"fusion": "rrf"}}, READ)
assert s == 400 and time.time() - begin < 45, (s, r[:200])
assert p.poll() is None
done("limits")

# --- The check in the background. ---
def load(c, seconds, port=PORT, fused=False):
    hits, end = [], time.time() + seconds
    while time.time() < end:
        v = R.normal(size=DIM).astype(np.float32)
        body = {"query": v.tolist(), "limit": 10, "params": {"hnsw_ef": 150}}
        found = [x["id"] for x in ok("POST", f"/collections/{c}/points/query", {"prefetch": body, "query": {"fusion": "rrf"}} if fused else body, port=port)["points"]]
        hits.append(len(set(found) & set(np.argsort(-(V @ v))[:10].tolist())))
    return sum(hits) / len(hits) / 10


before = metrics("plain")
right = load("plain", 40)
checks, expected, found = (a - b for a, b in zip(metrics("plain"), before))
assert 10 <= checks <= 22 and expected == 10 * checks and abs(found / expected - right) < 0.15, (checks, expected, found, right)
before = metrics("short")[0]
load("short", 5, fused=True)
assert metrics("short")[0] > before
load("exact", 5)
assert metrics("exact") == [0, 0, 0], "a collection that is compared completely needs no check"
done(f"recall in the background {found / expected:.2f} after {checks} checks, really {right:.2f}")
p.kill(), p.wait()
p = start(PORT, data, GRAURI_RECALL_SECONDS="0")
indexed("plain"), load("plain", 5)
assert metrics("plain") == [0, 0, 0]
p.kill(), p.wait()
pair = [start(PORT + 10 * i, data, GRAURI_RECALL_SECONDS="2", GRAURI_ADVERTISE="127.0.0.1") for i in (1, 2)]
indexed("plain", PORT + 20), load("plain", 6, PORT + 20)
assert metrics("plain", PORT + 20)[0] > 0 and metrics("plain", PORT + 10) == [0, 0, 0]
[x.kill() for x in pair]
assert subprocess.run([binary], env={"GRAURI_RECALL_SECONDS": "1", "GRAURI_DATA": data}, capture_output=True).returncode == 2
done("turned off, and on a standby")
print("explain ok")
