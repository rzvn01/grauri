#!/usr/bin/env python3
"""Sends many requests with many tokens to a reference server and to grauri and
compares who may do what. Both must run with tokens turned on and the API key
in TOKEN_KEY. usage: tokens.py <reference url> <grauri url>"""
import base64, hashlib, hmac, json, os, sys, time, urllib.error, urllib.request

KEY = os.environ["TOKEN_KEY"]
URLS = sys.argv[1:3]
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def token(claims, key=KEY, alg="HS256"):
    signed = b64(json.dumps({"alg": alg, "typ": "JWT"}).encode()) + "." + b64(json.dumps(claims).encode())
    return signed + "." + (b64(hmac.new(key.encode(), signed.encode(), hashlib.sha256).digest()) if alg == "HS256" else "")


def send(url, key, method, path, body=None):
    r = urllib.request.Request(url + path, method=method, data=None if body is None else json.dumps(body).encode(), headers={"content-type": "application/json"})
    if key:
        r.add_header("api-key", key)
    try:
        return 200, urllib.request.urlopen(r, timeout=20).read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def prepare(url):
    for c in ("a", "b", "users", "made"):
        send(url, KEY, "DELETE", f"/collections/{c}")
    for c in ("a", "b", "users"):
        assert send(url, KEY, "PUT", f"/collections/{c}", {"vectors": {"size": 2, "distance": "Dot"}})[0] == 200
        assert send(url, KEY, "PUT", f"/collections/{c}/points?wait=true", {"points": [{"id": i, "vector": [i, 1], "payload": {"who": f"u{i}", "n": i}} for i in range(1, 9)]})[0] == 200
    send(url, KEY, "POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "a", "alias_name": "nick"}}]})


on = lambda *l: {"access": [{"collection": c, "access": r} for c, r in l]}
exists = lambda c, *l: {"value_exists": {"collection": c, "matches": [{"key": k, "value": v} for k, v in l]}}
now = int(time.time())
tokens = {
    "none": None, "full key": KEY, "wrong key": "nonsense", "no claims": token({}), "manage": token({"access": "m"}), "read": token({"access": "r"}),
    "a read": token(on(("a", "r"))), "a write": token(on(("a", "rw"))), "a points": token(on(("a", "prw"))), "a and b": token(on(("a", "rw"), ("b", "r"))), "alias": token(on(("nick", "rw"))), "alias and a": token(on(("nick", "rw"), ("a", "r"))),
    "nothing": token({"access": []}), "expired": token({"access": "m", "exp": now - 100}), "expired just now": token({"access": "m", "exp": now - 5}), "valid for a while": token({"access": "r", "exp": now + 600}),
    "other signature": token({"access": "m"}, "other"), "unsigned": token({"access": "m"}, alg="none"), "garbage": "a.b.c", "manage one": token(on(("a", "m"))), "twice": token(on(("a", "r"), ("a", "rw"))),
    "payload": token({"access": [{"collection": "a", "access": "r", "payload": {"n": 1}}]}), "odd access": token({"access": "x"}), "subject": token({"access": "r", "sub": "me"}), "unknown claim": token({"access": "r", "color": "red"}),
    "user exists": token({"access": "r", **exists("users", ("who", "u3"))}), "user is gone": token({"access": "m", **exists("users", ("who", "nobody"))}),
    "user half": token({"access": "m", **exists("users", ("who", "u3"), ("n", 4))}), "user nowhere": token({"access": "m", **exists("nope", ("who", "u3"))}),
}
Q = {"query": [1, 1], "limit": 2}
P = {"points": [{"id": 1, "vector": [1, 1], "payload": {"who": "u1", "n": 1}}]}
A = "/collections/a"
requests = [
    ("GET", "/collections"), ("GET", "/aliases"), ("GET", A), ("GET", A + "/exists"), ("GET", A + "/aliases"), ("GET", "/collections/b"), ("GET", "/collections/nick"), ("GET", "/collections/nope"),
    ("POST", A + "/points/query", Q), ("POST", "/collections/nick/points/query", Q), ("POST", A + "/points/query/batch", {"searches": [Q]}), ("POST", A + "/points/search", {"vector": [1, 1], "limit": 1}),
    ("POST", A + "/points/query", {"query": 1, "lookup_from": {"collection": "b"}}), ("POST", A + "/points/query", {"query": [1, 1], "prefetch": {"query": 1, "lookup_from": {"collection": "b"}}}),
    ("POST", A + "/points/query/batch", {"searches": [{"query": 1, "lookup_from": {"collection": "b"}}]}), ("POST", A + "/points/query/groups", {**Q, "group_by": "n", "with_lookup": "b"}),
    ("POST", A + "/points/query/groups", {**Q, "group_by": "n", "with_lookup": {"collection": "a"}}), ("POST", A + "/points/search/matrix/pairs", {}),
    ("POST", A + "/points/scroll", {}), ("POST", A + "/points/count", {}), ("POST", A + "/points", {"ids": [1]}), ("GET", A + "/points/1"),
    ("PUT", A + "/index", {"field_name": "n", "field_schema": "integer"}), ("POST", A + "/facet", {"key": "n"}), ("DELETE", A + "/index/n"),
    ("PUT", A + "/points?wait=true", P), ("PUT", "/collections/b/points?wait=true", P), ("PUT", "/collections/nick/points?wait=true", P), ("POST", A + "/points/payload?wait=true", {"payload": {"z": 1}, "points": [1]}),
    ("POST", A + "/points/delete?wait=true", {"points": [77]}), ("POST", A + "/points/batch?wait=true", {"operations": [{"delete": {"points": [78]}}]}), ("PUT", A + "/points/vectors?wait=true", {"points": [{"id": 1, "vector": [1, 1]}]}),
    ("PUT", A + "/vectors/extra?wait=true", {"sparse": {}}), ("DELETE", A + "/vectors/extra?wait=true"), ("GET", A + "/snapshots"), ("POST", A + "/snapshots"), ("DELETE", A + "/snapshots/none"),
    ("GET", A + "/snapshots/none"), ("PUT", A + "/snapshots/recover", {"location": "file:///none"}), ("PATCH", A, {"hnsw_config": {"m": 16}}), ("PUT", "/collections/made", {"vectors": {"size": 2, "distance": "Dot"}}), ("DELETE", "/collections/made"),
    ("POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "a", "alias_name": "nick"}}]}), ("GET", "/metrics"), ("GET", "/"), ("GET", "/healthz"),
]
for u in URLS:
    prepare(u)
same = different = 0
for name, key in tokens.items():
    for r in requests:
        (a, raw), (b, own) = (send(u, key, *r) for u in URLS)
        if r[1] in ("/collections", "/aliases") and a == b == 200:
            a, b = (sorted(sorted(x.items()) for x in json.loads(t)["result"][r[1].strip("/")]) for t in (raw, own))
        # Only who may do what is compared, not why a permitted request fails.
        a, b = (x if x in (401, 403) or isinstance(x, list) else "allowed" for x in (a, b))
        if a == b:
            same += 1
        else:
            different += 1
            print(f"DIFFERENT {name}: {' '.join(r[:2])} {json.dumps(r[2:])[:90]} reference {a} grauri {b} {own[:120]}")
# The same rights over gRPC.
import warnings
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")
calls = {
    "search": lambda c: c.query_points("a", query=[1.0, 1.0]), "lookup": lambda c: c.query_points("a", query=1, lookup_from=m.LookupLocation(collection="b")), "count b": lambda c: c.count("b"),
    "upsert": lambda c: c.upsert("a", [m.PointStruct(id=1, vector=[1, 1])], wait=True), "index": lambda c: c.create_payload_index("a", "n", "integer"), "name": lambda c: c.create_vector_name("a", "extra", m.SparseVectorNameConfig(sparse=m.SparseVectorConfig())),
    "snapshot": lambda c: c.create_snapshot("a"), "create": lambda c: c.recreate_collection("made", vectors_config={}), "list": lambda c: sorted(x.name for x in c.get_collections().collections),
}
for name, key in tokens.items():
    a, b = (QdrantClient(url=u, grpc_port=int(u.rsplit(":", 1)[1]) + 1, prefer_grpc=True, api_key=key, check_compatibility=False, timeout=20) for u in URLS)
    for what, f in calls.items():
        got = []
        for c in (a, b):
            try:
                r = f(c)
                got.append(r if what == "list" else "allowed")
            except Exception as e:
                code = e.code().name if hasattr(e, "code") else type(e).__name__
                got.append(code if code in ("PERMISSION_DENIED", "UNAUTHENTICATED") else "allowed" if hasattr(e, "code") else code)
        if got[0] == got[1]:
            same += 1
        else:
            different += 1
            print(f"DIFFERENT {name}: gRPC {what} reference {got[0]} grauri {got[1]}")
print(f"{same} identical, {different} different")
sys.exit(bool(different))
