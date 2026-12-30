#!/usr/bin/env python3
"""Copies everything from a reference server to grauri, compares, and copies it back.
usage: moving.py <reference url> <grauri url> <grauri binary>"""
import subprocess, sys, uuid
from common import *

binary = sys.argv[3]
for c in (A, B):
    for x in c.get_collections().collections:
        c.delete_collection(x.name)
A.create_collection("many", vectors_config={"d": m.VectorParams(size=DIM, distance=D.COSINE), "e": m.VectorParams(size=4, distance=D.EUCLID, datatype="uint8"),
    "late": m.VectorParams(size=4, distance=D.DOT, multivector_config=m.MultiVectorConfig(comparator=m.MultiVectorComparator.MAX_SIM))}, sparse_vectors_config={"s": m.SparseVectorParams(modifier=m.Modifier.IDF)},
    hnsw_config=m.HnswConfigDiff(m=20), metadata={"team": "a", "n": 3}, quantization_config=m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8")))
for f, t in (("city", "keyword"), ("n", m.IntegerIndexParams(type="integer", lookup=True, range=True)), ("text", m.TextIndexParams(type="text", tokenizer="word", stemmer=m.SnowballParams(type="snowball", language="english"))), ("at", "datetime"), ("where", "geo")):
    A.create_payload_index("many", f, field_schema=t, wait=True)
rows = [m.PointStruct(id=i if i % 3 else str(uuid.UUID(int=i * 991 + 5)), vector={"d": vec(), **({"e": [1, 2, i % 200, 4], "s": sparse()} if i % 4 else {}), **({"late": [vec(4) for _ in range(1 + i % 3)]} if i % 5 else {})},
    payload={"n": i, "city": R.choice(["Cluj", "Bonn"]), "text": "running robots " * (i % 4), "at": "2026-01-01T00:00:00Z", "where": {"lat": 1.5, "lon": i / 100}, "deep": {"x": [None, 1.25, "é"]}}) for i in range(3000)]
for i in range(0, 3000, 500):
    A.upsert("many", rows[i:i + 500], wait=True)
A.create_collection("one name", vectors_config=m.VectorParams(size=4, distance=D.DOT))
A.upsert("one name", [m.PointStruct(id=i, vector=vec(4)) for i in range(300)], wait=True)
A.create_collection("nothing", vectors_config={})
A.update_collection_aliases([m.CreateAliasOperation(create_alias=m.CreateAlias(collection_name="many", alias_name="nick"))])


def copy(a, b, *more, code=0):
    key = os.environ.get("GRAURI_API_KEY", "")
    keys = {k: key for k, url in (("FROM_API_KEY", a), ("TO_API_KEY", b)) if url == sys.argv[2]}
    p = subprocess.run([binary, "copy", a, b, *more], capture_output=True, text=True, timeout=120, env={**os.environ, **keys})
    assert p.returncode == code, (p.returncode, p.stdout, p.stderr)
    return p.stdout + p.stderr


def compare(tag):
    for name in ("many", "one name", "nothing"):
        same(f"{tag} count {name}", lambda c: c.count(name))
        same(f"{tag} points {name}", lambda c: c.scroll(name, limit=5000, with_vectors=True))
    same(tag + " settings", lambda c: (lambda i: (i.config.params.vectors, i.config.params.sparse_vectors, i.config.hnsw_config.m, i.config.quantization_config.scalar.type, i.config.metadata, sorted((k, v.data_type) for k, v in i.payload_schema.items())))(c.get_collection("many")))
    same(tag + " aliases", lambda c: c.get_aliases())
    exact = m.SearchParams(exact=True)
    for k in range(3):
        q, s = vec(), sparse()
        same(f"{tag} search {k}", lambda c: c.query_points("nick", query=q, using="d", limit=10, search_params=exact))
        same(f"{tag} sparse {k}", lambda c: c.query_points("nick", query=s, using="s", limit=10))
        same(f"{tag} text {k}", lambda c: c.count("many", count_filter=F(must=[fc("text", match=m.MatchText(text="run robot")), fc("n", range=m.Range(lt=500 * k + 100))])))


out = copy(sys.argv[1], sys.argv[2])
assert "3 of 3 collections copied" in out, out
compare("to grauri")
B.upsert("many", [m.PointStruct(id=1, vector={}, payload={"changed": 1})], wait=True)
out = copy(sys.argv[1], sys.argv[2])
assert "0 of 3" in out and B.retrieve("many", [1])[0].payload == {"changed": 1}, "existing data must be safe: " + out
copy(sys.argv[1], sys.argv[2], "--continue", "many")
compare("again")
for x in ("many", "one name", "nothing"):
    A.delete_collection(x)
copy(sys.argv[2], sys.argv[1])
compare("back")
for c in (A, B):
    for x in ("many", "one name", "nothing"):
        c.delete_collection(x)
finish(mistakes=0, hollow=6)
