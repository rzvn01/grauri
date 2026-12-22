#!/usr/bin/env python3
"""Backup and restore. usage: snapshots.py <url>"""
import sys, requests
from qdrant_client import QdrantClient, models as m
url = sys.argv[1]
c = QdrantClient(url=url, prefer_grpc=False)
for n in ("snap", "snap2"):
    c.delete_collection(n)
c.create_collection("snap", vectors_config={
    "d": m.VectorParams(size=3, distance=m.Distance.DOT),
    "l": m.VectorParams(size=2, distance=m.Distance.DOT, multivector_config=m.MultiVectorConfig(comparator="max_sim"))},
    sparse_vectors_config={"s": m.SparseVectorParams()})
c.create_payload_index("snap", "n", "integer")
c.upsert("snap", [m.PointStruct(id=i, vector={"d": [i, 1, 0], "l": [[i, 1], [2, i]], "s": m.SparseVector(indices=[i, 5000], values=[1, 2])}, payload={"n": i}) for i in range(1200)], wait=True)


def everything(n):
    return c.scroll(n, limit=5000, with_vectors=True)[0]


before = everything("snap")
s = c.create_snapshot("snap")
assert [x.name for x in c.list_snapshots("snap")] == [s.name] and s.size > 1000
data = requests.get(f"{url}/collections/snap/snapshots/{s.name}").content
assert len(data) == s.size
c.delete("snap", m.Filter(must=[m.FieldCondition(key="n", range=m.Range(lt=700))]), wait=True)
c.upsert("snap", [m.PointStruct(id=9999, vector={}, payload={})], wait=True)
assert c.recover_snapshot("snap", f"file:///data/snapshots/snap/{s.name}")
assert everything("snap") == before, "restore in place differs"


def upload(content):
    return requests.post(f"{url}/collections/snap2/snapshots/upload", files={"snapshot": ("x", content)})


r = upload(data)
assert r.status_code == 200, r.text
assert everything("snap2") == before and "n" in c.get_collection("snap2").payload_schema
for bad in (data[:-1], data[: len(data) // 2], data[:500] + bytes([data[500] ^ 1]) + data[501:], b"", b"junk"):
    r = upload(bad)
    assert r.status_code == 400, (r.status_code, r.text)
assert everything("snap2") == before, "a rejected snapshot changed data"
for p in ("..%2f..%2fOWNER", "..%2fsnap%2f" + s.name, "OWNER"):
    assert requests.get(f"{url}/collections/snap/snapshots/{p}").status_code == 404
assert c.delete_snapshot("snap", s.name) and c.list_snapshots("snap") == []
for n in ("snap", "snap2"):
    c.delete_collection(n)
print("snapshots ok")
