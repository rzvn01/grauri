#!/usr/bin/env python3
"""Backup and restore. usage: snapshots.py <url>"""
import sys, threading, time, requests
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
gone = lambda: [(x["collection"], x["name"]) for x in requests.get(f"{url}/deleted/snapshots").json()["result"] if x["collection"] == "snap"]
assert gone() == []
c.delete_collection("snap")
assert gone() == [("snap", s.name)]
assert requests.get(f"{url}/collections/snap/snapshots/{s.name}").content == data
r = requests.put(f"{url}/collections/snap/snapshots/recover", json={"location": s.name})
assert r.status_code == 200 and everything("snap") == before and gone() == [], r.text
extra = c.create_snapshot("snap").name
c.delete_collection("snap")
assert requests.delete(f"{url}/collections/snap/snapshots/{extra}").json()["result"] is True and gone() == [("snap", s.name)]
assert requests.put(f"{url}/collections/snap/snapshots/recover", json={"location": s.name}).status_code == 200
assert c.delete_snapshot("snap", s.name) and c.list_snapshots("snap") == []
# All collections in one file, also while data changes.
c.update_collection_aliases([m.CreateAliasOperation(create_alias=m.CreateAlias(collection_name="snap", alias_name="nick"))])
c.create_collection("empty", vectors_config={})
c.create_vector_name("snap2", "later", m.SparseVectorNameConfig(sparse=m.SparseVectorConfig()))
c.delete_vector_name("snap2", "s")
kept = {n: everything(n) for n in ("snap", "snap2", "empty")}
stop, n, broken = threading.Event(), [0], []


def change():
    try:
        while not stop.is_set():
            n[0] += 1
            c.upsert("moving", [m.PointStruct(id=i, vector={}, payload={"v": n[0]}) for i in range(300)], wait=True)
    except Exception as e:
        broken.append(e)


c.create_collection("moving", vectors_config={})
t = threading.Thread(target=change)
t.start()
time.sleep(0.5)
full = c.create_full_snapshot()
stop.set()
t.join()
assert not broken, f"a write failed during the snapshot: {broken}"
assert full.name in [x.name for x in c.list_full_snapshots()] and n[0] > 3
data = requests.get(f"{url}/snapshots/{full.name}").content
assert len(data) == full.size
send = lambda content, how="": requests.post(f"{url}/snapshots/upload{how}", files={"snapshot": ("x", content)})
assert send(data).status_code == 409, "existing collections must be safe"
for x in ("snap", "snap2", "empty", "moving"):
    c.delete_collection(x)
for bad in (data[:-1], data[: len(data) // 2], b""):
    assert send(bad, "?replace=true").status_code == 400
r = send(data, "?replace=true")
assert r.status_code == 200, r.text
assert {x: everything(x) for x in kept} == kept and c.count("nick").count == 1200, "restored storage differs"
assert len({p.payload["v"] for p in everything("moving")}) == 1, "not a single moment"
r = requests.put(f"{url}/snapshots/recover", json={"location": f"file:///data/snapshots/{full.name}", "replace": True})
assert r.status_code == 200 and {x: everything(x) for x in kept} == kept, r.text
assert c.delete_full_snapshot(full.name) and full.name not in [x.name for x in c.list_full_snapshots()]
for x in ("snap", "snap2", "empty", "moving"):
    c.delete_collection(x)
print("snapshots ok")
