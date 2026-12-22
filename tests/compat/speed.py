#!/usr/bin/env python3
"""Speed, accuracy and memory of one server, for comparisons on the same machine.
usage: speed.py qdrant|pgvector <address> <points> <dimensions> load|search

`qdrant` also is grauri. The answers are checked against a complete comparison."""
import json, os, sys, threading, time
import numpy as np

kind, address, N, DIM, mode = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
centers = np.random.default_rng(0).normal(size=(2000, DIM)).astype(np.float32)


def part(i, n):
    r = np.random.default_rng(1000 + i)
    v = centers[r.integers(0, 2000, n)] + r.normal(size=(n, DIM)).astype(np.float32)
    return v / np.linalg.norm(v, axis=1, keepdims=True)


class Qdrant:
    def __init__(self):
        from qdrant_client import QdrantClient, models
        self.m, port = models, int(address.rsplit(":", 1)[1])
        self.c = QdrantClient(url=address, grpc_port=port + 1, prefer_grpc=True, timeout=600, api_key=os.environ.get("GRAURI_API_KEY"), check_compatibility=False)

    def create(self):
        m = self.m
        self.c.delete_collection("speed")
        self.c.create_collection("speed", vectors_config=m.VectorParams(size=DIM, distance="Cosine"))
        for f, k in (("user", "integer"), ("tenth", "integer"), ("price", "float")):
            self.c.create_payload_index("speed", f, field_schema=k, wait=True)

    def insert(self, ids, rows):
        m = self.m
        self.c.upsert("speed", [m.PointStruct(id=i, vector=v, payload={"user": i % 1000, "tenth": i * 7919 % 10, "price": (i * 7919 % 100000) / 1000}) for i, v in zip(ids, rows.tolist())], wait=True)

    def finish(self):
        def done():
            i = self.c.get_collection("speed")
            return i.status == "green" and (i.indexed_vectors_count or 0) >= N * 0.98
        calm = 0
        while calm < 3:
            calm = calm + 1 if done() else 0
            time.sleep(1)

    def search(self, q, f):
        m = self.m
        cond = {"user": lambda: m.FieldCondition(key="user", match=m.MatchValue(value=77)), "tenth": lambda: m.FieldCondition(key="tenth", match=m.MatchValue(value=3)),
                "price": lambda: m.FieldCondition(key="price", range=m.Range(gte=50, lt=51)), "half": lambda: m.FieldCondition(key="price", range=m.Range(lt=50))}
        return [p.id for p in self.c.query_points("speed", query=q, limit=10, query_filter=m.Filter(must=[cond[f]()]) if f else None, with_payload=False).points]


class Postgres:
    def __init__(self):
        import psycopg
        self.c = psycopg.connect(address, autocommit=True)

    def create(self):
        for s in ("create extension if not exists vector", "drop table if exists speed", f"create table speed (id int primary key, usr int, tenth int, price real, v vector({DIM}))"):
            self.c.execute(s)

    def insert(self, ids, rows):
        with self.c.cursor().copy("copy speed from stdin") as copy:
            for i, v in zip(ids, rows.tolist()):
                copy.write_row((i, i % 1000, i * 7919 % 10, (i * 7919 % 100000) / 1000, "[" + ",".join(map(repr, v)) + "]"))

    def finish(self):
        for s in ("set maintenance_work_mem = '4GB'", "set max_parallel_maintenance_workers = 3", "create index on speed using hnsw (v vector_cosine_ops) with (m = 16, ef_construction = 100)",
                  "create index on speed (usr)", "create index on speed (tenth)", "create index on speed (price)", "analyze speed"):
            self.c.execute(s)

    def search(self, q, f):
        if not getattr(self, "ready", False):
            self.c.execute("set hnsw.ef_search = 200")
            self.c.execute("set hnsw.iterative_scan = relaxed_order")
            self.ready = True
        where = {None: "", "user": "where usr = 77", "tenth": "where tenth = 3", "price": "where price >= 50 and price < 51", "half": "where price < 50"}[f]
        return [r[0] for r in self.c.execute(f"select id from speed {where} order by v <=> %s::vector limit 10", ("[" + ",".join(map(repr, q)) + "]",))]


make = Qdrant if kind == "qdrant" else Postgres
out = {}
if mode == "load":
    s = make()
    s.create()
    t = time.time()
    B = 1000

    def load(k):
        mine = make()
        for i in range(k, N // B, 4):
            mine.insert(range(i * B, (i + 1) * B), part(i, B))

    ts = [threading.Thread(target=load, args=(k,)) for k in range(4)]
    [x.start() for x in ts], [x.join() for x in ts]
    out["loaded in s"] = round(time.time() - t)
    s.finish()
    out["indexed after s"] = round(time.time() - t)
    print(json.dumps(out), flush=True)
data = np.concatenate([part(i, 1000) for i in range(N // 1000)])
ids = np.arange(N)
price = (ids * 7919 % 100000) / 1000
masks = {None: ids >= 0, "half": price < 50, "tenth": ids * 7919 % 10 == 3, "price": (price >= 50) & (price < 51), "user": ids % 1000 == 77}
names = {None: "no filter", "half": "half", "tenth": "1 of 10", "price": "1 of 100", "user": "1 of 1000"}
queries = part(10**6, 100)
s = make()
for q in queries[:30]:
    s.search(q.tolist(), None)
print(f"{'':10s} recall   p50 ms   p95 ms   searches/s with 8 clients", flush=True)
for f, ok in masks.items():
    rows = np.flatnonzero(ok)
    hit, times = 0, []
    for q in queries:
        sims = data[rows] @ q
        best = set(rows[np.argpartition(-sims, 10)[:10]].tolist())
        q = q.tolist()
        t = time.perf_counter()
        found = s.search(q, f)
        times.append((time.perf_counter() - t) * 1000)
        hit += len(best & set(found))
    times.sort()
    end, counts = time.time() + 6, [0] * 8

    def hammer(k):
        mine, r = make(), queries.tolist()
        while time.time() < end:
            mine.search(r[(counts[k] * 8 + k) % 100], f)
            counts[k] += 1

    ts = [threading.Thread(target=hammer, args=(k,)) for k in range(8)]
    [x.start() for x in ts], [x.join() for x in ts]
    print(f"{names[f]:10s} {hit / 1000:.3f} {times[50]:8.1f} {times[95]:8.1f} {sum(counts) / 6:8.0f}", flush=True)
