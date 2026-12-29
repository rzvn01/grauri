#!/usr/bin/env python3
"""Large collection: loading, accuracy and speed of filtered searches.
usage: million.py <url> <points> <dimensions> load|load-quantized|search
With INDEX_FIRST=1 the payload indexes are created before the points are loaded."""
import os, sys, threading, time
os.environ.setdefault("OPENBLAS_NUM_THREADS", "2")  # the true answers are computed beside the server that is measured
import numpy as np
from qdrant_client import QdrantClient, models as m

url, N, DIM, MODE = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
c = QdrantClient(url=url, grpc_port=int(url.rsplit(":", 1)[1]) + 1, prefer_grpc=True, timeout=300,
                 api_key=os.environ.get("GRAURI_API_KEY"), check_compatibility=False)
NAME, BATCH = "million", 1000
centers = np.random.default_rng(0).normal(size=(2000, DIM)).astype(np.float32)


def part(i, n):
    r = np.random.default_rng(1000 + i)
    v = centers[r.integers(0, 2000, n)] + r.normal(size=(n, DIM)).astype(np.float32)
    return v / np.linalg.norm(v, axis=1, keepdims=True)


def load(k, workers):
    for i in range(k, N // BATCH, workers):
        ids = range(i * BATCH, (i + 1) * BATCH)
        rows = part(i, BATCH).tolist()
        c.upsert(NAME, [m.PointStruct(id=p, vector=v, payload={"user": p % 1000, "group": p % 10, "price": (p * 7919 % 100000) / 100, "name": f"item {p % 5000}"}) for p, v in zip(ids, rows)], wait=True)


def index():
    t = time.time()
    for f, k in (("user", "integer"), ("group", "integer"), ("price", "float")):
        c.create_payload_index(NAME, f, field_schema=k, wait=True)
    print(f"payload indexes built in {time.time() - t:.1f} s", flush=True)


FIRST = os.environ.get("INDEX_FIRST") == "1"
if MODE.startswith("load"):
    c.delete_collection(NAME)
    q = m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8")) if MODE.endswith("quantized") else None
    c.create_collection(NAME, vectors_config=m.VectorParams(size=DIM, distance=m.Distance.COSINE), quantization_config=q)
    if FIRST:
        index()
    t = time.time()
    ts = [threading.Thread(target=load, args=(k, 6)) for k in range(6)]
    [x.start() for x in ts], [x.join() for x in ts]
    print(f"loaded {N} points in {time.time() - t:.0f} s", flush=True)
    while c.get_collection(NAME).indexed_vectors_count < N * 0.99 and time.time() - t < 1500:
        time.sleep(1)
    print(f"index ready after {time.time() - t:.0f} s ({c.get_collection(NAME).indexed_vectors_count})", flush=True)

assert c.count(NAME).count == N
data = np.concatenate([part(i, BATCH) for i in range(N // BATCH)])
ids = np.arange(N)
queries = part(10**6, 100)
F, C, R = m.Filter, m.FieldCondition, m.Range
tests = [("no filter", None, ids >= 0),
         ("1 of 1000", F(must=[C(key="user", match=m.MatchValue(value=77))]), ids % 1000 == 77),
         ("1 of 10", F(must=[C(key="group", match=m.MatchValue(value=3))]), ids % 10 == 3),
         ("range 1 %", F(must=[C(key="price", range=R(gte=500, lt=510))]), (ids * 7919 % 100000 >= 50000) & (ids * 7919 % 100000 < 51000)),
         ("range 50 %", F(must=[C(key="price", range=R(lt=500))]), ids * 7919 % 100000 < 50000),
         ("both", F(must=[C(key="group", match=m.MatchValue(value=3)), C(key="price", range=R(lt=500))]), (ids % 10 == 3) & (ids * 7919 % 100000 < 50000))]


def measure(title):
    print(title, flush=True)
    for name, f, ok in tests:
        hit, times = 0, []
        rows = np.flatnonzero(ok)
        for q in queries:
            s = data[rows] @ q if f else data @ q
            best = set(rows[np.argpartition(-s, 10)[:10]].tolist())
            t = time.perf_counter()
            r = c.query_points(NAME, query=q.tolist(), limit=10, query_filter=f).points
            times.append((time.perf_counter() - t) * 1000)
            hit += len(best & {p.id for p in r})
        times.sort()
        t = time.perf_counter()
        n = c.count(NAME, count_filter=f).count
        count = (time.perf_counter() - t) * 1000
        assert n == len(rows), (n, len(rows))
        print(f"  {name:11s} recall@10 {hit / 1000:.3f}   p50 {times[50]:6.1f} ms   p95 {times[95]:6.1f} ms   count {count:6.0f} ms", flush=True)


if MODE.startswith("load") and not FIRST:
    measure("without payload index")
    index()
measure("with payload index")
