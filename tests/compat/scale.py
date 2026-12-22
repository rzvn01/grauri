#!/usr/bin/env python3
"""Speed and accuracy on clustered random data.
usage: scale.py <url> <points> <dimensions> [spread]

A larger spread blurs the clusters and makes the search harder.
With GRAPH=1 the reference is forced to answer from one HNSW graph."""
import os, sys, time, threading
import numpy as np
from qdrant_client import QdrantClient, models as m

url, N, DIM = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
c = QdrantClient(url=url, prefer_grpc=False, timeout=120)
spread = float(sys.argv[4]) if len(sys.argv) > 4 else 0.7
rng = np.random.default_rng(1)
centers = rng.normal(size=(200, DIM))
data = (centers[rng.integers(0, 200, N)] + rng.normal(size=(N, DIM)) * spread).astype(np.float32)
queries = (centers[rng.integers(0, 200, 200)] + rng.normal(size=(200, DIM)) * spread).astype(np.float32)
c.delete_collection("scale")
c.create_collection("scale", vectors_config=m.VectorParams(size=DIM, distance=m.Distance.COSINE),
                    **({"hnsw_config": m.HnswConfigDiff(full_scan_threshold=10), "optimizers_config": m.OptimizersConfigDiff(indexing_threshold=1000, default_segment_number=1, max_segment_size=10**7)}
                       if os.environ.get("GRAPH") else {"optimizers_config": m.OptimizersConfigDiff(indexing_threshold=1000)}))
t = time.time()
parts = [range(i, min(i + 500, N)) for i in range(0, N, 500)]


def load(k):
    for p in parts[k::4]:
        c.upsert("scale", m.Batch(ids=list(p), vectors=data[p.start:p.stop].tolist(), payloads=[{"g": i % 100} for i in p]), wait=True)


ts = [threading.Thread(target=load, args=(k,)) for k in range(4)]
[x.start() for x in ts], [x.join() for x in ts]
loaded = time.time() - t
while (c.get_collection("scale").indexed_vectors_count or 0) < N * 0.95 and time.time() - t < 150:
    time.sleep(0.5)
print(f"loaded in {loaded:.1f} s, indexed after {time.time() - t:.1f} s ({c.get_collection('scale').indexed_vectors_count})")
if os.environ.get("GRAPH"):
    time.sleep(3)
    while c.get_collection("scale").status != "green":
        time.sleep(0.5)
    print("segments", c.get_collection("scale").segments_count)
norm = data / np.linalg.norm(data, axis=1, keepdims=True)
every, third = np.ones(N, bool), np.arange(N) % 100 < 30
tests = [("all", None, every, None), ("30 %", m.Filter(must=[m.FieldCondition(key="g", range=m.Range(lt=30))]), third, None),
         ("1 %", m.Filter(must=[m.FieldCondition(key="g", match=m.MatchValue(value=7))]), np.arange(N) % 100 == 7, None)]
if os.environ.get("GRAPH"):
    tests = [(f"ef {e}", None, every, e) for e in (50, 100, 200, 400)]
for name, f, ok, ef in tests:
    hit, times = 0, []
    for q in queries:
        s = norm @ q
        s[~ok] = -np.inf
        best = set(np.argpartition(-s, 10)[:10].tolist())
        a = time.perf_counter()
        r = c.query_points("scale", query=q.tolist(), limit=10, query_filter=f, search_params=m.SearchParams(hnsw_ef=ef)).points
        times.append((time.perf_counter() - a) * 1000)
        hit += len(best & {p.id for p in r})
    times.sort()
    print(f"  {name:6s} recall@10 {hit / 2000:.3f}   p50 {times[100]:.1f} ms   p99 {times[197]:.1f} ms")
c.delete_collection("scale")
