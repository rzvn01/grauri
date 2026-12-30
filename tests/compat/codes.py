#!/usr/bin/env python3
"""Accuracy, speed and memory of every compression, on vectors shaped like those of
real models: groups, and a few dimensions that carry most of the length.
usage: codes.py <grauri binary> [points] [dimensions]"""
import os, signal, subprocess, sys, tempfile, time, warnings
import numpy as np
from qdrant_client import QdrantClient, models as m
from ready import ready

warnings.filterwarnings("ignore")
N, DIM = int(sys.argv[2]) if len(sys.argv) > 2 else 40000, int(sys.argv[3]) if len(sys.argv) > 3 else 384
r = np.random.default_rng(1)
weight = 1 / (1 + np.arange(DIM) / 30)
centers = r.normal(size=(300, DIM)) * weight
make = lambda n: (centers[r.integers(0, 300, n)] + 0.8 * r.normal(size=(n, DIM)) * weight).astype(np.float32)
data, queries = make(N), make(60)
Q = m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8"))
binary = lambda e: m.BinaryQuantization(binary=m.BinaryQuantizationConfig(encoding=e))
product = lambda c: m.ProductQuantization(product=m.ProductQuantizationConfig(compression=c))
turbo = lambda b: m.TurboQuantization(turbo=m.TurboQuantQuantizationConfig(bits=b)) if hasattr(m, "TurboQuantQuantizationConfig") else None
kinds = {"none": (None, None, 0.97), "int8": (Q, None, 0.97), "product x8": (product("x8"), None, 0.97), "two bits": (binary("two_bits"), None, 0.95), "one bit": (binary("one_bit"), None, 0.9),
         "product x32": (product("x32"), None, 0.9), "float16": (None, "float16", 0.97), "uint8": (None, "uint8", 0.97), "uint8 int8": (Q, "uint8", 0.97), "uint8 x8": (product("x8"), "uint8", 0.97), "uint8 1 bit": (binary("one_bit"), "uint8", 0.9),
         "on disk": ("disk", None, 0.98), "uint8 on disk": ("disk", "uint8", 0.98)}
bad = 0
for metric in os.environ.get("METRICS", "Cosine Euclid Dot").split():
    for name, (q, kind, least) in kinds.items():
        if metric != "Cosine" and name in ("product x32", "uint8 int8", "product x8", "uint8 x8"):
            continue
        rows, qs = data, queries
        if kind == "uint8":
            rows, qs = (np.clip((x / 6 + 0.5) * 255, 0, 255).astype(np.uint8).astype(np.float32) for x in (data, queries))
        directory = tempfile.mkdtemp()
        p = subprocess.Popen([sys.argv[1]], env={**os.environ, "GRAURI_DATA": directory, "GRAURI_ADDRESS": "127.0.0.1:7810", "GRAURI_GRPC_ADDRESS": "127.0.0.1:7811", "MIMALLOC_PURGE_DELAY": "0"}, stdout=subprocess.DEVNULL)
        c = QdrantClient(url="http://127.0.0.1:7810", grpc_port=7811, prefer_grpc=True, timeout=120, check_compatibility=False)
        ready(7810, p)
        rss = lambda: int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 / 1e6
        before = rss()
        disk, q = q == "disk", None if q == "disk" else q
        c.create_collection("c", vectors_config=m.VectorParams(size=DIM, distance=metric, datatype=kind, on_disk=disk or None), quantization_config=q, hnsw_config=m.HnswConfigDiff(full_scan_threshold=10))
        t = time.time()
        for i in range(0, N, 2000):
            c.upsert("c", m.Batch(ids=list(range(i, min(N, i + 2000))), vectors=rows[i:i + 2000].tolist()), wait=True)
        while c.get_collection("c").indexed_vectors_count < N * 0.98:
            time.sleep(0.2)
        built = time.time() - t
        a, b = (x / np.linalg.norm(x, axis=1, keepdims=True) if metric == "Cosine" else x for x in (rows.astype(np.float64), qs.astype(np.float64)))
        s = b @ a.T if metric != "Euclid" else -((b ** 2).sum(1)[:, None] + (a ** 2).sum(1)[None] - 2 * b @ a.T)
        best = np.argsort(-s, axis=1)[:, :10]
        out = []
        for raw in (False, True):
            hits, times = 0, []
            for i, v in enumerate(qs):
                params = m.SearchParams(quantization=m.QuantizationSearchParams(rescore=False, oversampling=1.0)) if raw else None
                t = time.perf_counter()
                found = c.query_points("c", query=v.tolist(), limit=10, search_params=params).points
                times.append(time.perf_counter() - t)
                floor = s[i][best[i][-1]] - 1e-6 * abs(s[i][best[i][-1]])
                hits += sum(s[i][x.id] >= floor for x in found)
                if not raw:
                    real = s[i][found[0].id] if metric != "Euclid" else (-s[i][found[0].id]) ** 0.5
                    assert abs(found[0].score - real) < 2e-3 * max(1, abs(real)), (name, metric, found[0].score, real)
            out += [hits / len(qs) / 10, sorted(times)[len(times) // 2] * 1000]
        ok = out[0] >= least
        bad += not ok
        print(f"{metric:7s} {name:12s} recall@10 {out[0]:.3f} in {out[1]:4.1f} ms, codes alone {out[2]:.3f} in {out[3]:4.1f} ms, built in {built:4.1f} s, memory +{rss() - before:4.0f} MB{'' if ok else '   TOO LOW'}", flush=True)
        p.send_signal(signal.SIGKILL)
        p.wait()
        subprocess.run(["rm", "-rf", directory])
print("codes ok" if not bad else f"{bad} too low")
sys.exit(bool(bad))
