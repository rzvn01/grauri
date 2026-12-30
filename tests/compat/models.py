#!/usr/bin/env python3
"""Vectors computed in the server, compared with the official library.
usage: models.py <grauri binary> <directory of models> <model name> <reference.json>
The reference is a list of {"text", "vector"}, computed with transformers, without
normalising."""
import json, os, subprocess, sys, tempfile, time, warnings
import numpy as np
from qdrant_client import QdrantClient, models as m
from ready import ready

warnings.filterwarnings("ignore")
binary, directory, name, reference = sys.argv[1:5]
reference = json.load(open(reference))
SIZE = len(reference[0]["vector"])
data = tempfile.mkdtemp()
p = subprocess.Popen([binary], env={**os.environ, "GRAURI_DATA": data, "GRAURI_MODELS": directory, "GRAURI_ADDRESS": "127.0.0.1:7820", "GRAURI_GRPC_ADDRESS": "127.0.0.1:7821"}, stdout=open("/tmp/models.log", "w"))
doc = lambda t, n=name: m.Document(text=t, model=n)


def refused(f):
    try:
        f()
    except Exception as e:
        return getattr(e, "status_code", None) or e.code().name
    return "allowed"


try:
    ready(7820, p)
    for grpc in (False, True):
        c = QdrantClient(url="http://127.0.0.1:7820", grpc_port=7821, prefer_grpc=grpc, timeout=120, check_compatibility=False, cloud_inference=True)
        c.delete_collection("t")
        c.create_collection("t", vectors_config={"v": m.VectorParams(size=SIZE, distance=m.Distance.DOT), "n": m.VectorParams(size=SIZE, distance=m.Distance.COSINE)}, sparse_vectors_config={"s": m.SparseVectorParams()})
        t = time.time()
        c.upsert("t", [m.PointStruct(id=i, vector={"v": doc(r["text"]), "n": doc(r["text"]), "s": m.Document(text=r["text"], model="qdrant/bm25")}, payload={"inner": {"text": "stays", "model": name}}) for i, r in enumerate(reference)], wait=True)
        first = time.time() - t
        worst = 0
        for i, r in enumerate(reference):
            got = c.retrieve("t", [i], with_vectors=True)[0]
            a, b = np.array(got.vector["v"]), np.array(r["vector"])
            worst = max(worst, float(np.linalg.norm(a - b) / np.linalg.norm(b)))
            assert got.payload == {"inner": {"text": "stays", "model": name}}, "the payload was changed"
        assert worst < 1e-4, f"difference of {worst}"
        found = c.query_points("t", query=doc(reference[0]["text"]), using="n", limit=3).points
        assert found[0].id == 0 and abs(found[0].score - 1) < 1e-4, found
        found = c.query_points("t", prefetch=[m.Prefetch(query=doc(reference[1]["text"]), using="n", limit=5), m.Prefetch(query=m.Document(text=reference[1]["text"], model="qdrant/bm25"), using="s", limit=5)], query=m.FusionQuery(fusion=m.Fusion.RRF), limit=3).points
        assert found[0].id == 1
        for bad in ("nope", "../models/" + name, "..", "a/b/c", ""):
            assert refused(lambda: c.query_points("t", query=doc("x", bad), using="n")) in (400, "INVALID_ARGUMENT"), bad
        print(f"models: {'gRPC' if grpc else 'REST'}, largest difference {worst:.1e}, first request {first:.1f} s", flush=True)
    many = [f"{r['text'][:300]} {i}" for i in range(64) for r in reference[:4]]
    t = time.time()
    c.upsert("t", [m.PointStruct(id=100 + i, vector={"n": doc(x)}) for i, x in enumerate(many)], wait=True)
    each = (time.time() - t) / len(many) * 1000
    times = []
    for i in range(20):
        t = time.time()
        c.query_points("t", query=doc(many[i]), using="n", limit=5)
        times.append((time.time() - t) * 1000)
    rss = int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 / 1e6
    print(f"models: {each:.0f} ms per short text in a batch, {sorted(times)[10]:.0f} ms per search, memory {rss:.0f} MB")
    print("models ok")
finally:
    p.kill()
