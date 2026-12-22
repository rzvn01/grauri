#!/usr/bin/env python3
"""The stored search graph: fast and accurate after a crash, after many changes, and
harmless when it is damaged. usage: stored.py <grauri binary> [points]"""
import glob, os, signal, subprocess, sys, tempfile, time, warnings
import numpy as np
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")
binary, N, DIM = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 40000, 96
data = tempfile.mkdtemp()
r = np.random.default_rng(3)
centers = r.normal(size=(400, DIM))
make = lambda n: (centers[r.integers(0, 400, n)] + r.normal(size=(n, DIM))).astype(np.float32)
rows, queries, log = make(N), make(100), "/tmp/stored.log"


def start():
    global p, c
    p = subprocess.Popen([binary], env={"GRAURI_DATA": data, "GRAURI_ADDRESS": "127.0.0.1:7840", "GRAURI_GRPC_ADDRESS": "127.0.0.1:7841"}, stdout=open(log, "w"), stderr=subprocess.STDOUT)
    c = QdrantClient(url="http://127.0.0.1:7840", grpc_port=7841, prefer_grpc=True, timeout=120, check_compatibility=False)
    for _ in range(300):
        try:
            c.get_collections()
            return
        except Exception:
            time.sleep(0.1)


def crash():
    p.send_signal(signal.SIGKILL)
    p.wait()


def ready(name, least):
    t = time.time()
    while c.get_collection(name).indexed_vectors_count < least:
        time.sleep(0.05)
        assert time.time() - t < 200, "never indexed"
    return time.time() - t


def recall(name, live):
    ids = np.array(sorted(live))
    a = np.array([live[i] for i in ids], dtype=np.float64)
    a /= np.linalg.norm(a, axis=1, keepdims=True)
    hit = 0
    for q in queries:
        best = set(ids[np.argsort(-(a @ (q / np.linalg.norm(q))))[:10]].tolist())
        found = [x.id for x in c.query_points(name, query=q.tolist(), limit=10).points]
        assert len(found) == len(set(found)) == 10, "a point was found twice"
        assert all(i in live for i in found), "a deleted point was found"
        hit += len(best & set(found))
    return hit / len(queries) / 10


def files(count):
    for _ in range(200):
        f = glob.glob(data + "/index/*.graph")
        if len(f) == count:
            return f
        time.sleep(0.1)
    sys.exit(f"{len(f)} files instead of {count}")


for name, q in (("plain", None), ("bits", m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8")))):
    start()
    c.create_collection(name, vectors_config=m.VectorParams(size=DIM, distance="Cosine"), quantization_config=q, hnsw_config=m.HnswConfigDiff(full_scan_threshold=10))
    t = time.time()
    for i in range(0, N, 2000):
        c.upsert(name, m.Batch(ids=list(range(i, i + 2000)), vectors=rows[i:i + 2000].tolist()), wait=True)
    live = {i: rows[i] for i in range(N)}
    # Also right while the graph is being built.
    while c.get_collection(name).indexed_vectors_count < N:
        assert recall(name, live) > 0.95
    built = time.time() - t
    live = {i: rows[i] for i in range(N)}
    first = recall(name, live)
    time.sleep(2.5)
    [file] = files(1)
    crash()
    start()
    again = ready(name, N)
    assert "search index of" in open(log).read(), "the file was not used"
    second = recall(name, live)
    assert second > first - 0.01, (first, second)
    print(f"stored: {name}: built in {built:.1f} s, read in {again:.1f} s, recall {first:.3f} and {second:.3f}, {os.path.getsize(file) / 1e6:.1f} MB", flush=True)
    # Changes that the file does not know, just before a crash.
    gone = r.choice(N, N // 20, replace=False).tolist()
    c.delete(name, gone, wait=True)
    [live.pop(i) for i in gone]
    moved = r.choice(sorted(live), N // 25, replace=False).tolist() + list(range(N, N + 700))
    new = make(len(moved))
    c.upsert(name, m.Batch(ids=moved, vectors=new.tolist()), wait=True)
    live.update(zip(moved, new))
    crash()
    start()
    early = recall(name, live)
    ready(name, len(live))
    late = recall(name, live)
    assert min(early, late) > first - 0.02, (first, early, late)
    print(f"stored: {name}: after changes recall {early:.3f} at once and {late:.3f} later", flush=True)
    crash()
    raw = bytearray(open(file, "rb").read())
    for what in ("changed", "cut", "empty"):
        bad = bytearray(raw)
        if what == "changed":
            bad[len(bad) // 2] ^= 255
        open(file, "wb").write(bad if what == "changed" else bad[: len(bad) // 2] if what == "cut" else b"")
        start()
        assert recall(name, live) > first - 0.02
        assert "search index of" not in open(log).read(), what + " file was used"
        crash()
    open(file, "wb").write(raw)
    start()
    ready(name, len(live))
    c.update_collection(name, hnsw_config=m.HnswConfigDiff(m=8))
    crash()
    start()
    assert recall(name, live) > first - 0.06
    assert "search index of" not in open(log).read(), "a file of other settings was used"
    print(f"stored: {name}: damaged and outdated files are ignored", flush=True)
    c.delete_collection(name)
    crash()
    start()
    files(0)
    crash()
print("stored ok")
