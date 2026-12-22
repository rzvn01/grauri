#!/usr/bin/env python3
"""Kills the server while clients write through the API, restarts it and checks
every acknowledged change. usage: crash.py <vecstore binary> <directory> <seconds>"""
import os, random, signal, subprocess, sys, threading, time
from qdrant_client import QdrantClient, models as m

BIN, DIR, SECONDS = sys.argv[1], sys.argv[2], int(sys.argv[3])
PORT, T = 7444, 4
env = dict(os.environ, VECSTORE_DATA=DIR, VECSTORE_ADDRESS=f"127.0.0.1:{PORT}")
acked, sent, rounds, end = [0] * T, [0] * T, 0, time.time() + SECONDS


def start():
    p = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL)
    c = QdrantClient(url=f"http://127.0.0.1:{PORT}", prefer_grpc=False, timeout=20, check_compatibility=False)
    for _ in range(200):
        try:
            c.get_collections()
            return p, c
        except Exception:
            assert p.poll() is None, "server did not start"
            time.sleep(0.05)
    raise SystemExit("server not ready")


def write(c, t):
    """Round n of thread t: 20 points get value n, and one more is deleted."""
    n = sent[t]
    try:
        while True:
            n += 1
            sent[t] = n
            ids = [t * 1000 + i for i in range(20)]
            pts = [m.PointStruct(id=i, vector=[float(n), i, 1, 0], payload={"n": n}) for i in ids]
            pts.append(m.PointStruct(id=10**6 * (t + 1) + n, vector=[1, 1, 1, 1], payload={"n": n}))
            c.upsert("crash", pts, wait=True)
            # Two, because a crash may have come between the last write and its delete.
            c.delete("crash", [10**6 * (t + 1) + n - 1, 10**6 * (t + 1) + max(n - 2, 0)], wait=True)
            acked[t] = n
    except Exception:
        pass


p, c = start()
c.create_collection("crash", vectors_config=m.VectorParams(size=4, distance=m.Distance.DOT))
while time.time() < end:
    ts = [threading.Thread(target=write, args=(c, t)) for t in range(T)]
    [t.start() for t in ts]
    time.sleep(random.uniform(0.1, 1.5))
    p.send_signal(signal.SIGKILL)
    p.wait()
    [t.join() for t in ts]
    p, c = start()
    for t in range(T):
        rows = c.retrieve("crash", [t * 1000 + i for i in range(20)], with_vectors=True)
        values = {r.payload["n"] for r in rows} or {0}
        assert len(values) == 1, f"batch is not atomic: {values}"
        n = values.pop()
        assert acked[t] <= n <= sent[t], f"acknowledged {acked[t]}, sent {sent[t]}, found {n}"
        assert all(r.vector == [float(n), r.id, 1, 0] for r in rows), "vector and payload differ"
        tail = {r.id - 10**6 * (t + 1) for r in c.scroll("crash", limit=100, scroll_filter=m.Filter(must=[m.FieldCondition(key="n", range=m.Range(gte=0))]))[0] if r.id // 10**6 == t + 1}
        assert tail <= {n - 1, n}, f"deleted points came back: {tail}, last {n}"
        sent[t] = acked[t] = n
    rounds += 1
p.kill()
print(f"api crash: {rounds} rounds, {sum(acked)} acknowledged rounds of changes, 0 lost")
