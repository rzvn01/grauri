#!/usr/bin/env python3
"""Kills the server while clients write through the API, restarts it and checks
every acknowledged change.

usage: crash.py <grauri binary> <directory> <seconds>
       crash.py kube <namespace> <seconds>    deletes the pod grauri-0 instead
                (KUBECTL is the command, GRAURI_API_KEY the key)"""
import atexit, os, random, signal, subprocess, sys, threading, time
from qdrant_client import QdrantClient, models as m

BIN, DIR, SECONDS = sys.argv[1], sys.argv[2], int(sys.argv[3])
PORT, T = 7444, 4
env = dict(os.environ, GRAURI_DATA=DIR, GRAURI_ADDRESS=f"127.0.0.1:{PORT}", GRAURI_GRPC_ADDRESS=f"127.0.0.1:{PORT + 1}")
acked, sent, rounds, end = [0] * T, [0] * T, 0, time.time() + SECONDS
# Deletes that were sent, and those that were also acknowledged.
tried, gone = [set() for _ in range(T)], [set() for _ in range(T)]


def forward():
    """Kubernetes: wait for the pod and open a tunnel to it."""
    k = [os.environ.get("KUBECTL", "kubectl"), "-n", DIR]
    subprocess.run(k + ["wait", "--for=condition=Ready", "pod/grauri-0", "--timeout=120s"], stdout=subprocess.DEVNULL)
    return subprocess.Popen(k + ["port-forward", "pod/grauri-0", f"{PORT}:6333"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def kill(p):
    if BIN == "kube":
        k = [os.environ.get("KUBECTL", "kubectl"), "-n", DIR]
        uid = lambda: subprocess.run(k + ["get", "pod", "grauri-0", "-o", "jsonpath={.metadata.uid}"], capture_output=True, text=True).stdout
        old = uid()
        subprocess.run(k + ["delete", "pod", "grauri-0", "--grace-period=0", "--force"], capture_output=True)
        while uid() in ("", old):
            time.sleep(0.2)
    p.send_signal(signal.SIGKILL)
    p.wait()


def start():
    p = forward() if BIN == "kube" else subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL)
    atexit.register(lambda: p.poll() is None and p.kill())
    c = QdrantClient(url=f"http://127.0.0.1:{PORT}", prefer_grpc=False, timeout=20, check_compatibility=False,
                     api_key=os.environ.get("GRAURI_API_KEY"))
    for _ in range(200):
        try:
            c.get_collections()
            return p, c
        except Exception:
            if p.poll() is not None:
                assert BIN == "kube", "server did not start"
                p = forward()
            time.sleep(0.05 if BIN != "kube" else 0.5)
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
            old = {n - 1, n - 2}
            tried[t] |= old
            c.delete("crash", [10**6 * (t + 1) + i for i in old], wait=True)
            gone[t] |= old
            acked[t] = n
    except Exception:
        pass


p, c = start()
c.delete_collection("crash")
c.create_collection("crash", vectors_config=m.VectorParams(size=4, distance=m.Distance.DOT))
while time.time() < end:
    ts = [threading.Thread(target=write, args=(c, t)) for t in range(T)]
    [t.start() for t in ts]
    time.sleep(random.uniform(0.1, 1.5))
    kill(p)
    [t.join() for t in ts]
    p, c = start()
    for t in range(T):
        rows = c.retrieve("crash", [t * 1000 + i for i in range(20)], with_vectors=True)
        values = {r.payload["n"] for r in rows} or {0}
        assert len(values) == 1, f"batch is not atomic: {values}"
        n = values.pop()
        assert acked[t] <= n <= sent[t], f"acknowledged {acked[t]}, sent {sent[t]}, found {n}"
        assert all(r.vector == [float(n), r.id, 1, 0] for r in rows), "vector and payload differ"
        tail = {r.id - 10**6 * (t + 1) for r in c.scroll("crash", limit=100000, scroll_filter=m.Filter(must=[m.FieldCondition(key="n", range=m.Range(gte=0))]))[0] if r.id // 10**6 == t + 1}
        assert not tail & gone[t], f"deleted points came back: {tail & gone[t]}, last {n}"
        missing = set(range(1, n + 1)) - tried[t] - tail
        assert not missing, f"points disappeared: {missing}, last {n}"
        sent[t] = acked[t] = n
    rounds += 1
# Only acknowledged changes are in gone: a server that refuses every change must not pass.
assert all(gone), f"a thread had no acknowledged change in {rounds} rounds: {[len(g) for g in gone]}"
c.delete_collection("crash")
p.kill()
print(f"api crash: {rounds} rounds, {sum(acked)} acknowledged rounds of changes, 0 lost")
