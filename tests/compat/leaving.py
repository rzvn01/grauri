#!/usr/bin/env python3
"""Deletes most points of a large collection while others search it and write to it.
usage: leaving.py <grauri binary> [points]      default: 200000

When the room of deleted points is given back, no search may stand still for long, and the search
index must stay: it must not begin again, and searches must find as much as before. Needs numpy."""
import http.client, json, os, subprocess, sys, tempfile, threading, time
import numpy as np

BIN, N, SIZE = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 200_000, 128
PORT = int(os.environ.get("PORT", 7411))
# Longest answer to a search that is allowed. Without other work, one takes about a millisecond.
WATCH = 40
MOST = float(os.environ.get("MOST", 0.25))
R = np.random.default_rng(7)
centres = R.normal(size=(200, SIZE))
rows = (centres[R.integers(0, 200, N)] + 0.7 * R.normal(size=(N, SIZE))).astype("float32")
rows /= np.linalg.norm(rows, axis=1, keepdims=True)
asks = rows[R.integers(0, N, 200)] + 0.05 * R.normal(size=(200, SIZE)).astype("float32")
kept = threading.local()


def call(method, path, body=None):
    if not hasattr(kept, "c"):
        kept.c = http.client.HTTPConnection("127.0.0.1", PORT, timeout=300)
    kept.c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
    r = kept.c.getresponse()
    raw = r.read()
    assert r.status == 200, (path, r.status, raw[:300])
    return raw.decode() if path == "/metrics" else json.loads(raw)["result"]


def indexed():
    return call("GET", "/collections/c")["indexed_vectors_count"]


def memory():
    line = next(l for l in call("GET", "/metrics").splitlines() if l.startswith("process_resident_memory_bytes"))
    return int(line.split()[-1])


def search(q):
    return [p["id"] for p in call("POST", "/collections/c/points/query", {"query": q.tolist(), "limit": 10})["points"]]


def recall(ids):
    right = ids[np.argsort(-(asks @ rows[ids].T), axis=1)[:, :10]]
    return sum(len(set(search(q)) & set(map(int, w))) for q, w in zip(asks, right)) / (10 * len(asks))


with tempfile.TemporaryDirectory(dir=os.environ.get("DATA")) as data:
    env = {**os.environ, "GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{PORT}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{PORT + 1}", "GRAURI_RECALL_SECONDS": "0"}
    server = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try:
                call("GET", "/collections")
                break
            except OSError:
                kept.__dict__.clear()
                time.sleep(0.1)
        call("PUT", "/collections/c", {"vectors": {"size": SIZE, "distance": "Cosine"}})
        for at in range(0, N, 1000):
            call("PUT", "/collections/c/points?wait=true", {"points": [{"id": i, "vector": rows[i].round(5).tolist(), "payload": {"n": i}} for i in range(at, min(at + 1000, N))]})
        end = time.time() + 600
        while indexed() < N:
            assert time.time() < end, "the index is not built"
            time.sleep(0.2)
        # Six of ten points go, those that stay are spread over all places.
        stays = R.random(N) > 0.6
        left, gone = np.flatnonzero(stays), np.flatnonzero(~stays)
        before = recall(np.arange(N))
        stop, times, writes, low = threading.Event(), [], [], [N]

        def searches(seed):
            own = np.random.default_rng(seed)
            while not stop.is_set():
                t = time.perf_counter()
                search(asks[own.integers(len(asks))])
                times.append(time.perf_counter() - t)

        def changes():
            i = N
            while not stop.is_set():
                t = time.perf_counter()
                call("PUT", "/collections/c/points?wait=true", {"points": [{"id": N + i % 50, "vector": [0.0] * (SIZE - 1) + [1.0], "payload": {"n": i}}]})
                writes.append(time.perf_counter() - t)
                i += 1
                time.sleep(0.02)

        threads = [threading.Thread(target=searches, args=(s,)) for s in range(3)] + [threading.Thread(target=changes)]
        [t.start() for t in threads]
        time.sleep(3)
        full = memory()
        calm = sorted(times)[int(len(times) * 0.99)]
        times.clear(), writes.clear()
        begun = time.time()
        for at in range(0, len(gone), 5000):
            call("POST", "/collections/c/points/delete?wait=true", {"points": gone[at : at + 5000].tolist()})
        deleted = time.time() - begun
        # The room is given back in this time, and the index must be whole all along.
        until = time.time() + WATCH
        while time.time() < until and low[0] >= len(left):
            low[0] = min(low[0], indexed())
            time.sleep(0.05)
        freed = full - memory()
        built = time.time()
        while indexed() < len(left):
            assert time.time() < built + 600, "the index is not complete again"
            time.sleep(0.2)
        built = time.time() - built
        stop.set()
        [t.join() for t in threads]
        after = recall(left)
    finally:
        server.terminate()
        code = server.wait(60)
print(f"{N} points, {len(gone)} deleted in {deleted:.1f} s: searches 99 % within {calm * 1000:.1f} ms before, longest {max(times) * 1000:.0f} ms while the points left, "
      f"longest write {max(writes) * 1000:.0f} ms, fewest indexed {low[0]} of {len(left)}, complete again after {built:.1f} s, recall {before:.3f} before and {after:.3f} after", flush=True)
print(f"memory given back: {freed >> 20} MB")
bad = [w for ok, w in ((freed > len(gone) * SIZE * 2, "the room was not given back, so this shows nothing"), (max(times) < MOST, "a search stood still"), (low[0] >= len(left), "the index began again"), (after > before - 0.02, "searches find less"), (code == 0, f"the server ended with {code}")) if not ok]
print("leaving: " + ("ok" if not bad else "FAILED: " + ", ".join(bad)))
sys.exit(bool(bad))
