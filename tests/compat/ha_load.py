#!/usr/bin/env python3
"""Writes and searches while somebody else stops or kills pods. Only the standard library.

usage: ha_load.py <seconds> <url of the service> <url of pod 1> <url of pod 2> ...
GRAURI_API_KEY is the key. Every acknowledged write must be on every pod afterwards, and a
write must be visible on the pod that acknowledged it."""
import http.client, json, os, random, sys, threading, time
from urllib.parse import urlparse

SECONDS, SERVICE, PODS = float(sys.argv[1]), sys.argv[2], sys.argv[3:]
HEAD = {"content-type": "application/json", "api-key": os.environ.get("GRAURI_API_KEY", "")}
WRITERS, C, kept = 4, "/collections/ha", threading.local()
acked, wrong, pauses = [0] * WRITERS, [], []
stats = {"writes": 0, "retries": 0, "searches": 0, "failed searches": 0}
finished = threading.Event()


def call(url, method, path, body=None, timeout=30):
    kept.all = getattr(kept, "all", {})
    c = kept.all.pop(url, None) or http.client.HTTPConnection(urlparse(url).netloc, timeout=timeout)
    if c.sock:
        c.sock.settimeout(timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), HEAD)
        r = c.getresponse()
        raw = r.read()
    except (OSError, http.client.HTTPException) as e:
        c.close()
        raise OSError(repr(e))
    kept.all[url] = c
    if r.status != 200:
        raise OSError(f"{r.status} {raw[:200]}")
    return json.loads(raw)["result"]


def write(t):
    n = 0
    while not finished.is_set():
        n, begin = n + 1, time.time()
        while True:
            # Names of restarted pods can be outdated for 30 s; the service is what clients use.
            on = SERVICE if t < WRITERS // 2 else random.choice(PODS)
            try:
                call(on, "PUT", C + "/points?wait=true", {"points": [{"id": t * 100 + i, "vector": [n, i], "payload": {"n": n}} for i in range(10)]}, 8)
                break
            except OSError:
                stats["retries"] += 1
                time.sleep(0.05)
        acked[t] = n
        stats["writes"] += 1
        if time.time() - begin > 1 and on == SERVICE:
            pauses.append(time.time() - begin)
        if on != SERVICE:
            try:
                got = call(on, "GET", f"{C}/points/{t * 100}", timeout=3)["payload"]["n"]
                if got < n:
                    wrong.append(f"{on} acknowledged {n} and then showed {got}")
            except OSError:
                pass
        time.sleep(0.01)


def search():
    while not finished.is_set():
        try:
            rows = call(SERVICE, "POST", C + "/points/query", {"query": [1, 0], "limit": 10, "with_payload": True}, 3)["points"]
            stats["searches"] += 1
            if len(rows) != 10:
                wrong.append(f"a search found {len(rows)} points")
        except OSError:
            stats["failed searches"] += 1
        time.sleep(0.02)


call(SERVICE, "DELETE", C)
call(SERVICE, "PUT", C, {"vectors": {"size": 2, "distance": "Dot"}})
call(SERVICE, "PUT", C + "/points?wait=true", {"points": [{"id": 9000 + i, "vector": [0, i]} for i in range(10)]})
time.sleep(1)
threads = [threading.Thread(target=write, args=(t,)) for t in range(WRITERS)] + [threading.Thread(target=search) for _ in range(2)]
[t.start() for t in threads]
time.sleep(SECONDS)
finished.set()
[t.join() for t in threads]
end = time.time() + 120
for pod in PODS:
    while True:
        try:
            have = {p["id"]: p["payload"]["n"] for p in call(pod, "POST", C + "/points", {"ids": [t * 100 + i for t in range(WRITERS) for i in range(10)]})}
            behind = [(t, acked[t], have.get(t * 100 + i)) for t in range(WRITERS) for i in range(10) if have.get(t * 100 + i, 0) < acked[t]]
            if not behind:
                break
            problem = f"{pod} lacks acknowledged writes: {behind[:3]}"
        except OSError as e:
            problem = f"{pod}: {e}"
        if time.time() > end:
            wrong.append(problem)
            break
        time.sleep(0.5)
print(json.dumps(stats))
print(f"through the service: {len(pauses)} pauses over 1 s, typical {sorted(pauses)[len(pauses) // 2] if pauses else 0:.1f} s, longest {max(pauses, default=0):.1f} s")
print("ha ok" if not wrong else f"WRONG ({len(wrong)}): " + "; ".join(wrong[:5]))
sys.exit(bool(wrong))
