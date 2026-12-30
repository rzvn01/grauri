#!/usr/bin/env python3
"""Writes and searches while somebody else stops or kills pods. Only the standard library.

usage: ha_load.py <seconds> <url of the service> <url of pod 1> <url of pod 2> ...
GRAURI_API_KEY is the key. Every acknowledged write must be on every pod afterwards, and a
write must be visible on the pod that acknowledged it. Every request of the writers also brings a
point with an id that is never used again: such a point must be on every pod at the end once its
request was acknowledged, and on none once its deleting was acknowledged.

SEED is the seed of the choices, but the course of a run also depends on the time. SABOTAGE=lose
deletes one acknowledged point behind the back of the writers in the middle of the run, which must
end with a failure that names the point."""
import http.client, json, os, random, sys, threading, time
from urllib.parse import urlparse

SECONDS, SERVICE, PODS = float(sys.argv[1]), sys.argv[2], sys.argv[3:]
HEAD = {"content-type": "application/json", "api-key": os.environ.get("GRAURI_API_KEY", "")}
SEED = int(os.environ.get("SEED", time.time_ns()))
WRITERS, C, kept, R = 4, "/collections/ha", threading.local(), random.Random(SEED)
acked, wrong, pauses = [0] * WRITERS, [], []
# Points with an id of their own: those of acknowledged requests that nobody asked to delete, and
# those whose deleting was acknowledged. A request without an answer leaves its point in neither.
there, gone, FIRST = set(), set(), 10**6
# With this header, a standby that is behind what was written through it refuses a request. Without
# it, the leader would answer in its place.
OWN = {"x-grauri-forwarded": "1"}
stats = {"writes": 0, "deletes": 0, "retries": 0, "searches": 0, "failed searches": 0}
finished = threading.Event()


def call(url, method, path, body=None, timeout=30, **head):
    kept.all = getattr(kept, "all", {})
    c = kept.all.pop(url, None) or http.client.HTTPConnection(urlparse(url).netloc, timeout=timeout)
    if c.sock:
        c.sock.settimeout(timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {**HEAD, **head})
        r = c.getresponse()
        raw = r.read()
    except (OSError, http.client.HTTPException) as e:
        c.close()
        raise OSError(repr(e))
    kept.all[url] = c
    if r.status != 200:
        raise OSError(f"{r.status} {raw[:200]}")
    return json.loads(raw)["result"]


def write(t, seed):
    """Ten points get a new value again and again. Every request also brings a point of its own,
    and every eighth of those is deleted later."""
    r, n, k, short = random.Random(seed), 0, 0, []
    while not finished.is_set():
        n, begin = n + 1, time.time()
        while True:
            # Names of restarted pods can be outdated for 30 s; the service is what clients use.
            on, k = SERVICE if t < WRITERS // 2 else r.choice(PODS), k + 1
            new = FIRST * (t + 1) + k
            try:
                call(on, "PUT", C + "/points?wait=true", {"points": [{"id": t * 100 + i, "vector": [n, i], "payload": {"n": n}} for i in range(10)] + [{"id": new, "vector": [n, 0], "payload": {"n": n}}]}, 8)
                break
            except OSError:
                stats["retries"] += 1
                time.sleep(0.05)
        acked[t] = n
        there.add(new)
        if k % 8 == 0:
            short.append(new)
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
        if short and r.random() < 0.1:
            # From now on nobody may count on it, and after the answer it must be gone.
            old = short.pop(r.randrange(len(short)))
            there.discard(old)
            while True:
                try:
                    call(SERVICE if t < WRITERS // 2 else r.choice(PODS), "POST", C + "/points/delete?wait=true", {"points": [old]}, 8)
                    break
                except OSError:
                    stats["retries"] += 1
                    time.sleep(0.05)
            gone.add(old)
            stats["deletes"] += 1
        time.sleep(0.01)


def lose():
    """Deletes an acknowledged point that no writer will ask for: they delete only every eighth."""
    lost, end = R.choice(sorted(i for i in set(there) if i % 8)), time.time() + 60
    while True:
        try:
            call(SERVICE, "POST", C + "/points/delete?wait=true", {"points": [lost]})
            break
        except OSError:
            if time.time() > end:
                raise
            time.sleep(0.1)
    print(f"sabotage: point {lost} was acknowledged and is now deleted behind the back of the writers", flush=True)


def scroll(url):
    """The ids of all points that a pod has itself, page by page."""
    found, at = set(), None
    while True:
        page = call(url, "POST", C + "/points/scroll", {"limit": 20000, "offset": at, "with_payload": False}, **OWN)
        found, at = found | {p["id"] for p in page["points"]}, page["next_page_offset"]
        if at is None:
            return found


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
# They do not keep the program alive if it fails here.
threads = [threading.Thread(target=write, args=(t, R.random()), daemon=True) for t in range(WRITERS)] + [threading.Thread(target=search, daemon=True) for _ in range(2)]
[t.start() for t in threads]
time.sleep(SECONDS / 2)
if os.environ.get("SABOTAGE") == "lose":
    lose()
time.sleep(SECONDS / 2)
finished.set()
[t.join() for t in threads]
end = time.time() + 120
for pod in PODS:
    while True:
        try:
            have = {p["id"]: p["payload"]["n"] for p in call(pod, "POST", C + "/points", {"ids": [t * 100 + i for t in range(WRITERS) for i in range(10)]}, **OWN)}
            behind, ids = [(t, acked[t], have.get(t * 100 + i)) for t in range(WRITERS) for i in range(10) if have.get(t * 100 + i, 0) < acked[t]], scroll(pod)
            found = {"lacks acknowledged writes": behind, "lacks acknowledged points": sorted(there - ids), "has deleted points again": sorted(gone & ids)}
            problem = "; ".join(f"{pod} {what}: {rows[:3]}" for what, rows in found.items() if rows)
            if not problem:
                break
        except OSError as e:
            problem = f"{pod}: {e}"
        if time.time() > end:
            wrong.append(problem)
            break
        time.sleep(0.5)
print(json.dumps(stats))
print(f"through the service: {len(pauses)} pauses over 1 s, typical {sorted(pauses)[len(pauses) // 2] if pauses else 0:.1f} s, longest {max(pauses, default=0):.1f} s")
print(f"on every pod: {len(there)} acknowledged points with an id of their own were looked for, and {len(gone)} deleted ones")
print(("ha ok" if not wrong else f"WRONG ({len(wrong)}): " + "; ".join(wrong[:5])) + f", seed {SEED}")
sys.exit(bool(wrong))
