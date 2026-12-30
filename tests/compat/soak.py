#!/usr/bin/env python3
"""Changes and checks data for a long time. Uses only the standard library.

usage: soak.py <url> <hours> [points] [url of pod 1] [url of pod 2] ...
GRAURI_API_KEY is the key. Exit code 1 on the first wrong answer, or if an answer stays
away for too long. Restarts of the server are tolerated: unanswered changes are sent
again. The points of the last changes are read again soon, and at once after an outage.
Every ten minutes all points are compared, through the service and with each pod by itself.
Then one line is printed; its times start again after each line:
  slowest         longest wait for an answer that came
  longest_outage  longest time from the first failure to the answer, through the service
  longest_behind  longest time until a pod had the same state, or was there again
  memory_mb       one number for each pod
  not_nearest     searches without a filter that did not find a point as near as the wanted one
Failed requests that took longer than two seconds get a line that says where they waited."""
import http.client, json, os, random, sys, time, urllib.parse

URL, HOURS, SIZE = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else 50_000
PODS = sys.argv[4:]
DIM, R = 64, random.Random(5)
stats = {"changes": 0, "searches": 0, "outages": 0, "slowest": 0.0, "longest_outage": 0.0, "longest_behind": 0.0, "not_nearest": 0}
CONNECT, ANSWER = 3, 30
# A pod that has to load everything again may take this long.
PATIENCE, POD_PATIENCE = 600, 1800


step = [""]


def send(method, url, data, head):
    u = urllib.parse.urlsplit(url)
    c = http.client.HTTPConnection(u.hostname, u.port, timeout=CONNECT)
    step[0] = "connect"
    try:
        c.connect()
        step[0] = "answer"
        c.sock.settimeout(ANSWER)
        c.request(method, u.path + "?" * bool(u.query) + u.query, data, head)
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()


def call(method, path, body=None, pod=None):
    data = None if body is None else json.dumps(body).encode()
    head = {"content-type": "application/json", "api-key": os.environ.get("GRAURI_API_KEY", "")}
    if pod:
        # Without this, a pod that is behind asks the leader and gives its answer.
        head["x-grauri-forwarded"] = "1"
    failed = None
    while True:
        t = time.time()
        try:
            status, raw = send(method, (pod or URL) + path, data, head)
            why = status
        except (OSError, http.client.HTTPException) as e:
            status, why = None, f"{type(e).__name__} {e}"
        now = time.time()
        if status == 200:
            stats["slowest"] = max(stats["slowest"], now - t)
            if failed:
                which = "longest_behind" if pod else "longest_outage"
                stats[which] = max(stats[which], now - failed)
            return json.loads(raw)["result"] if path != "/metrics" else raw.decode()
        # While the lead changes, requests can get 503.
        if status not in (None, 503):
            raise SystemExit(f"{method} {path}: {status} {raw[:300]}")
        if now - t > 2:
            print(json.dumps({"failed_after": round(now - t, 2), "step": step[0], "why": str(why), "request": f"{method} {path}", "pod": pod, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}), flush=True)
        if not failed:
            stats["outages"] += not pod
            failed = t
        assert now - failed < (POD_PATIENCE if pod else PATIENCE), f"no answer to {method} {path} from {pod or URL}: {why}"
        time.sleep(1)


def vector(v):
    r = random.Random(v)
    return [round(r.uniform(-1, 1), 4) for _ in range(DIM)]


def row(i, v):
    return {"id": i, "vector": vector(v), "payload": {"v": v, "group": i % 50, "text": f"item {i} version {v}"}}


C = "/collections/soak"
call("DELETE", C)
call("PUT", C, {"vectors": {"size": DIM, "distance": "Dot"}, "quantization_config": {"scalar": {"type": "int8"}}})
call("PUT", C + "/index?wait=true", {"field_name": "group", "field_schema": "integer"})
# Version of each point, and the last change of its payload since then.
model, version = {}, 0
start = last = time.time()


def state(p):
    return p["payload"]["v"], p["payload"].get("seen")


def memory(pod):
    line = [l for l in call("GET", "/metrics", pod=pod).splitlines() if l.startswith("process_resident_memory_bytes")]
    return int(float(line[0].split()[1]) / 1e6) if line else None


def read(pod=None):
    seen, offset = {}, None
    while True:
        page = call("POST", C + "/points/scroll" + "?consistency=all" * (not pod), {"limit": 2000, "offset": offset, "with_vector": R.random() < 0.05}, pod=pod)
        for p in page["points"]:
            seen[p["id"]] = state(p)
            if "vector" in p:
                assert all(abs(a - b) < 1e-6 for a, b in zip(p["vector"], vector(p["payload"]["v"]))), f"vector of {p['id']} is wrong"
        offset = page["next_page_offset"]
        if offset is None:
            return seen


def look_again(ids):
    """Compares single points, also those that must be gone, before others replace them."""
    found = call("POST", C + "/points?consistency=all", {"ids": sorted(ids), "with_payload": True})
    seen = {p["id"]: state(p) for p in found}
    wrong = [(i, model.get(i), seen.get(i)) for i in ids if model.get(i) != seen.get(i)]
    assert not wrong, f"{len(wrong)} of the last changes are wrong (point, wanted, found): {wrong[:5]}"


def check():
    seen = read()
    assert seen == model, f"{len(seen)} points instead of {len(model)}; wrong: {[k for k in model.keys() | seen.keys() if model.get(k) != seen.get(k)][:5]}"
    for pod in PODS:
        t = time.time()
        while True:
            began = time.time()
            seen = read(pod)
            if seen == model or time.time() - t > POD_PATIENCE:
                break
            time.sleep(1)
        # The time that the reading itself takes does not count.
        stats["longest_behind"] = max(stats["longest_behind"], began - t)
        assert seen == model, f"{pod} differs: {[k for k in model.keys() | seen.keys() if model.get(k) != seen.get(k)][:5]}"
    print(json.dumps({"hours": round((time.time() - start) / 3600, 2), "points": len(model), "memory_mb": [memory(pod) for pod in PODS or [None]], **{k: round(v, 2) for k, v in stats.items()}}), flush=True)
    stats["slowest"] = stats["longest_outage"] = stats["longest_behind"] = 0.0


last_ids, outages = set(), stats["outages"]
try:
    while time.time() - start < HOURS * 3600:
        version += 1
        kind = R.random()
        if len(model) < SIZE or kind < 0.5:
            ids = R.sample(range(SIZE * 2), 100)
            rows = [row(i, version * 1000 + k) for k, i in enumerate(ids)]
            call("PUT", C + "/points?wait=true", {"points": rows})
            model.update((p["id"], state(p)) for p in rows)
        elif kind < 0.75:
            ids = R.sample(sorted(model), 100) if version % 20 == 0 else [i for i in R.sample(range(SIZE * 2), 150) if i in model]
            call("POST", C + "/points/delete?wait=true", {"points": ids})
            for i in ids:
                del model[i]
        else:
            ids = [i for i in R.sample(range(SIZE * 2), 100) if i in model]
            call("POST", C + "/points/payload?wait=true", {"payload": {"seen": version}, "points": ids})
            model.update((i, (model[i][0], version)) for i in ids)
        stats["changes"] += 1
        last_ids.update(ids)
        if version % 10 == 0 or stats["outages"] != outages:
            outages = stats["outages"]
            look_again(last_ids)
            last_ids.clear()
        i = R.choice(ids)
        q = {"query": vector(model[i][0] if i in model else version), "limit": 5, "with_payload": True}
        if R.random() < 0.5:
            q["filter"] = {"must": [{"key": "group", "match": {"value": i % 50}}]}
        found = call("POST", C + "/points/query?consistency=all", q)["points"]
        stats["searches"] += 1
        assert all(model.get(p["id"]) == state(p) for p in found), f"outdated or deleted points in {found}"
        assert "filter" not in q or all(p["id"] % 50 == i % 50 for p in found), "filter ignored"
        if i in model and len(model) >= SIZE:
            assert len(found) == 5, f"only {len(found)} points were found with {q.get('filter')}"
            best = sum(x * x for x in vector(model[i][0]))
            near = found[0]["id"] == i or found[0]["score"] >= best * 0.98
            stats["not_nearest"] += not near
            assert near or "filter" not in q, f"{i} was not found"
        if time.time() - last > (600 if HOURS > 1 else 15):
            check()
            last = time.time()
        time.sleep(0.05)
    check()
    call("DELETE", C)
    print("soak ok")
except AssertionError as e:
    raise SystemExit(f"WRONG after {(time.time() - start) / 3600:.2f} hours: {e}")
