#!/usr/bin/env python3
"""Changes and checks data for a long time. Uses only the standard library.

usage: soak.py <url> <hours> [points] [url of pod 1] [url of pod 2] ...
GRAURI_API_KEY is the key. Prints one line per check; exit code 1 on the first wrong
answer. Restarts of the server are tolerated: unanswered changes are sent again. With
several pods, each one must reach the same state by itself."""
import http.client, json, os, random, sys, time, urllib.error, urllib.request

URL, HOURS, SIZE = sys.argv[1], float(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else 50_000
PODS = sys.argv[4:]
DIM, R = 64, random.Random(5)
stats = {"changes": 0, "searches": 0, "outages": 0, "slowest": 0.0}


def call(method, path, body=None, again=True, url=URL):
    data = None if body is None else json.dumps(body).encode()
    head = {"content-type": "application/json", "api-key": os.environ.get("GRAURI_API_KEY", "")}
    down = False
    while True:
        t = time.time()
        try:
            with urllib.request.urlopen(urllib.request.Request(url + path, data, head, method=method), timeout=60) as r:
                raw = r.read()
            stats["slowest"] = max(stats["slowest"], time.time() - t)
            return json.loads(raw)["result"] if path != "/metrics" else raw.decode()
        except (OSError, http.client.HTTPException) as e:
            # While the lead changes, requests can get 503.
            if isinstance(e, urllib.error.HTTPError) and e.code != 503:
                raise SystemExit(f"{method} {path}: {e.code} {e.read()[:300]}")
            if not again:
                raise
            stats["outages"] += not down
            down = True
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
model, version = {}, 0
start = last = time.time()


def read(url, newest):
    seen, offset = {}, None
    while True:
        page = call("POST", C + "/points/scroll" + "?consistency=all" * newest, {"limit": 2000, "offset": offset, "with_vector": R.random() < 0.05}, url=url)
        for p in page["points"]:
            seen[p["id"]] = p["payload"]["v"]
            if "vector" in p:
                assert all(abs(a - b) < 1e-6 for a, b in zip(p["vector"], vector(p["payload"]["v"]))), f"vector of {p['id']} is wrong"
        offset = page["next_page_offset"]
        if offset is None:
            return seen


def check():
    seen = read(URL, True)
    assert seen == model, f"{len(seen)} points instead of {len(model)}; wrong: {[k for k in model.keys() | seen.keys() if model.get(k) != seen.get(k)][:5]}"
    for pod in PODS:
        for _ in range(60):
            seen = read(pod, False)
            if seen == model:
                break
            time.sleep(1)
        assert seen == model, f"{pod} differs: {[k for k in model.keys() | seen.keys() if model.get(k) != seen.get(k)][:5]}"
    memory = [l.split()[1] for l in call("GET", "/metrics").splitlines() if l.startswith("process_resident_memory_bytes")]
    print(json.dumps({"hours": round((time.time() - start) / 3600, 2), "points": len(model), "memory_mb": int(float(memory[0]) / 1e6) if memory else None, **{k: round(v, 2) for k, v in stats.items()}}), flush=True)
    stats["slowest"] = 0.0


try:
    while time.time() - start < HOURS * 3600:
        version += 1
        kind = R.random()
        if len(model) < SIZE or kind < 0.5:
            ids = R.sample(range(SIZE * 2), 100)
            rows = [row(i, version * 1000 + k) for k, i in enumerate(ids)]
            call("PUT", C + "/points?wait=true", {"points": rows})
            model.update((p["id"], p["payload"]["v"]) for p in rows)
        elif kind < 0.75:
            ids = R.sample(sorted(model), 100) if version % 20 == 0 else [i for i in R.sample(range(SIZE * 2), 150) if i in model]
            call("POST", C + "/points/delete?wait=true", {"points": ids})
            for i in ids:
                del model[i]
        else:
            ids = [i for i in R.sample(range(SIZE * 2), 100) if i in model]
            call("POST", C + "/points/payload?wait=true", {"payload": {"seen": version}, "points": ids})
        stats["changes"] += 1
        i = R.choice(ids)
        q = {"query": vector(model.get(i, version)), "limit": 5, "with_payload": True}
        if R.random() < 0.5:
            q["filter"] = {"must": [{"key": "group", "match": {"value": i % 50}}]}
        found = call("POST", C + "/points/query?consistency=all", q)["points"]
        stats["searches"] += 1
        assert all(model.get(p["id"]) == p["payload"]["v"] for p in found), f"outdated or deleted points in {found}"
        assert "filter" not in q or all(p["id"] % 50 == i % 50 for p in found), "filter ignored"
        if i in model and len(found) == 5:
            best = sum(x * x for x in vector(model[i]))
            assert found[0]["id"] == i or found[0]["score"] >= best * 0.98 or "filter" not in q, f"{i} was not found"
        if time.time() - last > (600 if HOURS > 1 else 15):
            check()
            last = time.time()
        time.sleep(0.05)
    check()
    call("DELETE", C)
    print("soak ok")
except AssertionError as e:
    raise SystemExit(f"WRONG after {(time.time() - start) / 3600:.2f} hours: {e}")
