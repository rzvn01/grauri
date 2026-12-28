#!/usr/bin/env python3
"""A server that may use little memory: it refuses new data in time, is never killed by the
system, and loses nothing. usage: memory.py <binary> [plain|quantized|disk|pair ...]
Needs root, to make control groups with a limit."""
import http.client, json, os, random, signal, subprocess, sys, tempfile, threading, time
import numpy as np

binary, modes = sys.argv[1], sys.argv[2:] or ["plain", "quantized", "disk", "pair"]
PORT, DIM, BATCH = int(os.environ.get("PORT", 7880)), 768, 100
# The smaller the points, the less memory is enough for this test.
LIMITS = {"plain": 400, "quantized": 200, "disk": 160, "pair": 300}
P, GROUPS = "/collections/c", "/sys/fs/cgroup/grauri-test-%d-%d"
servers, groups = {}, {}
CENTERS = np.random.default_rng(0).normal(size=(50, DIM))
# Texts in the files are long enough that they can never fit into the memory. Otherwise it
# depends on a few megabytes whether that setting is refused.
WORDS = {"disk": 24}
words = 4
# So that nothing stays behind when the test is stopped.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))


def call(method, path, body=None, port=PORT, timeout=60):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        c.request(method, path, body if isinstance(body, bytes) else None if body is None else json.dumps(body), {"content-type": "application/json"})
        r = c.getresponse()
        raw = r.read()
        return r.status, json.loads(raw) if raw[:1] == b"{" else raw.decode()
    except OSError as e:
        return 0, repr(e)
    finally:
        c.close()


def start(port, root, limit, pair=False, **more):
    g = GROUPS % (os.getpid(), port)
    if port not in groups:
        os.mkdir(g)
        groups[port] = g
    open(g + "/memory.max", "w").write(str(limit << 20))
    if os.path.exists(g + "/memory.swap.max"):
        open(g + "/memory.swap.max", "w").write("0")
    env = dict(os.environ, GRAURI_DATA=root, GRAURI_ADDRESS=f"127.0.0.1:{port}", GRAURI_GRPC_ADDRESS=f"127.0.0.1:{port + 1}", **more)
    if pair:
        env.update(GRAURI_ADVERTISE="127.0.0.1", GRAURI_TAKEOVER_SECONDS="2")
    enter = lambda: open(g + "/cgroup.procs", "w").write(str(os.getpid()))
    servers[port] = subprocess.Popen([binary], env=env, preexec_fn=enter, stdout=open(f"/tmp/memory-{port}.log", "a"), stderr=subprocess.STDOUT)
    end = time.time() + 60
    while call("GET", "/readyz", port=port, timeout=2)[0] != 200:
        assert servers[port].poll() is None, f"the server ended with {servers[port].returncode} while it started"
        assert time.time() < end, "the server does not start"
        time.sleep(0.1)


def stop(port):
    s = servers.pop(port)
    s.kill(), s.wait()


def alive(what):
    for port, s in servers.items():
        killed = [l for l in open(groups[port] + "/memory.events") if l.startswith("oom_kill ")][0].split()[1]
        assert killed == "0", f"{what}: killed by the system"
        assert s.poll() is None, f"{what}: ended with {s.returncode}"


def vector(i):
    return (CENTERS[i % 50] + 0.7 * np.random.default_rng(i).normal(size=DIM)).round(3).tolist()


def batch(n):
    return {"points": [{"id": i, "vector": vector(i), "payload": {"n": n, "text": f"text of point {i} " * words}} for i in range(n * BATCH, (n + 1) * BATCH)]}


def fill(first, port=PORT, clients=4):
    """Writes with several clients until each was refused. Gives the batches that were acknowledged."""
    lock, state, good, answers = threading.Lock(), {"next": first}, [], []

    def work():
        while True:
            with lock:
                n = state["next"]
                state["next"] += 1
            r = call("PUT", P + "/points?wait=true", batch(n), port)
            if r[0] != 200:
                answers.append(r)
                return
            good.append(n)

    ts = [threading.Thread(target=work) for _ in range(clients)]
    [t.start() for t in ts], [t.join() for t in ts]
    for r in answers:
        assert r[0] == 507 and "memory is almost full" in str(r[1]), r
    # What the clients needed is free again, so a little more can fit.
    refused = 0
    while refused < 3:
        n = state["next"]
        r = call("PUT", P + "/points?wait=true", batch(n), port)
        assert r[0] in (200, 507), r
        refused = refused + 1 if r[0] == 507 else 0
        if r[0] == 200:
            good.append(n)
            state["next"] += 1
        else:
            time.sleep(1.1)
    return good, state["next"]


def check(batches, port, what):
    """Every acknowledged point is there, with its contents."""
    status, r = call("POST", P + "/points/count", {"exact": True}, port)
    assert status == 200 and r["result"]["count"] >= len(batches) * BATCH, (what, r, len(batches) * BATCH)
    for n in random.Random(1).sample(sorted(batches), min(40, len(batches))):
        ids = [n * BATCH, n * BATCH + BATCH - 1]
        status, r = call("POST", P + "/points", {"ids": ids, "with_vector": True, "with_payload": True}, port)
        assert status == 200 and len(r["result"]) == 2, (what, n, r)
        for p in r["result"]:
            # The distance is Dot, so vectors come back as they were.
            assert p["payload"]["n"] == n and max(abs(a - b) for a, b in zip(p["vector"], vector(p["id"]))) < 1e-5, (what, p["id"])
        status, r = call("POST", P + "/points/search", {"vector": vector(ids[0]), "limit": 3, "params": {"exact": True}}, port)
        assert status == 200 and r["result"], (what, r)
    alive(what)


def indexed(port, points):
    end = time.time() + 180
    # A few new points are compared one by one instead.
    while call("GET", P, port=port)[1]["result"]["indexed_vectors_count"] < points - 500:
        assert time.time() < end, "the index is not finished"
        alive("while the index is built")
        time.sleep(0.3)


def used(port):
    text = call("GET", "/metrics", port=port)[1]
    return {k: int(next(l for l in text.split("\n") if l.startswith(f"grauri_memory_{k}_bytes ")).split()[1]) >> 20 for k in ("used", "limit", "reserve")}


highest = {}


def watch():
    """Notes the largest memory of each server, without files that the system can drop."""
    while True:
        for port, s in list(servers.items()):
            try:
                anon = int(open(f"/proc/{s.pid}/status").read().split("RssAnon:")[1].split()[0]) >> 10
                highest[port] = max(highest.get(port, 0), anon)
            except (OSError, IndexError):
                pass
        time.sleep(0.02)


threading.Thread(target=watch, daemon=True).start()


def run(mode):
    global words
    pair, LIMIT, words = mode == "pair", LIMITS[mode], WORDS.get(mode, 4)
    root, other = tempfile.mkdtemp(dir=os.environ.get("ROOT")), PORT + 2
    settings = {"vectors": {"size": DIM, "distance": "Dot"}, "hnsw_config": {"full_scan_threshold": 10}}
    if mode == "quantized":
        settings["quantization_config"] = {"scalar": {"type": "int8"}}
    if mode == "disk":
        settings["vectors"]["on_disk"] = settings["on_disk_payload"] = True
    ports = [PORT, other] if pair else [PORT]
    highest.clear()
    [start(p, root, LIMIT, pair=pair) for p in ports]
    assert used(PORT)["limit"] == LIMIT, "the limit of the group is not found"
    assert call("PUT", P, settings)[0] == 200
    assert call("PUT", P + "/index?wait=true", {"field_name": "n", "field_schema": "integer"})[0] == 200
    begin = time.time()
    # Writes go through both instances.
    good, after = fill(0, ports[-1])
    print(f"{mode}: refused after {len(good) * BATCH} points in {time.time() - begin:.0f} s, {used(PORT)}", flush=True)
    alive("after it was refused")
    # Close to the limit, a few more can fit now and then.
    for _ in range(50):
        r = call("PUT", P + "/points?wait=true", batch(after))
        if r[0] != 200:
            break
        good.append(after)
        after += 1
    assert r[0] == 507, r
    assert call("POST", P + "/points/payload/delete?wait=true", {"keys": ["text"], "points": [good[0] * BATCH + 1]})[0] == 200, "smaller points are welcome"
    # The index for all of them was counted before it was there.
    [indexed(p, len(good) * BATCH) for p in ports]
    [check(good, p, "full") for p in ports]
    print(f"{mode}: with the index {[used(p)['used'] for p in ports]} MB", flush=True)
    # Settings that need more memory are refused before they are stored: with them, no start would work.
    for body in {"quantized": [{"quantization_config": "Disabled"}], "disk": [{"vectors": {"": {"on_disk": False}}}, {"params": {"on_disk_payload": False}}]}.get(mode, []):
        before = call("GET", P)[1]["result"]["config"]
        r = call("PATCH", P, body)
        assert r[0] == 507 and call("GET", P)[1]["result"]["config"] == before, (body, r)
        alive(f"settings that need more memory: {body}")
    # One request that alone needs more than there is.
    huge = b'{"points":[{"id":1,"vector":[1],"payload":{"x":[' + b"1," * 7_000_000 + b"1]}}]}"
    r = call("PUT", P + "/points?wait=true", huge)
    assert r[0] == 507 and "smaller parts" in str(r[1]), r
    alive("a huge request")
    if pair:
        stop(PORT)
        end = time.time() + 30
        while call("POST", P + "/points/delete?wait=true", {"points": [10**12]}, other)[0] != 200:
            assert time.time() < end, "nobody takes over"
            time.sleep(0.2)
        check(good, other, "after a takeover")
        start(PORT, root, LIMIT, pair=True)
    else:
        stop(PORT)
        start(PORT, root, LIMIT)
    alive("restarted while full")
    [indexed(p, len(good) * BATCH) for p in ports]
    [check(good, p, "after a restart") for p in ports]
    print(f"{mode}: after a restart {[used(p)['used'] for p in ports]} MB", flush=True)
    # Deleting makes room, more than once.
    for turn in range(2):
        cut = sorted(good)[len(good) * 6 // 10]
        r = call("POST", P + "/points/delete?wait=true", {"filter": {"must": [{"key": "n", "range": {"lt": cut}}]}})
        assert r[0] == 200, r
        left, begin = [n for n in good if n >= cut], time.time()
        while (r := call("PUT", P + "/points?wait=true", batch(after)))[0] != 200:
            assert r[0] == 507 and time.time() < begin + 30, ("deleting makes no room", r, used(PORT))
            time.sleep(0.3)
        waited = time.time() - begin
        more, last = fill(after + 1, ports[turn % len(ports)])
        print(f"{mode}: after deleting {len(good) - len(left)} batches, writes went on after {waited:.1f} s, {len(more) + 1} more fit, {used(PORT)}", flush=True)
        assert len(more) + 1 > (len(good) - len(left)) * 0.6, "the room of deleted points is not used again"
        good, after = left + [after] + more, last
        [check(good, p, "filled again") for p in ports]
    for p in ports:
        stop(p)
    [start(p, root, LIMIT, pair=pair) for p in ports]
    [check(good, p, "at the end") for p in ports]
    status, r = call("POST", P + "/points/count", {"exact": True, "filter": {"must": [{"key": "n", "range": {"lt": min(good)}}]}})
    assert r["result"]["count"] == 0, "deleted points came back"
    most = dict(highest)
    if not pair:
        # The setting wins, and without a limit nothing is refused.
        stop(PORT)
        start(PORT, root, limit=LIMIT * 3, GRAURI_MEMORY_MB="0")
        assert "grauri_memory_limit_bytes" not in call("GET", "/metrics")[1]
        assert call("PUT", P + "/points?wait=true", batch(after))[0] == 200
        stop(PORT)
        start(PORT, root, limit=LIMIT * 3, GRAURI_MEMORY_MB="100")
        assert used(PORT)["limit"] == 100 and call("PUT", P + "/points?wait=true", batch(after))[0] == 507
    print(f"{mode}: ok, never more than {list(most.values())} of {LIMIT} MB", flush=True)
    for p in ports:
        stop(p)
        os.rmdir(groups.pop(p))
    subprocess.run(["rm", "-rf", root])


try:
    for p in (PORT, PORT + 2):
        open(f"/tmp/memory-{p}.log", "w")
    [run(m) for m in modes]
    print("memory ok")
finally:
    for s in servers.values():
        s.kill(), s.wait()
    [os.rmdir(g) for g in groups.values()]
