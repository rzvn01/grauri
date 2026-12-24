#!/usr/bin/env python3
"""Two versions take turns on one directory, alone and as leader and standby. Nothing may be lost.
usage: versions.py <older binary> <newer binary>"""
import http.client, json, os, subprocess, sys, tempfile, time

old, new = sys.argv[1:3]
P, servers = "/collections/c", {}


def call(method, path, body=None, port=7870):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=25)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
        r = c.getresponse()
        raw = r.read()
        return r.status, json.loads(raw) if raw[:1] == b"{" else raw.decode()
    except OSError as e:
        return 0, repr(e)
    finally:
        c.close()


def start(binary, port, root, pair):
    env = dict(os.environ, GRAURI_DATA=root, GRAURI_ADDRESS=f"127.0.0.1:{port}", GRAURI_GRPC_ADDRESS=f"127.0.0.1:{port + 1}")
    if pair:
        env.update(GRAURI_ADVERTISE="127.0.0.1", GRAURI_TAKEOVER_SECONDS="2")
    servers[port] = subprocess.Popen([binary], env=env, stdout=open(f"/tmp/versions-{port}.log", "a"), stderr=subprocess.STDOUT)
    end = time.time() + 20
    while call("GET", "/readyz", port=port)[0] != 200:
        assert time.time() < end and servers[port].poll() is None, f"{binary} does not start"
        time.sleep(0.1)


def kill(port):
    servers[port].kill(), servers[port].wait()


def write(n, port):
    r = call("PUT", P + "/points?wait=true", {"points": [{"id": n, "vector": [n, 1], "payload": {"n": n}}]}, port)
    assert r[0] == 200, r


def check(n, port, what):
    r = call("POST", P + "/points/scroll", {"limit": 100000}, port)
    ids = [p["id"] for p in r[1]["result"]["points"]] if r[0] == 200 else r
    assert ids == list(range(n)), f"{what}: {len(ids)} of {n} points"


def leads(port):
    return call("GET", "/info", port=port)[1]["result"]["leader"]


try:
    root, n = tempfile.mkdtemp(), 0
    for turn in range(8):
        start([old, new][turn % 2], 7870, root, False)
        if turn == 0:
            assert call("PUT", P, {"vectors": {"size": 2, "distance": "Dot"}})[0] == 200
        check(n, 7870, f"turn {turn}")
        for _ in range(50):
            write(n, 7870)
            n += 1
        kill(7870)
    print(f"alone: 8 turns, {n} points", flush=True)
    # The standby is of the other version each time, and takes over after a hard stop.
    root, n = tempfile.mkdtemp(), 0
    start(old, 7870, root, True)
    assert call("PUT", P, {"vectors": {"size": 2, "distance": "Dot"}})[0] == 200
    leader, standby = 7870, 7872
    for turn in range(6):
        start([new, old][turn % 2], standby, root, True)
        assert leads(leader) and not leads(standby)
        for i in range(60):
            write(n, (leader, standby)[i % 2])
            n += 1
        check(n, standby, f"standby in turn {turn}")
        kill(leader)
        write(n, standby)
        n += 1
        check(n, standby, f"after takeover {turn}")
        leader, standby = standby, leader
    print(f"pairs: 6 takeovers, {n} points", flush=True)
    [kill(p) for p in (7870, 7872)]
    # Vectors on disk keep the codes that they had, until somebody asks for the present ones.
    root, D = tempfile.mkdtemp(), "/collections/d"
    vector = lambda i: [(i * 7 + k) % 23 - 11 for k in range(128)]
    codes = lambda: next(w["message"] for w in call("GET", D)[1]["result"]["warnings"] if "on_disk" in w["message"])

    def same(what):
        for i in (0, 1500, 2999):
            r = call("POST", D + "/points/search", {"vector": vector(i), "limit": 1, "with_vector": True})
            assert r[0] == 200 and r[1]["result"][0]["vector"] == vector(i), (what, i, r)

    start(old, 7870, root, False)
    before = [int(x) for x in call("GET", "/")[1]["build"].split(".")[:2]]
    assert call("PUT", D, {"vectors": {"size": 128, "distance": "Euclid", "on_disk": True}})[0] == 200
    assert call("PUT", D + "/points?wait=true", {"points": [{"id": i, "vector": vector(i)} for i in range(3000)]})[0] == 200
    kill(7870)
    start(new, 7870, root, False)
    assert before > [0, 11] or "8 bits" in codes() and "again" in codes(), codes()
    same("new version")
    assert call("PATCH", D, {"vectors": {"": {"on_disk": True}}})[0] == 200
    for _ in range(2):
        assert "2 bits" in codes() and "again" not in codes(), codes()
        same("other codes")
        kill(7870)
        start(new, 7870, root, False)
    kill(7870)
    for binary in (old, new):
        start(binary, 7870, root, False)
        same("back and forth")
        kill(7870)
    print("vectors on disk: the same after every change", flush=True)
    print("versions ok")
finally:
    [s.kill() for s in servers.values()]
