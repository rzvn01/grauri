#!/usr/bin/env python3
"""A full disk must not lose anything, and everything goes on once there is room.
usage: full.py <binary> [leader|pair]; needs root for a small file system in memory"""
import http.client, json, os, subprocess, sys, tempfile, time

binary, pair = sys.argv[1], sys.argv[2:] == ["pair"]
root = tempfile.mkdtemp()
subprocess.run(["mount", "-t", "tmpfs", "-o", "size=400m", "tmpfs", root], check=True)
ports, servers = [7860, 7862][: 1 + pair], {}
P = "/collections/c"


def call(method, path, body=None, port=None, timeout=20):
    c = http.client.HTTPConnection("127.0.0.1", port or ports[0], timeout=timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
        r = c.getresponse()
        raw = r.read()
        return r.status, json.loads(raw) if raw[:1] == b"{" else raw.decode()
    except OSError as e:
        return 0, repr(e)
    finally:
        c.close()


def start(port):
    env = dict(os.environ, GRAURI_DATA=root + "/data", GRAURI_ADDRESS=f"127.0.0.1:{port}", GRAURI_GRPC_ADDRESS=f"127.0.0.1:{port + 1}")
    if pair:
        env.update(GRAURI_ADVERTISE="127.0.0.1", GRAURI_TAKEOVER_SECONDS="2")
    servers[port] = subprocess.Popen([binary], env=env, stdout=open(f"/tmp/full-{port}.log", "a"), stderr=subprocess.STDOUT)


def ready(seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        if all(call("GET", "/readyz", port=p, timeout=2)[0] == 200 for p in ports):
            return True
        time.sleep(0.2)
    return False


def batch(n):
    return {"points": [{"id": n * 100 + i, "vector": [n, i] * 256, "payload": {"n": n}} for i in range(100)]}


def check(when, acked):
    for p in ports:
        status, r = call("POST", P + "/points/count", {"exact": True}, port=p)
        count = r["result"]["count"] if status == 200 else r
        status, r = call("POST", P + "/points/search", {"vector": [1, 1] * 256, "limit": 3}, port=p)
        print(f"{when} on {p}: {count} points, {acked * 100} acknowledged, search {status}", flush=True)
        good.append(status == 200 and count != r and isinstance(count, int) and count >= acked * 100)


good = []
try:
    [open(f"/tmp/full-{p}.log", "w") and start(p) for p in ports]
    assert ready()
    print(call("PUT", P, {"vectors": {"size": 512, "distance": "Dot"}})[0])
    with open(root + "/ballast", "wb") as f:
        f.write(b"x" * (100 << 20))
    n = 0
    while (r := call("PUT", P + "/points?wait=true", batch(n)))[0] == 200:
        n += 1
    print("first refusal after", n, "batches:", r)
    assert n > 100 and r[0] == 507, "refused before the disk was full"
    for port in ports:
        time.sleep(1.1)
        begin = time.time()
        r = call("PUT", P + "/points?wait=true", batch(n), port)
        print("again:", r, f"after {time.time() - begin:.1f} s")
        good.append(r[0] == 507 and "almost full" in str(r[1]) and time.time() < begin + 5)
    check("full", n)
    for p in ports:
        servers[p].kill(), servers[p].wait()
    [start(p) for p in ports]
    good.append(ready(15))
    print("starts while it is full:", good[-1])
    check("full, after a restart", n)
    # Deleting has to work and to make room, although the files are written anew for that.
    half = n // 10 * 9
    r = call("POST", P + "/points/delete?wait=true", {"filter": {"must": [{"key": "n", "range": {"lt": half}}]}})
    time.sleep(1.1)
    again = call("PUT", P + "/points?wait=true", batch(0))
    print("deleted most of it:", r[0], "and writes again:", again[0])
    good.extend([r[0] == 200, again[0] == 200])
    for i in range(1, half):
        if (r := call("PUT", P + "/points?wait=true", batch(i)))[0] != 200:
            break
    else:
        i += 1
    print("until it is full again:", i, "batches, then", r)
    again = [0, *range(1, i), *range(half, n)]
    os.remove(root + "/ballast")
    begin = time.time()
    while (r := call("PUT", P + "/points?wait=true", batch(n)))[0] != 200 and time.time() < begin + 30:
        time.sleep(0.2)
    print("room again: writes", r[0], f"after {time.time() - begin:.1f} s")
    good.append(r[0] == 200)
    time.sleep(1)
    check("room again", len(again) + 1)
    for i in [*again, n]:
        status, r = call("GET", f"{P}/points/{i * 100 + 99}")
        assert status == 200 and r["result"]["payload"]["n"] == i, (i, r)
    if not all(good):
        sys.exit("NOT GOOD")
    print("full disk ok")
finally:
    for s in servers.values():
        s.kill(), s.wait()
    subprocess.run(["umount", root])
sys.exit(not all(good))
