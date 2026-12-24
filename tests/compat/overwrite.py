#!/usr/bin/env python3
"""The same points are written again and again on a small disk. Old versions must not fill it.
usage: overwrite.py <binary>; needs root for a small file system in memory"""
import http.client, json, os, subprocess, sys, tempfile, time

root, port = tempfile.mkdtemp(), int(os.environ.get("PORT", 7866))
subprocess.run(["mount", "-t", "tmpfs", "-o", "size=1000m", "tmpfs", root], check=True)
env = dict(os.environ, GRAURI_DATA=root + "/data", GRAURI_ADDRESS=f"127.0.0.1:{port}", GRAURI_GRPC_ADDRESS=f"127.0.0.1:{port + 1}")
server = subprocess.Popen([sys.argv[1]], env=env, stdout=subprocess.DEVNULL)


def call(method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
    r = c.getresponse()
    return r.status, json.loads(r.read())


try:
    for _ in range(100):
        try:
            call("GET", "/collections")
            break
        except OSError:
            time.sleep(0.1)
    assert call("PUT", "/collections/c", {"vectors": {"size": 4, "distance": "Dot"}})[0] == 200
    big, refused, longest = os.urandom(5000).hex(), 0, 0
    # 100 MB of points, 4 GB of writes.
    for n in range(400):
        points = [{"id": n % 10 * 1000 + i, "vector": [n, i, 1, 1], "payload": {"n": n, "text": big}} for i in range(1000)]
        start = time.time()
        for _ in range(20):
            status, r = call("PUT", "/collections/c/points?wait=true", {"points": points})
            if status == 200:
                break
            refused += 1
            assert status == 507, r
            time.sleep(0.5)
        else:
            raise SystemExit(f"refused for 10 seconds after {n} batches: {r['status']}")
        longest = max(longest, time.time() - start)
    for i in range(10):
        r = call("GET", f"/collections/c/points/{i * 1000 + 7}")[1]["result"]
        assert r["payload"]["n"] == 390 + i, r
    print(f"overwrite ok, {refused} requests repeated, longest write {longest:.1f} s")
finally:
    server.kill(), server.wait()
    subprocess.run(["umount", root])
