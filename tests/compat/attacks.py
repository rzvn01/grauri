#!/usr/bin/env python3
"""Attacks with restricted keys, with tokens and without a key. Every one of them
worked once or was close to it. usage: attacks.py <grauri binary>"""
import base64, hashlib, hmac, http.client, json, os, resource, signal, socket, struct, subprocess, sys, tempfile, threading, time, zlib

binary, KEY, READ = sys.argv[1], "a-long-test-key", "a-read-only-key"
data = tempfile.mkdtemp()
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()


def token(claims):
    signed = b64(b'{"alg":"HS256"}') + "." + b64(json.dumps(claims).encode())
    return signed + "." + b64(hmac.new(KEY.encode(), signed.encode(), hashlib.sha256).digest())


def start(port, where=data, keys=True, **more):
    env = {"GRAURI_DATA": where, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_CACHE": f"/tmp/attack-cache-{port}", **more}
    if keys:
        env.update(GRAURI_API_KEY=KEY, GRAURI_READ_ONLY_API_KEY=READ, GRAURI_TOKENS="true")
    limit = lambda: (resource.setrlimit(resource.RLIMIT_AS, (3 << 30, 3 << 30)), resource.setrlimit(resource.RLIMIT_NOFILE, (1024, 1024)))
    p = subprocess.Popen([binary], env=env, preexec_fn=limit, stdout=subprocess.DEVNULL, stderr=open(f"/tmp/attack-{port}.log", "w"))
    for _ in range(100):
        try:
            if send("GET", "/readyz", port=port)[0] == 200:
                return p
        except OSError:
            pass
        assert p.poll() is None, f"stopped with {p.returncode}: " + open(f"/tmp/attack-{port}.log").read()[-300:]
        time.sleep(0.1)
    sys.exit("does not start")


def send(method, path, body=None, key=KEY, port=8210, raw=None, head=None, timeout=60):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    h = {"content-type": "application/json", **({"api-key": key} if key else {}), **(head or {})}
    try:
        c.request(method, path, raw if raw is not None else None if body is None else json.dumps(body), h)
        r = c.getresponse()
        return r.status, r.read()
    except (BrokenPipeError, ConnectionResetError):
        return 0, b"disconnected"
    finally:
        c.close()


def alive(what):
    assert p.poll() is None, f"{what}: the server stopped"
    assert send("POST", "/collections/a/points/count", {})[0] == 200, what
    print("attacks:", what, flush=True)


def restart(what):
    global p
    p.send_signal(signal.SIGKILL)
    p.wait()
    p = start(8210)
    alive(what)


only = lambda right: token({"access": [{"collection": "a", "access": right}]})
p = start(8210)
for c in ("a", "b"):
    assert send("PUT", f"/collections/{c}", {"vectors": {"size": 4, "distance": "Dot"}, "sparse_vectors": {"s": {}}})[0] == 200
    send("PUT", f"/collections/{c}/points?wait=true", {"points": [{"id": i, "vector": {"": [i, 1, 0, 0]}, "payload": {"a": [{"b": 1}], "n": i}} for i in range(3000)]})

deep = lambda n: json.loads('{"x":' * n + "1" + "}" * n)
for n, parts in enumerate((30, 200, 5000, 200000)):
    code = send("POST", "/collections/a/points/payload?wait=true", {"payload": {"z": 1}, "points": [1], "key": ".".join("a" * parts)}, only("prw"))[0]
    assert code == (200 if parts == 30 else 400), (parts, code)
for where, body in (("/collections/a/points/payload?wait=true", {"payload": deep(120), "points": [1]}), ("/collections/a/points/payload?wait=true", {"payload": deep(90), "points": [1], "key": ".".join("a" * 60)})):
    assert send("POST", where, body, only("prw"))[0] == 400, "deep payload"
assert send("PUT", "/collections/a/index", {"field_name": "f", "field_schema": {"type": "keyword", "x": deep(110)}}, only("rw"))[0] == 400
assert send("PUT", "/collections/a/index", {"field_name": ".".join("a" * 9999), "field_schema": "keyword"}, only("rw"))[0] == 400
assert send("PUT", "/collections/c", {"vectors": {}, "metadata": deep(110)})[0] == 400
assert send("PATCH", "/collections/a", {"metadata": deep(110)})[0] == 400
assert send("POST", "/collections/a/points/payload/delete?wait=true", {"keys": [".".join("a" * 200000)], "points": [1]}, only("prw"))[0] in (200, 400)
restart("stored data can always be read again")

for name in ("x%2Fpoints%2Fquery%2Fz", "a%2Fpoints%2Fquery"):
    for method, rest in (("POST", "snapshots/upload"), ("POST", "points/delete"), ("POST", "snapshots"), ("PUT", "points")):
        for key in (READ, token({"access": "r"}), only("r")):
            assert send(method, f"/collections/{name}/{rest}", {"points": [1]}, key)[0] == 403, (name, rest)
assert send("POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "a", "alias_name": "x/points/query"}}]})[0] == 400
assert send("GET", "/collections", key=token({"access": "m", "nbf": time.time() + 500}))[0] == 403
send("POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "a", "alias_name": "secret-name"}}]})
assert b"secret-name" not in send("GET", "/collections/a/aliases", key=only("r"))[1]
alive("encoded slashes and names")

big = b'{"searches":[' + b"[]," * 7_000_000 + b"[]]}"
for body in (big, b'{"searches":[' + b"[]," * 2_500_000 + b"[]]}", b'{"x":"' + b"a" * (9 << 20) + b'"}'):
    assert send("POST", "/collections/a/points/query/batch", key=READ, raw=body)[0] in (0, 413)
assert send("PUT", "/collections/a/points", key=only("prw"), raw=b'{"points":[' + b"[]," * 20_000_000 + b"[]]}")[0] in (0, 413)
many = [threading.Thread(target=send, args=("PUT", "/collections/a/points"), kwargs={"raw": b'{"points":[' + b"1," * 7_000_000 + b"1]}"}) for _ in range(6)]
[t.start() for t in many], [t.join() for t in many]
alive("requests that need much memory")

assert send("POST", "/collections/a/points/search/matrix/pairs", {"sample": 30000}, READ)[0] == 400
slow, times = threading.Thread(target=send, args=("POST", "/collections/a/points/search/matrix/pairs", {"sample": 2000}, READ)), []
slow.start()
while slow.is_alive():
    t = time.time()
    send("POST", "/collections/a/points/query", {"query": [1, 1, 1, 1]})
    times.append(time.time() - t)
assert max(times, default=0) < 1, f"a search waited {max(times):.1f} s"
assert send("POST", "/collections/a/points/scroll", {"with_payload": ["a[]", "a[].b", "a.b.c"], "limit": 5}, READ)[0] == 200
assert send("POST", "/collections/a/points/query", {"query": {"nearest": [1, 1, 1, 1], "mmr": {"diversity": 0.5}}, "limit": 2, "params": {"hnsw_ef": 10**9}}, READ)[0] == 200
send("PUT", "/collections/a/index?wait=true", {"field_name": "t", "field_schema": {"type": "text", "tokenizer": "prefix"}})
for i in range(3):
    send("PUT", "/collections/a/points?wait=true", {"points": [{"id": 5000 + i, "vector": {}, "payload": {"t": " ".join(chr(97 + (k + i) % 26) * 1000 + str(k) for k in range(3000))}}]}, only("prw"))
alive("expensive requests")

name = json.loads(send("POST", "/collections/a/snapshots")[1])["result"]["name"]
idle = []
for _ in range(60):
    s = socket.create_connection(("127.0.0.1", 8210))
    s.sendall(f"GET /collections/a/snapshots/{name} HTTP/1.1\r\nhost: x\r\napi-key: {READ}\r\n\r\n".encode())
    idle.append(s)
time.sleep(1)
alive("slow downloads")
[s.close() for s in idle]
silent = [socket.create_connection(("127.0.0.1", 8210)) for _ in range(150)]
half = [socket.create_connection(("127.0.0.1", 8210)) for _ in range(50)]
[s.sendall(b"GET / HTTP/1.1\r\nhost: x\r\n") for s in half]
alive("silent connections")
time.sleep(22)
closed = 0
for s in silent:
    s.settimeout(1)
    try:
        closed += s.recv(1) == b""
    except (TimeoutError, OSError) as e:
        closed += isinstance(e, ConnectionResetError)
assert closed == 150, f"only {closed} of 150 silent connections were closed"
print("attacks: silent connections are closed", flush=True)
[s.close() for s in half]

# A snapshot whose points do not fit its settings.
snapshot = send("GET", f"/collections/a/snapshots/{name}")[1]
length = struct.unpack("<I", snapshot[4:8])[0]
meta = json.loads(snapshot[20:20 + length])
meta["config"]["vectors"]["size"] = 9
new = json.dumps(meta).encode()
top = snapshot[:4] + struct.pack("<I", len(new)) + snapshot[8:16]
bad = top + struct.pack("<I", zlib.crc32(top + new)) + new + snapshot[20 + length:]
form = lambda content: b'--x\r\ncontent-disposition: form-data; name="snapshot"; filename="s"\r\n\r\n' + content + b"\r\n--x--\r\n"
upload = lambda c, content, key=KEY, port=8210: send("POST", f"/collections/{c}/snapshots/upload", raw=form(content), key=key, head={"content-type": "multipart/form-data; boundary=x"}, port=port)
assert upload("copy", snapshot)[0] == 200 and upload("copy2", bad)[0] == 400, "damaged settings"
restart("snapshots with false settings")

pair = tempfile.mkdtemp()
ports, both = (8220, 8230), []
for port in ports:
    both.append(start(port, pair, GRAURI_ADVERTISE="127.0.0.1", GRAURI_MAX_BODY_MB="16"))
assert send("PUT", "/collections/a", {"vectors": {"size": 4, "distance": "Dot"}}, port=8230)[0] == 200
for port in ports:
    for key, path in ((READ, "/collections/a/points/query?consistency=all"), (only("r"), "/collections/a/points"), (only("prw"), "/collections/a/points"), (READ, "/collections/a/points")):
        assert send("PUT" if path.endswith("points") else "POST", path, key=key, port=port, raw=b"[" + b" " * (200 << 20) + b"]")[0] in (0, 403, 413), (port, path)
    assert upload("moved", snapshot, port=port)[0] == 200, "upload through a standby"
    assert upload("moved", snapshot, READ, port)[0] in (0, 403)
assert all(x.poll() is None for x in both), "an instance stopped"
used = [int(open(f"/proc/{x.pid}/statm").read().split()[1]) * 4096 >> 20 for x in both]
assert max(used) < 500, f"memory {used} MB"
print("attacks: two instances", used, "MB", flush=True)
[x.kill() for x in both]

free = start(8240, tempfile.mkdtemp(), keys=False)
send("PUT", "/collections/a", {"vectors": {}}, key=None, port=8240)
web = lambda **h: send("POST", "/collections/a/points/count", {}, None, 8240, head={k.replace("_", "-"): v for k, v in h.items()})[0]
assert web() == 200 and web(origin="http://127.0.0.1:8240", sec_fetch_site="same-origin") == 200
assert web(origin="https://evil.example") == web(sec_fetch_site="cross-site") == web(host="evil.example", origin="http://evil.example") == 403
free.kill()
print("attacks: websites and a server without a key", flush=True)
p.kill()
print("attacks ok")
