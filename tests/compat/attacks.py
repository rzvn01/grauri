#!/usr/bin/env python3
"""Attacks with restricted keys, with tokens and without a key. Every one of them
worked once or was close to it. usage: attacks.py <grauri binary>"""
import atexit, base64, gzip, hashlib, hmac, http.client, json, os, resource, signal, socket, struct, subprocess, sys, tempfile, threading, time, zlib
import grpc as rpc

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
    # glibc reserves 64 MB of addresses for each of the first threads, which it does not use here.
    # Without this, some fifty threads reach the limit below while the server needs 160 MB.
    env["MALLOC_ARENA_MAX"] = "2"
    limit = lambda: (resource.setrlimit(resource.RLIMIT_AS, (3 << 30, 3 << 30)), resource.setrlimit(resource.RLIMIT_NOFILE, (1024, 1024)))
    p = subprocess.Popen([binary], env=env, preexec_fn=limit, stdout=subprocess.DEVNULL, stderr=open(f"/tmp/attack-{port}.log", "w"))
    atexit.register(p.kill)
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
answer, found, times = [], set(), []
slow = threading.Thread(target=lambda: answer.append(send("POST", "/collections/a/points/search/matrix/pairs", {"sample": 2000}, READ)[0]))
slow.start()
while slow.is_alive():
    t = time.time()
    found.add(send("POST", "/collections/a/points/query", {"query": [1, 1, 1, 1]})[0])
    times.append(time.time() - t)
# The first search may have begun before the expensive request, and the last one may have ended after it.
assert answer == [200] and found == {200} and len(times) >= 20, f"the expensive request gave {answer}, and {len(times)} searches beside it {found}"
assert max(times) < 1, f"a search waited {max(times):.1f} s"
assert send("POST", "/collections/a/points/scroll", {"with_payload": ["a[]", "a[].b", "a.b.c"], "limit": 5}, READ)[0] == 200
assert send("POST", "/collections/a/points/query", {"query": {"nearest": [1, 1, 1, 1], "mmr": {"diversity": 0.5}}, "limit": 2, "params": {"hnsw_ef": 10**9}}, READ)[0] == 200
send("PUT", "/collections/a/index?wait=true", {"field_name": "t", "field_schema": {"type": "text", "tokenizer": "prefix"}})
for i in range(3):
    send("PUT", "/collections/a/points?wait=true", {"points": [{"id": 5000 + i, "vector": {}, "payload": {"t": " ".join(chr(97 + (k + i) % 26) * 1000 + str(k) for k in range(3000))}}]}, only("prw"))
alive(f"expensive requests, {len(times)} searches beside one of them")

name = json.loads(send("POST", "/collections/a/snapshots")[1])["result"]["name"]
idle = []
for _ in range(60):
    s = socket.create_connection(("127.0.0.1", 8210))
    s.sendall(f"GET /collections/a/snapshots/{name} HTTP/1.1\r\nhost: x\r\napi-key: {READ}\r\n\r\n".encode())
    idle.append(s)
time.sleep(1)
alive("slow downloads")
[s.close() for s in idle]
# From another address, which may not take all places.
silent = [socket.create_connection(("127.0.0.1", 8210), source_address=("127.0.0.2", 0)) for _ in range(150)]
half = [socket.create_connection(("127.0.0.1", 8210), source_address=("127.0.0.2", 0)) for _ in range(50)]
[s.sendall(b"GET / HTTP/1.1\r\nhost: x\r\n") for s in half]
[s.sendall(b"P") for s in silent[:50]]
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
# A token that depends on a point is also checked where a request is only passed on.
there = lambda n: token({"access": "m", "value_exists": {"collection": "a", "matches": [{"key": "n", "value": n}]}})
put = lambda n, key, port: send("PUT", "/collections/a/points?wait=true", {"points": [{"id": n, "vector": [1, 1, 1, 1], "payload": {"n": n}}]}, key, port)[0]
assert put(1, KEY, 8230) == 200
for port in ports:
    end = time.time() + 10
    while put(2, there(1), port) != 200:
        assert time.time() < end, f"a token that depends on a point is refused on {port}"
        time.sleep(0.1)
    assert put(3, there(7), port) == 401 and send("GET", "/collections/a/points/3", port=port)[0] == 404
# A sign-in that never ends has ten seconds, wherever it arrives.
late = [socket.create_connection(("127.0.0.1", port)) for port in ports]
for s in late:
    s.sendall(b"POST /auth/login HTTP/1.1\r\nhost: x\r\nx-grauri-page: 1\r\ncontent-length: 100\r\n\r\n{")
    s.settimeout(20)
assert all(b"413" in s.recv(100) for s in late), "a sign-in that never ends, through a standby"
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

# --- What one small request may cost, and what people without a key can hold up. ---
def grpc(path, body=b"", head=None, port=8211):
    return send("POST", path, raw=b"\0" + struct.pack(">I", len(body)) + body, key=None, port=port, head={"content-type": "application/grpc", **(head or {})})


def together(n, f):
    out = []
    ts = [threading.Thread(target=lambda: out.append(f())) for _ in range(n)]
    [t.start() for t in ts], [t.join() for t in ts]
    return out


B = "/collections/budget"
assert send("PUT", B, {"vectors": {"size": 8, "distance": "Dot"}, "sparse_vectors": {"s": {}}})[0] == 200
for k in range(10):
    assert send("PUT", B + "/points?wait=true", {"points": [{"id": k * 1000 + i, "vector": [i, 1, 2, 3, 4, 5, 6, k], "payload": {"a": i, "t": "x" * (2000 if i == 0 else 1)}} for i in range(1000)]})[0] == 200
large = {
    "the same point again and again": ("", {"ids": [0] * 200000}),
    "a batch that returns everything often": ("/query/batch", {"searches": [{"limit": 10000, "with_payload": True, "with_vector": True}] * 800}),
    "feedback that compares all with all": ("/query", {"query": {"relevance_feedback": {"target": 1, "feedback": [{"example": 1, "score": i} for i in range(15000)], "strategy": {"naive": {"a": 1, "b": 1, "c": 1}}}}, "limit": 1}),
}
for what, (path, body) in large.items():
    status, r = send("POST", B + "/points" + path, body, key=READ)
    assert status == 400 and b"too large" in r, (what, status, r[:200])
    alive(what)
assert 200 in {s for s, _ in together(8, lambda: send("POST", B + "/points", {"ids": [0] * 40000}, key=READ))}
alive("many large answers at the same time")
# The point that a token depends on is looked for on a thread that others do not need.
depends = lambda *l: token({"access": "r", "value_exists": {"collection": "budget", "matches": [{"key": k, "value": v} for k, v in l]}})
assert send("GET", B, key=depends(("a", 5)))[0] == 200 and send("GET", B, key=depends(("a", -5)))[0] == 401
hard, begin = depends(*[("t", "x")] * 1200, ("a", -5)), time.time()
assert send("GET", B, key=hard)[0] == 401
one, times = time.time() - begin, []
many = [threading.Thread(target=send, args=("GET", B), kwargs={"key": hard}) for _ in range(32)]
[t.start() for t in many]
while any(t.is_alive() for t in many):
    t = time.time()
    assert send("GET", "/livez", key=None)[0] == 200
    times.append(time.time() - t)
    time.sleep(0.02)
assert max(times) < 1, f"/livez waited {max(times):.1f} s for the check of a token"
alive(f"tokens that depend on a point ({one:.2f} s for one check, /livez within {max(times):.2f} s)")
# More of them than there are threads, and nobody waits for their answers. Others still find a thread.
ask, times = f"GET {B} HTTP/1.1\r\nhost: x\r\napi-key: {hard}\r\n\r\n".encode(), []
for _ in range(1200):
    s = socket.create_connection(("127.0.0.1", 8210))
    s.sendall(ask)
    s.close()
begin = time.time()
while time.time() - begin < 5:
    t = time.time()
    assert send("POST", "/collections/a/points/count", {})[0] == 200
    times.append(time.time() - t)
assert max(times) < 5, f"a read waited {max(times):.1f} s for the checks of a token"
alive(f"very many tokens that depend on a point (others wait {max(times):.2f} s)")
# Clients that ask for much and read nothing. Their answers are given up after 30 seconds.
memory = lambda: int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 >> 20
ids, lazy = json.dumps({"ids": [0] * 40000}).encode(), []
for _ in range(20):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    s.connect(("127.0.0.1", 8210))
    s.sendall(f"POST {B}/points HTTP/1.1\r\nhost: x\r\napi-key: {READ}\r\ncontent-type: application/json\r\ncontent-length: {len(ids)}\r\n\r\n".encode() + ids)
    lazy.append(s)
    time.sleep(0.2)
time.sleep(2)
held = memory()
assert held < 1300, f"memory {held} MB"
assert send("POST", B + "/points", {"ids": [0] * 40000}, key=READ)[0] == 429, "all the memory for answers is in use"
assert send("POST", B + "/points/scroll", {"limit": 10}, key=READ)[0] == 200, "small answers go on"
end = time.time() + 75
while send("POST", B + "/points", {"ids": [0] * 40000}, key=READ)[0] != 200:
    assert time.time() < end, "answers that nobody reads are kept"
    time.sleep(2)
[s.close() for s in lazy]
alive(f"answers that nobody reads ({held} MB)")
for what, body in {
    "very many prefetches": {"prefetch": [{"query": [1] * 8, "limit": 10000}] * 1000, "query": {"fusion": "rrf"}, "limit": 1},
    "the same example again and again": {"query": {"recommend": {"positive": [1] * 900000, "strategy": "best_score"}}, "limit": 1},
    "the same value in many spellings": {"filter": {"must": [{"has_id": [0]}]}, "limit": 1, "with_payload": ["t", "t[]"] + [f"t[{i}]" for i in range(300000)]},
    "a very long list in one condition": {"filter": {"must": [{"key": "a", "match": {"any": list(range(10**6, 10**6 + 900000))}}]}, "limit": 1},
    "a very long path": {"filter": {"must": [{"key": "a." * 3_000_000, "match": {"value": 1}}]}, "limit": 1},
    "the same vector again and again": {"query": [1] * 8, "limit": 10000, "with_vector": ["s"] * 900000},
}.items():
    status, r = send("POST", B + "/points/query", body, key=READ)
    assert status in (200, 400) or status == 408 and b"more than 30 seconds" in r, (what, status, r[:200])
    alive(what)
for path, body in (("/points/search/matrix/pairs", {"sample": 2000, "limit": 2000}), ("/facet", {"key": "a", "limit": 10**9}), ("/points/scroll", {"order_by": "a", "limit": 10**9, "with_vector": True})):
    status, r = send("POST", B + path, body, key=READ)
    assert status in (200, 400) or status == 408 and b"more than 30 seconds" in r, (path, status, r[:200])
    alive(path)
assert send("POST", B + "/points/query/groups", {"query": [1] * 8, "group_by": "t", "limit": 10, "group_size": 10**6}, key=READ)[0] == 200
begin = time.time()
# Nobody gets more time by asking for it.
status, r = send("POST", B + "/points/count?timeout=600", {"filter": {"must": [{"is_empty": {"key": "z.z.z.z.z.z.z.z"}}] * 150000}}, key=READ)
assert status == 408 and b"more than 30 seconds" in r and time.time() - begin < 45, (status, r[:200], time.time() - begin)
alive("a filter with very many conditions")
assert send("PUT", "/collections/half", {"vectors": {"size": 2, "distance": "Dot", "datatype": "float16"}})[0] == 200
assert send("PUT", "/collections/half/points?wait=true", {"points": [{"id": 1, "vector": [1e30, 1]}]})[0] == 400
for o in ({"k": -1}, {"b": 2}, {"avg_len": 0}, {"k": 1e300, "avg_len": 1e300, "b": 1}):
    v = {"s": {"text": "hello world", "model": "qdrant/bm25", "options": o}}
    assert send("PUT", B + "/points?wait=true", {"points": [{"id": 5, "vector": v}]})[0] == 400, o
alive("numbers that a backup could not hold")
assert send("PUT", B + "/index?wait=true", {"field_name": "..", "field_schema": "keyword"})[0] == 400

names = ["index.html", *(f"assets/{n}" for n in os.listdir("web/assets"))]
for name in names:
    for path, asked, packed in ((f"/dashboard/{name}", "br, gzip", not name.endswith(".woff2")), (f"/dashboard/{name}", "gzip;q=0", False), (f"/dashboard/{name}", "", False)):
        c = http.client.HTTPConnection("127.0.0.1", 8210, timeout=60)
        c.request("GET", path, headers={"accept-encoding": asked})
        r = c.getresponse()
        content = r.read()
        assert (r.getheader("content-encoding") == "gzip") == packed and r.getheader("vary") == "accept-encoding", (path, asked)
        assert (gzip.decompress(content) if packed else content) == open(f"web/{name}", "rb").read(), (path, asked)
c.request("GET", "/collections", headers={"accept-encoding": "gzip", "api-key": KEY})
assert c.getresponse().getheader("content-encoding") is None
c.close()
alive("compressed files of the dashboard")

# The dashboard: signing out, wrong passwords from elsewhere, and its cookie on gRPC.
page = {"x-grauri-page": "1"}


def sign_in(password, name="visitor", at="10.0.0.1"):
    c = http.client.HTTPConnection("127.0.0.1", 8210, timeout=60)
    c.request("POST", "/auth/login", json.dumps({"username": name, "password": password}), {**page, "content-type": "application/json", "x-forwarded-for": at})
    r = c.getresponse()
    r.read()
    return r.status, (r.getheader("set-cookie") or "").split(";")[0]


told = json.loads(send("POST", "/users", {"action": "create", "username": "visitor", "role": "admin"}, head=page)[1])["result"]["password"]
status, cookie = sign_in(told)
assert status == 200 and send("GET", "/auth/me", key=None, head={"cookie": cookie})[1].count(b"visitor")
assert grpc("/qdrant.Collections/List", head={"cookie": cookie})[0] in (200, 401) and b"budget" not in grpc("/qdrant.Collections/List", head={"cookie": cookie})[1]
send("POST", "/auth/logout", {}, key=None, head={**page, "cookie": cookie})
assert not send("GET", "/auth/me", key=None, head={"cookie": cookie})[1].count(b"visitor"), "a copy of the cookie still works"
for _ in range(11):
    last = sign_in("a wrong password", at="10.6.6.6")[0]
assert last == 401 and sign_in(told, at="10.6.6.6")[0] == 401 and sign_in(told)[0] == 200, "others were locked out"
alive("sign-in, signing out and the cookie")
# A name with an address in it counts for nobody else.
for _ in range(11):
    assert sign_in("a wrong password", name="visitor 10.8.8.8", at="10.9.9.9")[0] == 401
assert sign_in(told, at="10.8.8.8")[0] == 200, "locked by a name that nobody can have"
# Every sign-in is in the log, with the name, the address and the result, and without the password or the key.
key_in = lambda key: send("POST", "/auth/login", {"key": key}, key=None, head={**page, "x-forwarded-for": "10.5.5.5"})[0]
assert key_in(KEY) == 200 and key_in("a wrong key") == 401 and sign_in("x", name=KEY.upper(), at="10.5.5.5")[0] == 401 == sign_in("x", name="grk_0a0b_0c0d", at="10.5.5.5")[0] == sign_in("", name="Summer-Holiday-2026", at="10.5.5.5")[0]
log = open("/tmp/attack-8210.log").read()
lines = [l for l in log.splitlines() if l.startswith("sign-in ")]
for name, at, result in (('"visitor"', "10.0.0.1", "accepted"), ('"visitor"', "10.6.6.6", "refused"), ("an unknown name", "10.9.9.9", "refused"), ('"visitor"', "10.8.8.8", "accepted")):
    assert any(f"of {name} from {at} through 127.0.0.1: {result}" in l for l in lines), (name, at, result, lines[-3:])
assert [sum(f"{what} from 10.5.5.5 through 127.0.0.1: {result}" in l for l in lines[-5:]) for what, result in (("with the API key", "accepted"), ("with the API key", "refused"), ("of an unknown name", "refused"))] == [1, 1, 3], lines[-5:]
assert len(lines) == 31, len(lines)
# Also not if it was typed as the name.
assert not [x for x in (told, "a wrong password", KEY, "a wrong key", "0c0d", "Summer-Holiday-2026", "visitor 10.8.8.8") if x.lower() in log.lower()], "a password or a key in the log"
# Requests without a key and wrong passwords are counted.
value = lambda name: int(next(l.split()[1] for l in send("GET", "/metrics")[1].decode().splitlines() if l.startswith(name + " ")))
before = value("grauri_refused_requests_total"), value("grauri_wrong_passwords_total")
assert before[1] == 27, before
assert send("GET", "/collections", key="wrong")[0] == 401 == send("GET", "/collections", key=None)[0] and not grpc("/qdrant.Collections/List")[1]
assert sign_in("another wrong one", at="10.7.7.7")[0] == 401
assert (value("grauri_refused_requests_total"), value("grauri_wrong_passwords_total")) == (before[0] + 3, 28)
mine = {**page, "cookie": sign_in(told, at="10.7.7.7")[1]}
assert send("POST", "/auth/password", {"password": "not the right one", "new": "a long new password"}, key=None, head=mine)[0] == 400 and value("grauri_wrong_passwords_total") == 29
# Very many refused ones do not push the others out of the log. The number of what is left out follows.
for _ in range(300):
    assert sign_in("x", name="visitor 10.8.8.8", at="10.9.9.9")[0] == 401
assert sign_in(told, at="10.4.4.4")[0] == 200 and value("grauri_wrong_passwords_total") == 329
said = lambda what: [l for l in open("/tmp/attack-8210.log").read().splitlines() if l.startswith("sign-in") and what in l]
assert len(said("10.4.4.4 through 127.0.0.1: accepted")) == 1 and 27 < len(said(": refused")) <= 120, len(said(": refused"))
alive("names that nobody can have, the log of sign-ins and the counters")


# Only the health check itself needs no key, and nothing of a long one is read.
def health(path, body=b"\0" * 5, key=None, length=None):
    head = [f"POST {path} HTTP/1.1", "host: x", "connection: close", "content-type: application/grpc", "te: trailers", f"content-length: {length or len(body)}"] + ([f"api-key: {key}"] if key else [])
    s, answer = socket.create_connection(("127.0.0.1", 8211)), b""
    s.settimeout(8)
    s.sendall("\r\n".join(head + ["", ""]).encode() + body)
    try:
        while b"grpc-status" not in answer and (part := s.recv(4096)):
            answer += part
    except (TimeoutError, ConnectionResetError):
        pass
    s.close()
    return answer.lower()


for path in ("/x/HealthCheck", "/qdrant.Points/HealthCheck", "/qdrant.Qdrant/HealthCheck/", "//qdrant.Qdrant/HealthCheck"):
    assert b"grpc-status: 16" in health(path), f"{path} needs a key"
assert b"grpc-status: 16" not in health("/x/HealthCheck", key=READ)
fine = health("/qdrant.Qdrant/HealthCheck")
assert fine.startswith(b"http/1.1 200") and b"grauri" in fine and b"grpc-status: 16" not in fine, fine
assert b"grpc-status: 8" in health("/qdrant.Qdrant/HealthCheck", b"\0" + struct.pack(">I", 100) + b"x" * 100)
begin = time.time()
assert b"grpc-status: 8" in health("/qdrant.Qdrant/HealthCheck", b"", length=8 << 20) and time.time() - begin < 5, "a long health check was read"


def asked(path, message=b"", key=None):
    """The same through the official client, which sends no length."""
    with rpc.insecure_channel("127.0.0.1:8211") as c:
        try:
            return c.unary_unary(path)(message, timeout=8, metadata=[("api-key", key)] if key else None)
        except rpc.RpcError as e:
            return e.code().name


assert b"grauri" in asked("/qdrant.Qdrant/HealthCheck") and asked("/x/HealthCheck") == "UNAUTHENTICATED" and asked("/x/HealthCheck", key=READ) == "UNIMPLEMENTED"
assert asked("/qdrant.Qdrant/HealthCheck", b"x" * 100) == "RESOURCE_EXHAUSTED" == asked("/qdrant.Qdrant/HealthCheck", b"x" * 100, READ)
alive("the health check of gRPC")

# What one connection can make the server keep: a head of 64 KB and what the last read brings, and the streams and headers of HTTP/2.
long = token({"access": [{"collection": f"collection-{i}", "access": "r"} for i in range(700)]})
assert 40_000 < len(long) < 60_000 and send("GET", "/collections", key=long)[0] == 200, "a token for many collections"
assert send("GET", "/collections", key="a" * 300_000)[0] in (0, 431), "a head of 300 KB"
s, first = socket.create_connection(("127.0.0.1", 8211)), b""
s.settimeout(5)
s.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + b"\0\0\0\4\0\0\0\0\0")
size = lambda: int.from_bytes(first[:3], "big")
while len(first) < 9 + size():
    part = s.recv(4096)
    assert part, first
    first += part
settings = {struct.unpack(">HI", first[i:i + 6]) for i in range(9, 9 + size(), 6)}
assert first[3] == 4 and {(3, 200), (6, 16 << 10)} <= settings, settings
s.close()
alive("large heads and many streams")

# Two bytes in a message of gRPC can become a value of a hundred.
bomb = b"\n\6budget" + b"\x12\0" * 3_900_000
c = lambda path, body, key: send("POST", path, raw=b"\0" + struct.pack(">I", len(body)) + body, key=key, port=8211, head={"content-type": "application/grpc"})
assert not c("/qdrant.Points/Count", bomb, READ)[1]
together(6, lambda: c("/qdrant.Points/QueryBatch", bomb, READ))
used = int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 >> 20
assert used < 1200, f"memory {used} MB"
alive(f"values in gRPC ({used} MB)")

# A sender that stops in the middle does not hold its place for ever.
s = socket.create_connection(("127.0.0.1", 8210))
s.sendall(b"POST /auth/login HTTP/1.1\r\nhost: x\r\nx-grauri-page: 1\r\ncontent-length: 100\r\n\r\n{")
s.settimeout(25)
assert b"413" in s.recv(100)
alive("a sign-in that never ends")

# Snapshots of a deleted collection do not pass to those who may read a new one of that name.
old = {"vectors": {"kept": {"size": 2, "distance": "Dot"}, "gone": {"size": 2, "distance": "Dot"}}}
mine = token({"access": [{"collection": "again", "access": "rw"}]})
files = lambda key: [s["name"] for s in json.loads(send("GET", "/collections/again/snapshots", key=key)[1])["result"]]
secret = struct.pack("<2f", 0.123, 0.456)
assert send("PUT", "/collections/again", old)[0] == 200
assert send("PUT", "/collections/again/points?wait=true", {"points": [{"id": i, "vector": {"kept": [1, 2], "gone": [0.123, 0.456]}} for i in (1, 2)]})[0] == 200
first = json.loads(send("POST", "/collections/again/snapshots", key=mine)[1])["result"]["name"]
assert secret in send("GET", f"/collections/again/snapshots/{first}", key=mine)[1] and files(mine) == [first]
# Values of removed vectors are not in new snapshots.
assert send("DELETE", "/collections/again/vectors/gone?wait=true")[0] == 200
second = json.loads(send("POST", "/collections/again/snapshots", key=mine)[1])["result"]["name"]
content = send("GET", f"/collections/again/snapshots/{second}", key=mine)[1]
assert secret not in content and content.count(struct.pack("<2f", 1, 2)) == 2, "removed vectors in a snapshot"
assert upload("again2", content)[0] == 200 and json.loads(send("GET", "/collections/again2/points/1")[1])["result"]["vector"] == {"kept": [1, 2]}
gone = lambda key: [(s["collection"], s["name"]) for s in json.loads(send("GET", "/deleted/snapshots", key=key)[1])["result"]]
assert gone(KEY) == []
assert send("DELETE", "/collections/again")[0] == 200
assert send("GET", f"/collections/again/snapshots/{first}", key=mine)[0] == 404
for name in (".hidden.snapshot", "x.partial"):
    open(f"{data}/snapshots/again/{name}", "w").close()
os.mkdir(f"{data}/snapshots/.other")
open(f"{data}/snapshots/.other/x.snapshot", "w").close()
assert gone(KEY) == [("again", first), ("again", second)] == gone(READ), gone(KEY)
os.remove(f"{data}/snapshots/again/.hidden.snapshot")
code, told = send("GET", "/deleted/snapshots", key=mine)
assert code == 403 and b"again" not in told, "the names of deleted collections"
assert send("GET", "/deleted/snapshots", key=None)[0] == 401
assert send("PUT", "/collections/again", old)[0] == 200
third = json.loads(send("POST", "/collections/again/snapshots", key=mine)[1])["result"]["name"]
assert gone(KEY) == [] and send("GET", "/deleted/snapshots", key=mine)[0] == 403
assert files(mine) == [third] and files(KEY) == [first, second, third] == files(READ), (files(mine), files(KEY))
assert send("GET", f"/collections/again/snapshots/{first}", key=mine)[0] == 404 == send("DELETE", f"/collections/again/snapshots/{first}", key=mine)[0]
assert send("GET", f"/collections/again/snapshots/{third}", key=mine)[0] == 200 == send("GET", f"/collections/again/snapshots/{first}")[0]
assert send("PUT", "/collections/again/snapshots/recover", {"location": f"file:///data/snapshots/again/{first}"})[0] == 200, "still there for a restore"
back = json.loads(send("GET", "/collections/again/points/1")[1])["result"]["vector"]["gone"]
assert [round(x, 3) for x in back] == [0.123, 0.456]
alive("snapshots of deleted collections and removed vectors")

# Without a key, no page of another website may use gRPC either.
where = tempfile.mkdtemp()
q = start(8250, where, keys=False)
assert send("PUT", "/collections/keep", {"vectors": {"size": 2, "distance": "Dot"}}, key=None, port=8250)[0] == 200
for head in ({"origin": "http://evil.example"}, {"sec-fetch-site": "cross-site"}, {"content-type": "text/plain"}):
    grpc("/qdrant.Collections/Delete", b"\n\4keep", head, 8251)
    assert send("GET", "/collections/keep", key=None, port=8250)[0] == 200, head
assert send("GET", "/collections", key=None, port=8250, head={"host": "evil.example", "user-agent": "Mozilla/5.0"})[0] == 403
grpc("/qdrant.Collections/Delete", b"\n\4keep", None, 8251)
assert send("GET", "/collections/keep", key=None, port=8250)[0] == 404, "gRPC itself has to work"
q.kill()
print("attacks: websites on gRPC", flush=True)
end = time.time() + 70
while len(said(": refused")) + sum(int(l.split()[1]) for l in said(" more were refused")) != 328:
    assert time.time() < end, said(" more were refused")
    time.sleep(1)
print("attacks:", said(" more were refused"), flush=True)
p.kill()
print("attacks ok")
