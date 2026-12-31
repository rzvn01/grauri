#!/usr/bin/env python3
"""Users, sessions and API keys, on two instances. usage: accounts.py <grauri binary>"""
import atexit, http.client, json, os, requests, signal, subprocess, sys, tempfile, time, warnings
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")
binary, data, MAIN = sys.argv[1], tempfile.mkdtemp(), "the-main-api-key"
PORTS = (8310, 8320)


def start(port, data=data, log=None):
    env = {"GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_CACHE": f"/tmp/accounts-{port}",
           "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2", "GRAURI_API_KEY": MAIN}
    log = log or open(f"/tmp/accounts-{port}.log", "w")
    p = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
    atexit.register(p.kill)
    for _ in range(100):
        try:
            if send("GET", "/readyz", port=port)[0] == 200:
                return p
        except OSError:
            time.sleep(0.1)
    sys.exit("does not start")


def send(method, path, body=None, cookie=None, key=None, port=PORTS[0], page=True):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    head = {"content-type": "application/json", **({"x-grauri-page": "1"} if page else {}), **({"cookie": cookie} if cookie else {}), **({"api-key": key} if key else {})}
    c.request(method, path, None if body is None else json.dumps(body), head)
    r = c.getresponse()
    raw = r.read()
    try:
        v = json.loads(raw)
    except ValueError:
        v = raw
    return r.status, v.get("result", v) if isinstance(v, dict) else v, (r.headers.get("set-cookie") or "").split(";")[0]


def sign_in(user, password, port=PORTS[0]):
    code, _, cookie = send("POST", "/auth/login", {"username": user, "password": password}, port=port)
    return cookie if code == 200 else code


both = [start(p) for p in PORTS]
assert send("GET", "/auth/me")[1] == {"open": False, "user": None, "users": False, "company": None}
assert send("POST", "/auth/login", {"key": "wrong"})[0] == 401
code, _, root = send("POST", "/auth/login", {"key": MAIN})
assert code == 200 and send("GET", "/auth/me", cookie=root)[1]["user"]["role"] == "admin"
full = dict(cookie=root)
for c in ("a", "b"):
    assert send("PUT", f"/collections/{c}", {"vectors": {"size": 2, "distance": "Dot"}}, **full)[0] == 200
    send("PUT", f"/collections/{c}/points?wait=true", {"points": [{"id": 1, "vector": [1, 1]}]}, **full)
people = {}
for name, role, some in (("ana", "admin", None), ("ed", "editor", None), ("eda", "editor", ["a"]), ("ray", "reader", None), ("rae", "reader", ["a"])):
    # Every second change goes through the other instance.
    port = PORTS[len(people) % 2]
    code, told, _ = send("POST", "/users", {"action": "create", "username": name, "role": role, "collections": some}, port=port, **full)
    assert code == 200, told
    first = sign_in(name, told["password"], port)
    assert send("GET", "/collections", cookie=first)[0] == 403, "a temporary password must be replaced"
    code, _, cookie = send("POST", "/auth/password", {"password": told["password"], "new": f"long password of {name[::-1]}"}, cookie=first, port=port)
    assert code == 200, _
    time.sleep(0.2)
    assert send("GET", "/auth/me", cookie=first, port=PORTS[0])[1]["user"] is None, "the old session must end"
    people[name] = cookie
print("accounts: users on both instances", flush=True)

P, U = {"points": [{"id": 2, "vector": [1, 1]}]}, {"action": "update", "username": "ray", "role": "admin"}
#                                                               ana  ed   eda  ray  rae
rules = [("GET", "/collections/a", None,                         200, 200, 200, 200, 200), ("GET", "/collections/b", None,                         200, 200, 403, 200, 403),
         ("PUT", "/collections/a/points?wait=true", P,           200, 200, 200, 403, 403), ("PUT", "/collections/b/points?wait=true", P,           200, 200, 403, 403, 403),
         ("PUT", "/collections/n", {"vectors": {}},              200, 409, 403, 403, 403), ("DELETE", "/collections/none", None,                   200, 200, 403, 403, 403),
         ("GET", "/users", None,                                 200, 403, 403, 403, 403), ("POST", "/users", U,                                   200, 403, 403, 403, 403),
         ("GET", "/keys", None,                                  200, 403, 403, 403, 403), ("POST", "/keys", {"name": "x", "role": "reader"},      200, 403, 403, 403, 403),
         ("PATCH", "/keys/none", {"name": "x"},                  404, 403, 403, 403, 403), ("POST", "/backups/restore/preview", {},            400, 403, 403, 403, 403),
         ("DELETE", "/keys/none", None,                          404, 403, 403, 403, 403), ("PUT", "/snapshots/recover", {"location": "file:///x"}, 404, 403, 403, 403, 403),
         ("GET", "/snapshots", None,                             200, 200, 403, 200, 403), ("GET", "/info", None,                                  200, 200, 200, 200, 200),
         ("GET", "/deleted/snapshots", None,                     200, 200, 403, 200, 403), ("GET", "/snapshots/none.snapshot", None,               404, 404, 403, 404, 403),
         ("GET", "/cluster", None,                               200, 200, 200, 200, 200), ("GET", "/telemetry", None,                             200, 200, 200, 200, 200),
         ("GET", "/issues", None,                                200, 200, 200, 200, 200), ("GET", "/collections", None,                           200, 200, 200, 200, 200)]
for method, path, body, *codes in rules:
    for (name, cookie), want in zip(people.items(), codes):
        got = send(method, path, body, cookie=cookie)[0]
        assert got == want, (name, method, path, got, want)
        if path == "/users" and name == "ana" and body:
            send("POST", "/users", {**body, "role": "reader"}, **full)
assert [c["name"] for c in send("GET", "/collections", cookie=people["rae"])[1]["collections"]] == ["a"]
assert send("PUT", "/collections/a/points", P, cookie=people["ed"], page=False)[0] == 403, "a change without the header"
assert send("POST", "/auth/login", {"key": MAIN}, page=False)[0] == 404
print("accounts: every role may do what it should", flush=True)

for text in ("$2b$", MAIN, "pbkdf2", "hash", "password", "stamp"):
    assert text not in json.dumps([send("GET", "/users", **full)[1], send("GET", "/keys", **full)[1]]), text
half = people["rae"].split("=")[1]
for forged in (half[:-1] + ("0" if half[-1] != "0" else "1"), "", ".", half.split(".")[0], json.dumps({"user": "ana"}).encode().hex() + "." + "0" * 64):
    assert send("GET", "/collections", cookie="grauri=" + forged)[0] == 401, forged[:20]
send("POST", "/users", {"action": "update", "username": "rae", "disabled": True}, **full)
time.sleep(0.3)
assert all(send("GET", "/collections", cookie=people["rae"], port=p)[0] == 401 for p in PORTS), "disabled"
send("POST", "/users", {"action": "delete", "username": "eda"}, **full)
time.sleep(0.3)
assert all(send("GET", "/collections", cookie=people["eda"], port=p)[0] == 401 for p in PORTS), "deleted"
for i in range(10):
    assert sign_in("ed", f"wrong {i}") == 401
assert "15 minutes" in str(send("POST", "/auth/login", {"username": "ed", "password": "long password of de"})[1]), "locked"
assert send("GET", "/collections", cookie=people["ed"])[0] == 200, "a lock must not end the session"
print("accounts: forged, disabled, deleted and locked", flush=True)

keys = {}
for name, role, some in (("all", "reader", None), ("one", "editor", ["a"]), ("tool", "editor", None)):
    keys[name] = send("POST", "/keys", {"name": name, "role": role, "collections": some, "days": 1}, **full)[1]
time.sleep(0.3)
for port in PORTS:
    for grpc in (False, True):
        read, one = (QdrantClient(url=f"http://127.0.0.1:{port}", grpc_port=port + 1, prefer_grpc=grpc, api_key=keys[k]["key"], check_compatibility=False) for k in ("all", "one"))
        assert read.count("b").count and one.count("a").count
        one.upsert("a", [m.PointStruct(id=9, vector=[1, 1])], wait=True)
        for f in (lambda: read.upsert("a", [m.PointStruct(id=9, vector=[1, 1])]), lambda: one.count("b"), lambda: one.create_collection("c", vectors_config={})):
            try:
                f()
                raise SystemExit("a key can do too much")
            except Exception as e:
                assert (getattr(e, "status_code", None) or e.code().name) in (403, "PERMISSION_DENIED"), e
assert send("GET", "/users", key=keys["all"]["key"])[0] == 403
assert send("DELETE", "/keys/" + keys["all"]["id"], **full)[0] == 200
time.sleep(0.3)
assert all(send("GET", "/collections", key=keys["all"]["key"], port=p)[0] == 401 for p in PORTS), "deleted key"
print("accounts: API keys over REST and gRPC", flush=True)

both[0].send_signal(signal.SIGKILL)
both[0].wait()
for _ in range(100):
    if send("PUT", "/collections/after", {"vectors": {}}, cookie=people["ana"], port=PORTS[1])[0] in (200, 409):
        break
    time.sleep(0.2)
else:
    sys.exit("no takeover")
assert send("GET", "/users", cookie=people["ana"], port=PORTS[1])[0] == 200 and isinstance(sign_in("ray", "long password of yar", PORTS[1]), str)
name = send("POST", "/snapshots", cookie=people["ana"], port=PORTS[1])
assert name[0] == 200, name
snapshot = {"location": f"https://me:top-secret@example.com/{name[1]['name']}"}
assert send("PUT", "/collections/a/snapshots/recover", snapshot, cookie=people["ana"], port=PORTS[1])[0] == 400
assert send("DELETE", "/collections/after", cookie=people["ana"], port=PORTS[1])[1] is True
assert QdrantClient(url=f"http://127.0.0.1:{PORTS[1]}", grpc_port=PORTS[1] + 1, prefer_grpc=True, api_key=keys["tool"]["key"], check_compatibility=False).delete_collection("b")
base, head = f"http://127.0.0.1:{PORTS[1]}/collections", {"cookie": people["ana"], "x-grauri-page": "1"}
file = requests.get(f"{base}/a/snapshots/{requests.post(base + '/a/snapshots', headers=head).json()['result']['name']}", headers=head).content
assert requests.post(base + "/up/snapshots/upload", files={"snapshot": ("x", file)}, headers=head).status_code == 200
assert send("GET", "/collections/up", cookie=people["ana"], port=PORTS[1])[1]["points_count"] == send("GET", "/collections/a", cookie=people["ana"], port=PORTS[1])[1]["points_count"] > 0
log = "".join(open(f"/tmp/accounts-{p}.log").read() for p in PORTS)
for line in ('API key: asked to delete the user "eda"', 'API key: asked to delete the key "all"', 'user "ana": asked to delete the collection "after"', 'key "tool": asked to delete the collection "b"', 'user "ana": asked to restore the collection "a" from a snapshot', 'user "ana": asked to restore the collection "up" from a snapshot'):
    assert log.count(line + "\n") == 1, line
for text in (MAIN, "grk_", "top-secret", *(k[part] for k in keys.values() for part in ("id", "key"))):
    assert text not in log, "the log shows a key or a password"
print("accounts: the log names who deletes and restores", flush=True)
p = start(8330, tempfile.mkdtemp(), subprocess.PIPE)
assert any(b"leading" in line for line in p.stdout), "does not lead"
assert send("PUT", "/collections/a", {"vectors": {}}, key=MAIN, port=8330)[0] == 200
p.stdout.close()
assert send("DELETE", "/collections/a", key=MAIN, port=8330)[:2] == (200, True), "nothing can be deleted when nobody reads the log"
assert send("GET", "/collections", key=MAIN, port=8330)[1]["collections"] == []
p.kill()
print("accounts: a log that cannot be written stops nothing", flush=True)
assert send("POST", "/auth/logout", {}, cookie=people["ana"], port=PORTS[1])[2] == "grauri="
# Each sign-in is in the log of the instance that leads, once and with an address, also if it came through the other one.
text = "".join(open(f"/tmp/accounts-{p}.log").read() for p in PORTS)
for name in ("ana", "ed", "eda", "ray", "rae"):
    assert text.count(f'sign-in of "{name}" from 127.0.0.1: accepted') == (2 if name == "ray" else 1), (name, text[-2000:])
assert text.count('sign-in of "ed" from 127.0.0.1: refused') == 11 and text.count("sign-in with the API key from 127.0.0.1: ") == 2, text[-2000:]
assert not [x for x in ("long password of", "wrong 1", MAIN, "grk_") if x in text], "a password or a key in the log"
print("accounts ok", flush=True)
both[1].kill()
