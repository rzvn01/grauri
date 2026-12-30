#!/usr/bin/env python3
"""Signing in with an account of the company, on two instances, with a provider that also cheats.
usage: company.py <grauri binary>"""
import base64, hashlib, http.client, http.server, json, os, signal, subprocess, sys, tempfile, threading, time
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

binary, data, MAIN = sys.argv[1], tempfile.mkdtemp(), "the-main-api-key"
PORTS, IDP = (8330, 8340), 8350
ISSUER = f"http://127.0.0.1:{IDP}/realm"
SECRET = "s3cret:with/odd &signs"
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
number = lambda n: b64(n.to_bytes((n.bit_length() + 7) // 8, "big"))
keys = {k: rsa.generate_private_key(public_exponent=65537, key_size=2048) for k in ("one", "two", "foreign")}
# What the provider does. `person` signs in, `change` spoils the token.
state = {"published": ["one"], "signs": ("one", "one"), "person": {}, "change": {}, "codes": {}, "asked": [], "down": False}


def token(claims):
    key, name = state["signs"]
    text = b64(json.dumps({"alg": "RS256", "kid": name}).encode()) + "." + b64(json.dumps(claims).encode())
    return text + "." + b64(keys[key].sign(text.encode(), padding.PKCS1v15(), hashes.SHA256()))


class Provider(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def say(self, code, v):
        body = json.dumps(v).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        state["asked"].append(self.path)
        if state["down"]:
            return self.say(503, {})
        if self.path == "/realm/.well-known/openid-configuration":
            at = lambda p: f"{ISSUER}/{p}"
            return self.say(200, {"issuer": ISSUER, "authorization_endpoint": at("auth"), "token_endpoint": at("token"), "jwks_uri": at("keys"),
                                  "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"]})
        if self.path == "/realm/keys":
            all = [(k, keys[k].public_key().public_numbers()) for k in state["published"]]
            return self.say(200, {"keys": [{"kty": "RSA", "use": "sig", "alg": "RS256", "kid": k, "n": number(p.n), "e": number(p.e)} for k, p in all]})
        self.say(404, {})

    def do_POST(self):
        form = {k: v[0] for k, v in parse_qs(self.rfile.read(int(self.headers["content-length"])).decode()).items()}
        given = base64.b64decode(self.headers.get("authorization", "")[6:]).decode()
        known = state["codes"].pop(form.get("code"), None)
        challenge = b64(hashlib.sha256(form.get("code_verifier", "").encode()).digest())
        right = given == quote("grauri", safe="") + ":" + quote(SECRET, safe="") and known and known["code_challenge"] == challenge and known["redirect_uri"] == form["redirect_uri"]
        if not right:
            return self.say(400, {"error": "invalid_grant"})
        now = int(time.time())
        claims = {"iss": ISSUER, "aud": "grauri", "iat": now, "exp": now + 300, "nonce": known["nonce"], **state["person"], **state["change"]}
        self.say(200, {"access_token": "x", "token_type": "Bearer", "id_token": token({k: v for k, v in claims.items() if v is not None})})


server = http.server.ThreadingHTTPServer(("127.0.0.1", IDP), Provider)
threading.Thread(target=server.serve_forever, daemon=True).start()


def environment(port, **more):
    return {"GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_CACHE": f"/tmp/company-{port}",
            "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2", "GRAURI_API_KEY": MAIN,
            "GRAURI_OIDC_ISSUER": ISSUER, "GRAURI_OIDC_CLIENT_ID": "grauri", "GRAURI_OIDC_CLIENT_SECRET": SECRET, "GRAURI_OIDC_URL": f"http://127.0.0.1:{PORTS[0]}",
            "GRAURI_OIDC_LABEL": "Example account", "GRAURI_OIDC_GROUPS": "realm.groups",
            "GRAURI_OIDC_ROLES": json.dumps({"bosses": "admin", "team": {"role": "reader", "collections": ["a"]}, "makers": {"role": "editor", "collections": ["b"]}}), **more}


def start(port):
    p = subprocess.Popen([binary], env=environment(port), stdout=subprocess.DEVNULL, stderr=open(f"/tmp/company-{port}.log", "w"))
    for _ in range(100):
        try:
            if send("GET", "/readyz", port=port)[0] == 200:
                return p
        except OSError:
            time.sleep(0.1)
    sys.exit("does not start")


def send(method, path, body=None, cookie=None, key=None, port=PORTS[0]):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
    head = {"content-type": "application/json", "x-grauri-page": "1", **({"cookie": cookie} if cookie else {}), **({"api-key": key} if key else {})}
    c.request(method, path, None if body is None else json.dumps(body), head)
    r = c.getresponse()
    raw = r.read()
    try:
        v = json.loads(raw)
        v = v.get("result", v)
    except ValueError:
        v = raw
    return r.status, v, r.headers


def begin(port=PORTS[0]):
    """The way to the provider. Gives what it asks for and the cookie of the browser."""
    code, _, head = send("GET", "/auth/company", port=port)
    assert code == 303, (code, _)
    to = urlsplit(head["location"])
    ask = {k: v[0] for k, v in parse_qs(to.query).items()}
    cookie = head["set-cookie"] or ""
    return to, ask, cookie


def back(ask, cookie, port=PORTS[0], **change):
    """The way back. Gives the word for the page, or the session."""
    code = os.urandom(8).hex()
    state["codes"][code] = ask
    args = {"code": code, "state": ask["state"], **change}
    status, _, head = send("GET", "/auth/company/callback?" + urlencode(args), cookie=cookie.split(";")[0], port=port)
    assert status == 303, (status, _)
    query = parse_qs(urlsplit(head["location"]).query)
    session = [c for c in head.get_all("set-cookie") if c.startswith("grauri=")]
    assert (head["location"] == f"http://127.0.0.1:{PORTS[0]}/dashboard/") == bool(session), head["location"]
    return (session[0].split(";")[0], session[0]) if session else query["signin"][0]


def enter(port=PORTS[0], person=None, change=None, **args):
    state["person"], state["change"] = person or state["person"], change or {}
    _, ask, cookie = begin(port)
    return back(ask, cookie, port, **args)


def person(subject, name, *groups):
    return {"sub": subject, "preferred_username": name, "name": name.title(), "realm": {"groups": list(groups)}}


both = [start(p) for p in PORTS]
try:
    main = dict(key=MAIN)
    for c in "ab":
        assert send("PUT", f"/collections/{c}", {"vectors": {"size": 2, "distance": "Dot"}}, **main)[0] == 200
    assert send("GET", "/auth/me")[1]["company"] == "Example account"
    code, told, _ = send("POST", "/users", {"action": "create", "username": "root", "role": "admin"}, **main)
    assert code == 200

    to, ask, cookie = begin()
    assert f"{to.scheme}://{to.netloc}{to.path}" == ISSUER + "/auth" and ask["code_challenge_method"] == "S256" and ask["scope"] == "openid profile email", ask
    assert "HttpOnly" in cookie and "SameSite=Lax" in cookie and SECRET not in str(ask), cookie

    # The rights of the groups, through both instances.
    for port in PORTS:
        session, whole = enter(port, person("1", "ray", "team", "other"))
        assert "HttpOnly" in whole and "SameSite=Strict" in whole
        time.sleep(0.3)
        for p in PORTS:
            me = send("GET", "/auth/me", cookie=session, port=p)[1]["user"]
            assert (me["username"], me["role"], me["collections"], me["company"]) == ("ray", "reader", ["a"], True), me
            assert send("GET", "/collections/a", cookie=session, port=p)[0] == 200 and send("GET", "/collections/b", cookie=session, port=p)[0] == 403
            assert send("DELETE", "/collections/a", cookie=session, port=p)[0] == 403 and send("GET", "/users", cookie=session, port=p)[0] == 403
    # New groups count from the next sign-in on, for all sessions.
    enter(person=person("1", "ray", "makers"))
    assert send("GET", "/collections/a", cookie=session)[0] == 403 and send("GET", "/collections/b", cookie=session)[0] == 200
    boss, _ = enter(person=person("2", "bo", "team", "bosses"))
    listed = {u["username"]: u for u in send("GET", "/users", cookie=boss)[1]["users"]}
    assert listed["ray"]["company"] and not listed["root"]["company"] and listed["ray"]["role"] == "editor", listed
    print("company: groups give the rights", flush=True)

    # Nobody gets in who should not.
    good = person("3", "eve", "bosses")
    cheats = [
        ("another issuer", {"iss": "http://127.0.0.1:1/realm"}, "refused"), ("another application", {"aud": "other"}, "refused"),
        ("also for another application", {"aud": ["grauri", "other"]}, "refused"), ("expired", {"exp": int(time.time()) - 600}, "refused"),
        ("another sign-in", {"nonce": "x"}, "refused"), ("no nonce", {"nonce": None}, "refused"), ("no subject", {"sub": None}, "refused"),
        ("no groups", {"realm": None}, "group"), ("the name of a local administrator", {"preferred_username": "root"}, "taken"),
        ("the name of somebody else of the company", {"preferred_username": "Bo"}, "taken"),
    ]
    for what, change, word in cheats:
        assert enter(person=good, change=change) == word, what
    assert "eve" not in {u["username"] for u in send("GET", "/users", cookie=boss)[1]["users"]}
    state["signs"] = ("foreign", "one")
    assert enter(person=good) == "refused", "a wrong signature"
    state["signs"] = ("one", "one")
    # Without the cookie of the same browser, with the one of another, with a used code, with an error.
    _, ask, cookie = begin()
    _, other, cookie2 = begin()
    assert back(ask, "") == "expired" and back(ask, cookie2) == "expired" and back({**ask, "state": ""}, cookie) == "expired"
    assert back(ask, "grauri-signin=" + session.split("=")[1]) == "expired", "a session is no sign-in"
    assert back(ask, cookie, error="access_denied") == "refused" and back(ask, cookie, iss="http://x") == "refused"
    assert back({**ask, "code_challenge": "x"}, cookie) == "refused", "the verifier"
    assert back(ask, cookie, code="never-given") == "refused"
    assert send("GET", "/auth/me", cookie="grauri=" + cookie.split(";")[0].split("=", 1)[1])[1]["user"] is None, "a sign-in is no session"
    assert send("POST", "/auth/login", {"username": "ray", "password": ""})[0] == 401
    print("company: nobody else gets in", flush=True)

    # An administrator can close an account, but not change what comes from the company.
    for ask in ({"action": "reset", "username": "ray"}, {"action": "update", "username": "ray", "role": "admin"}):
        assert send("POST", "/users", ask, cookie=boss)[0] == 400, ask
    assert send("POST", "/users", {"action": "update", "username": "ray", "disabled": True}, cookie=boss)[0] == 200
    assert send("GET", "/auth/me", cookie=session)[1]["user"] is None and enter(person=person("1", "ray", "bosses")) == "disabled"
    # Out of all groups: the next try ends the open sessions too.
    assert enter(person=person("2", "bo")) == "group" and send("GET", "/auth/me", cookie=boss)[1]["user"] is None

    # New keys at the provider. A key that nobody knows cannot make this ask again and again.
    state["published"], state["signs"] = ["two"], ("two", "two")
    time.sleep(31)
    assert isinstance(enter(person=good), tuple), "a new key of the provider"
    state["asked"].clear()
    state["signs"] = ("foreign", "unknown")
    assert [enter(person=good) for _ in range(5)] == ["refused"] * 5 and state["asked"].count("/realm/keys") <= 1, state["asked"]
    state["signs"] = ("two", "two")

    # Signing in goes on after the leader has gone.
    leader = next(i for i, p in enumerate(PORTS) if send("GET", "/info", port=p, **main)[1]["leader"])
    both[leader].send_signal(signal.SIGKILL)
    both[leader].wait()
    left = PORTS[1 - leader]
    time.sleep(3)
    assert isinstance(enter(left, person("4", "late", "team")), tuple)
    text = "".join(open(f"/tmp/company-{p}.log").read() for p in PORTS)
    assert "none of the groups has a role here" in text and SECRET not in text and "panic" not in text, text[-2000:]
    accepted = {n: text.count(f'sign-in of "{n}" with the company account from 127.0.0.1: accepted') for n in ("ray", "bo", "eve", "late", "root")}
    assert accepted == {"ray": 3, "bo": 1, "eve": 1, "late": 1, "root": 0} and "sign-in with the company account from 127.0.0.1: refused. root: " in text, (accepted, text[-2000:])
    print("company: new keys, and another leader", flush=True)

    # A provider that is away: a word for the page, and not one question for each visitor.
    [p.kill() for p in both], [p.wait() for p in both]
    state["down"] = True
    both[0] = start(PORTS[0])
    state["asked"].clear()
    words = [parse_qs(urlsplit(send("GET", "/auth/company")[2]["location"]).query)["signin"][0] for _ in range(5)]
    assert words == ["unreachable"] * 5 and len(state["asked"]) == 1, (words, state["asked"])
    both[0].kill(), both[0].wait()

    # Wrong settings stop the start, with a reason.
    for change, reason in [({"GRAURI_OIDC_ROLES": "{}"}, "GRAURI_OIDC_ROLES"), ({"GRAURI_OIDC_ISSUER": "http://example.org"}, "https://"), ({"GRAURI_OIDC_URL": ""}, "GRAURI_OIDC_URL"),
                           ({"GRAURI_API_KEY": ""}, "GRAURI_API_KEY"), ({"GRAURI_OIDC_SCOPES": "email"}, "openid"), ({"GRAURI_OIDC_PROXY": "x"}, "proxy")]:
        env = {k: v for k, v in environment(PORTS[0], **change).items() if v or k == "GRAURI_API_KEY"}
        done = subprocess.run([binary], env=env, capture_output=True, text=True, timeout=20)
        assert done.returncode == 2 and reason in done.stderr, (change, done)
    print("company ok")
finally:
    [p.kill() for p in both]
