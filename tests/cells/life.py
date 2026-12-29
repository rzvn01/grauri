#!/usr/bin/env python3
"""What can go wrong around cells: wrong lists, a setting that takes long or is interrupted, a new
certificate, and a backup that is restored into new servers.
usage: life.py <grauri binary> [part ...]

Needs openssl for the certificate, and for the backup an S3 server: S3, S3_KEY, S3_SECRET and S3_CA."""
import atexit, http.client, json, os, shutil, signal, ssl, subprocess, sys, tempfile, threading, time

BIN, KEY, BASE = sys.argv[1], "the-key-of-all-cells", int(os.environ.get("PORT", 7500))
ROOT, procs = tempfile.mkdtemp(prefix="cells-life-"), {}
OPEN = ssl._create_unverified_context()


def start(name, port, tls=False, wait=True, **env):
    env = {"GRAURI_DATA": f"{ROOT}/{name}", "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_API_KEY": KEY, "GRAURI_ORPHAN_SECONDS": "4", "PATH": os.environ["PATH"], **env}
    if tls:
        env |= {"GRAURI_TLS_CERT": f"{ROOT}/cert.pem", "GRAURI_TLS_KEY": f"{ROOT}/key.pem"}
    procs[name] = subprocess.Popen([BIN], env=env, stdout=open(f"{ROOT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
    end = time.time() + 20
    while wait:
        try:
            if ask(port, "GET", "/readyz", tls=tls)[0] == 200:
                return
        except OSError:
            assert time.time() < end and procs[name].poll() is None, open(f"{ROOT}/{name}.log").read()[-600:]
        time.sleep(0.05)


def stop(*names):
    for n in names or list(procs):
        p = procs.pop(n)
        p.send_signal(signal.SIGTERM)
        p.wait(20)


def ask(port, method, path, body=None, tls=False, timeout=60):
    c = http.client.HTTPSConnection("127.0.0.1", port, timeout=timeout, context=OPEN) if tls else http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", "api-key": KEY})
        r = c.getresponse()
        raw = r.read()
    except http.client.HTTPException as e:
        raise OSError(repr(e))
    finally:
        c.close()
    try:
        return r.status, json.loads(raw)
    except ValueError:
        return r.status, raw.decode()


def ok(*a, **k):
    status, body = ask(*a, **k)
    assert status == 200, (a[1:3], status, body)
    return body["result"]


def fill(port, name="f", n=300, tls=False):
    ok(port, "PUT", f"/collections/{name}", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 3}, tls=tls)
    ok(port, "PUT", f"/collections/{name}/points?wait=true", {"points": [{"id": i, "vector": [i, 1], "payload": {"n": i}} for i in range(n)]}, tls=tls)


def count(port, name="f", tls=False):
    return ok(port, "POST", f"/collections/{name}/points/count", {}, tls=tls)["count"]


def parts(port):
    text = ask(port, "GET", "/metrics")[1]
    return int(text.split("\ngrauri_parts ")[1].split()[0])


A, B, D = BASE, BASE + 10, BASE + 20
OTHERS = f"127.0.0.1:{B},127.0.0.1:{D}"


def lists():
    """A wrong list is refused, and nothing is ever deleted because of it."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    fill(A)
    stop("a")
    for wrong in (f"127.0.0.1:{D},127.0.0.1:{B}", f"127.0.0.1:{A},{OTHERS}", f"127.0.0.1:{B},127.0.0.1:{B}", f"127.0.0.1:{D}"):
        start("a", A, GRAURI_CELLS=wrong)
        # Longer than parts without a collection stay.
        time.sleep(14)
        assert [parts(p) for p in (A, B, D)] == [1, 1, 1], (wrong, [parts(p) for p in (A, B, D)])
        status, body = ask(A, "PUT", "/collections/g", {"vectors": {}, "shard_number": 3})
        assert status != 200, f"with the list {wrong}, a collection can be made: {body}"
        stop("a")
        print("lists: refused, and nothing is gone:", wrong.replace(str(A), "front").replace(str(B), "1").replace(str(D), "2"), flush=True)
    # A cell that believes to be a front as well.
    stop("b")
    start("b", B, GRAURI_CELLS=f"127.0.0.1:{A},127.0.0.1:{D}"), start("a", A, GRAURI_CELLS=OTHERS)
    time.sleep(14)
    assert count(A) == 300 and [parts(p) for p in (A, B, D)] == [1, 1, 1]
    ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [1, 1]} for i in range(300, 330)]})
    assert count(A) == 330
    stop()
    print("lists: a cell with a list of its own does no harm", flush=True)


def slow():
    """A change of settings can take longer than any other request. Changes of the same collection
    wait for it, as always, and those of others go on."""
    start("b", B, GRAURI_SLOW_SETTINGS_MS="40000"), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    fill(A), fill(A, "g")
    longest, end = {"f": 0, "g": 0}, threading.Event()

    def write(name):
        n = 1000
        while not end.is_set():
            n += 1
            begin = time.time()
            ok(A, "PUT", f"/collections/{name}/points?wait=true", {"points": [{"id": n * 10 + i, "vector": [1, 1], "payload": {"n": 1}} for i in range(6)]}, timeout=200)
            longest[name] = max(longest[name], time.time() - begin)
    all = [threading.Thread(target=write, args=(n,)) for n in longest]
    [t.start() for t in all]
    begin = time.time()
    ok(A, "PUT", "/collections/f/index?wait=true", {"field_name": "n", "field_schema": "integer"}, timeout=200)
    took = time.time() - begin
    # A collection that is deleted meanwhile holds up nobody either.
    fill(A, "h")
    late = threading.Thread(target=ask, args=(A, "PUT", "/collections/h/index?wait=true", {"field_name": "n", "field_schema": "integer"}), kwargs={"timeout": 200})
    late.start()
    time.sleep(2)
    longest["g"] = 0
    begin = time.time()
    ok(A, "DELETE", "/collections/h", timeout=100)
    assert time.time() - begin < 15, f"deleting took {time.time() - begin:.1f} s"
    time.sleep(35)
    assert longest["g"] < 6, longest
    end.set(), [t.join() for t in all], late.join()
    time.sleep(12)
    end = time.time() + 40
    while parts(B) != 2:
        assert time.time() < end, f"{parts(B)} parts are left"
        time.sleep(1)
    assert took > 39 and "n" in ok(A, "GET", "/collections/f")["payload_schema"]
    assert longest["g"] < 6 and longest["f"] > 30, f"writes waited {longest}"
    stop()
    print(f"slow: an index after {took:.0f} s, the longest write to another collection meanwhile took {longest['g']:.1f} s", flush=True)


def interrupted():
    """A change of settings that reaches only some cells is taken back or finished everywhere."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    fill(A), ok(A, "PUT", "/collections/two", {"vectors": {"x": {"size": 2, "distance": "Dot"}, "y": {"size": 2, "distance": "Dot"}}, "shard_number": 3})
    ok(A, "PUT", "/collections/two/points?wait=true", {"points": [{"id": i, "vector": {"x": [i, 1], "y": [1, i]}} for i in range(60)]})
    before = {n: ok(A, "GET", f"/collections/{n}")["config"] for n in ("f", "two")}
    stop("b")
    for method, path, body in (("PATCH", "/collections/f", {"hnsw_config": {"m": 24}, "quantization_config": {"scalar": {"type": "int8"}}}), ("PUT", "/collections/f/index?wait=true", {"field_name": "n", "field_schema": "integer"}),
                               ("PUT", "/collections/two/vectors/z", {"dense": {"size": 2, "distance": "Dot"}}), ("DELETE", "/collections/two/vectors/y", None)):
        status, answer = ask(A, method, path, body, timeout=100)
        assert status != 200, (method, path, answer)
    start("b", B)
    time.sleep(14)
    log = open(f"{ROOT}/a.log").read()
    assert "brought up to date" not in log, log[-500:]
    after = {n: ok(A, "GET", f"/collections/{n}")["config"] for n in ("f", "two")}
    assert after["f"] == before["f"] and list(after["two"]["params"]["vectors"]) == ["x"], after
    # The parts must agree with that: names that are gone can be made again and are empty.
    ok(A, "PUT", "/collections/two/vectors/y", {"dense": {"size": 2, "distance": "Dot"}})
    assert not ok(A, "POST", "/collections/two/points/query", {"query": [1, 1], "using": "y", "limit": 99})["points"], "old vectors are back"
    ok(A, "PATCH", "/collections/f", {"hnsw_config": {"m": 24}}), ok(A, "PUT", "/collections/f/index?wait=true", {"field_name": "n", "field_schema": "integer"})
    assert count(A) == 300 and len(ok(A, "POST", "/collections/f/points/query", {"query": [1, 1], "limit": 999})["points"]) == 300
    # What a cell says about itself.
    stop("a")
    start("a", A, GRAURI_CELLS=OTHERS)
    time.sleep(12)
    log = open(f"{ROOT}/a.log").read()
    assert "brought up to date" not in log and count(A, "two") == 60, log[-500:]
    stop()
    print("interrupted: all parts agree again", flush=True)


def certificate():
    def new():
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=x", "-keyout", f"{ROOT}/k", "-out", f"{ROOT}/c"], check=True, stderr=subprocess.DEVNULL)
        os.replace(f"{ROOT}/k", f"{ROOT}/key.pem"), os.replace(f"{ROOT}/c", f"{ROOT}/cert.pem")
    new()
    start("b", B, tls=True), start("d", D, tls=True), start("a", A, tls=True, GRAURI_CELLS=OTHERS)
    fill(A, tls=True)
    time.sleep(1.2)
    new()
    end = time.time() + 150
    while any("certificate reloaded" not in open(f"{ROOT}/{n}.log").read() for n in "abd"):
        assert time.time() < end, "the certificate is not read again"
        time.sleep(1)
    # Connections that are not used end after 20 seconds, so new ones are needed.
    time.sleep(22)
    assert count(A, tls=True) == 300
    stop()
    print("certificate: cells are reached with the new one", flush=True)


def backup():
    s3 = os.environ["S3"]  # https://address/bucket
    env = lambda n: {"GRAURI_BACKUP_URL": f"{s3}/cells-{os.getpid()}-{n}", "GRAURI_BACKUP_ACCESS_KEY": os.environ["S3_KEY"], "GRAURI_BACKUP_SECRET_KEY": os.environ["S3_SECRET"], **({"GRAURI_BACKUP_CA": os.environ["S3_CA"]} if "S3_CA" in os.environ else {})}
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    fill(A)
    ok(A, "PUT", "/collections/one", {"vectors": {}})
    ok(A, "PUT", "/collections/one/points?wait=true", {"points": [{"id": 1, "vector": {}}]})
    before = ok(A, "POST", "/collections/f/points/scroll", {"limit": 1000, "with_vector": True})
    [ok(p, "POST", "/backups") for p in (A, B, D)]
    stop()
    for n in "abd":
        os.rename(f"{ROOT}/{n}", f"{ROOT}/old-{n}")
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    status, body = ask(A, "POST", "/backups/restore", {"backup": "latest", "collection": "f"})
    assert status == 400 and "cells" in str(body), (status, body)
    print("backup: restored", [ok(p, "POST", "/backups/restore", {"backup": "latest"}) for p in (A, B, D)], flush=True)
    time.sleep(12)
    assert ok(A, "POST", "/collections/f/points/scroll", {"limit": 1000, "with_vector": True}) == before
    ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [1, 1]} for i in range(300, 330)]})
    assert count(A) == 330 and count(A, "one") == 1
    status, body = ask(A, "POST", "/collections/f/snapshots")
    assert status == 400 and "cells" in str(body), (status, body)
    stop()
    print("backup: the same points from new servers", flush=True)


@atexit.register
def clean():
    [p.kill() for p in procs.values()]


for part in sys.argv[2:] or ["lists", "slow", "interrupted", "certificate"]:
    globals()[part]()
    for n in ("a", "b", "d"):
        if os.path.exists(f"{ROOT}/{n}"):
            os.rename(f"{ROOT}/{n}", f"{ROOT}/{part}-{n}")
        if os.path.exists(f"{ROOT}/{n}.log"):
            os.rename(f"{ROOT}/{n}.log", f"{ROOT}/{part}-{n}.log")
shutil.rmtree(ROOT, ignore_errors=True)
print("life ok")
