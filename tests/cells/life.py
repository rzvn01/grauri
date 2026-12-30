#!/usr/bin/env python3
"""What can go wrong around cells: wrong lists, a setting that takes long or is interrupted, a new
certificate, and backups that are restored into new servers.
usage: life.py <grauri binary> [part ...]

Needs openssl for the certificate. The parts backup, moment, separate, away and refused need an S3 server:
S3, S3_KEY, S3_SECRET and S3_CA. The part separate shows what happens without sets, so it has to fail."""
import atexit, http.client, json, os, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time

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


def stored(part, name):
    s3 = os.environ["S3"]  # https://address/bucket
    return {"GRAURI_BACKUP_URL": f"{s3}/{part}-{os.getpid()}-{name}", "GRAURI_BACKUP_ACCESS_KEY": os.environ["S3_KEY"], "GRAURI_BACKUP_SECRET_KEY": os.environ["S3_SECRET"], **({"GRAURI_BACKUP_CA": os.environ["S3_CA"]} if "S3_CA" in os.environ else {})}


def backup():
    env = lambda n: stored("cells", n)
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


def make(port):
    """A backup now. The first one after the start can be running."""
    while (r := ask(port, "POST", "/backups"))[0] == 409:
        time.sleep(0.05)
    assert r[0] == 200, r
    return r[1]["result"]


def broken(port):
    """Whether a backup got no answer."""
    try:
        return ask(port, "POST", "/backups") is None
    except OSError:
        return True


def one_moment(part, back):
    """Writers go on while the backups are made. Afterwards every batch, of which each cell has some
    points, must be there as a whole or not at all, and all of those from before the backup."""
    env = lambda n: stored(part, n)
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    ok(A, "PUT", "/collections/f", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 3})
    numbers, done, end, size = iter(range(10**9)), set(), threading.Event(), 12

    def write():
        while not end.is_set():
            n = next(numbers)
            ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": n * size + i, "vector": [n, i], "payload": {"batch": n}} for i in range(size)]})
            done.add(n)
    all = [threading.Thread(target=write) for _ in range(4)]
    [t.start() for t in all]
    time.sleep(3)
    before = set(done)
    begin = time.time()
    ask_for = back()
    took, during = time.time() - begin, len(done) - len(before)
    time.sleep(0.5)
    end.set(), [t.join() for t in all]
    total = len(done)
    assert during > 0 and total > len(before) + during, "nothing was written during the backups or after them"
    stop()
    for n in "abd":
        os.rename(f"{ROOT}/{n}", f"{ROOT}/old-{part}-{n}")
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    [ok(p, "POST", "/backups/restore", ask_for) for p in (A, B, D)]
    time.sleep(12)
    found, offset = {}, None
    while True:
        page = ok(A, "POST", "/collections/f/points/scroll", {"limit": 5000, "offset": offset})
        for p in page["points"]:
            found.setdefault(p["payload"]["batch"], []).append(p["id"])
        offset = page["next_page_offset"]
        if offset is None:
            break
    stop()
    torn = {n: len(ids) for n, ids in found.items() if len(ids) != size}
    print(f"{part}: {len(before)} batches before the backup, {during} more in the {took:.2f} s that it took, {total} in the end; restored {len(found)}, of these {len(torn)} incomplete, {len(before - set(found))} missing", flush=True)
    assert not torn, f"batches of {size} points of which only some are there: {dict(list(torn.items())[:8])}"
    assert before <= set(found), f"missing: {sorted(before - set(found))[:8]}"
    assert len(found) < total, "the last batches were written after the backup"


def moment():
    def back():
        made = make(A)
        assert len(made["backups"]) == 3 and made["backups"][0] == made["name"], made
        assert [b.get("set") for b in ok(A, "GET", "/backups")].count(made["set"]) == 1
        return {"set": made["set"]}
    one_moment("moment", back)
    print("moment: all cells show the same moment", flush=True)


def separate():
    """Each installation makes its own backup, one after the other, as if there were no sets. In B and D
    these are ordinary backups. The one of A is a set, and is not restored as one."""
    def back():
        [make(p) for p in (A, B, D)]
        return {"backup": "latest"}
    one_moment("separate", back)


def away():
    """Without one of the cells there is no set, and changes that do not need it go on. The other cells
    store nothing for a set if one of them could not keep its moment."""
    env = lambda n: stored("away", n)
    sets = lambda: [b["set"] for b in ok(A, "GET", "/backups") if "set" in b]
    only = lambda port: len(ok(port, "GET", "/backups"))
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    fill(A)
    # This one has no part in the third cell.
    ok(A, "PUT", "/collections/g", {"vectors": {}, "shard_number": 2})
    made, longest, end = make(A), [0], threading.Event()

    def write(first):
        n = first
        while not end.is_set():
            n, begin = n + 1, time.time()
            ok(A, "PUT", "/collections/g/points?wait=true", {"points": [{"id": n * 10 + i, "vector": {}} for i in range(6)]})
            longest[0] = max(longest[0], time.time() - begin)
    all = [threading.Thread(target=write, args=(i * 10**6,)) for i in range(4)]
    [t.start() for t in all]
    # A change that needs the third cell waits for it, and a backup waits for this change.
    waits = threading.Thread(target=ask, args=(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [1, 1]} for i in range(12)]}))
    steps = {"frozen": lambda: procs["d"].send_signal(signal.SIGSTOP), "gone": lambda: procs["d"].kill(), "waited for": lambda: (waits.start(), time.sleep(0.5))}
    for how, step in steps.items():
        step()
        longest[0], begin = 0, time.time()
        status, body = ask(A, "POST", "/backups")
        took = time.time() - begin
        time.sleep(1)
        why = "did not end" if how == "waited for" else str(D)
        assert status == 502 and "no backup of all cells was made" in str(body) and why in str(body), (status, body)
        assert sets() == [made["set"]], "a set without all cells"
        assert only(B) == 1, f"the second cell has stored {only(B) - 1} backups for sets that do not exist"
        assert took < 15 and 0 < longest[0] < 7, f"the answer took {took:.1f} s, and the longest write {longest[0]:.1f} s"
        print(f"away: a cell is {how}: no set after {took:.1f} s, the longest write meanwhile took {longest[0]:.1f} s: {body['status']['error']}", flush=True)
    procs.pop("d").wait(20)
    # It keeps its moment, and fails only when it stores its part.
    start("d", D, **env("d") | {"GRAURI_BACKUP_SECRET_KEY": "wrong"})
    waits.join()
    status, body = ask(A, "POST", "/backups")
    assert status == 502 and "no backup of all cells was made" in str(body) and str(D) in str(body), (status, body)
    assert sets() == [made["set"]] and only(B) == 2, (sets(), only(B))
    print(f"away: a cell cannot store its part: no set: {body['status']['error']}", flush=True)
    write_all = lambda: ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [1, 1]} for i in range(12)]})
    stop("d")
    start("d", D, **env("d"))
    write_all()
    again = make(A)
    assert again["set"] > made["set"] and len(again["backups"]) == 3, again
    print("away: with all cells there is a set again", flush=True)
    end.set(), [t.join() for t in all]
    # The storage of a cell does not answer, so the set is not finished when the front is killed.
    stop("d")
    with socket.create_server(("127.0.0.1", 0)) as silent:
        start("d", D, **env("d") | {"GRAURI_BACKUP_URL": f"http://127.0.0.1:{silent.getsockname()[1]}/bucket/d"})
        write_all()
        cut = threading.Thread(target=lambda: failed.append(broken(A)))
        failed = []
        cut.start()
        until = time.time() + 20
        while not (ok(D, "GET", "/backups/running")["backup"] and only(B) == 4):
            assert time.time() < until, "the cells do not store their parts"
            time.sleep(0.05)
        procs["a"].kill(), procs.pop("a").wait(20), cut.join()
        start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
        begin = time.time()
        write_all()
        assert failed == [True] and sets() == [made["set"], again["set"]], (failed, sets())
        print(f"away: the front is killed during a set: no set, and the first write after its start took {time.time() - begin:.1f} s", flush=True)
        procs["d"].kill()
        stop()


def refused():
    """What is not complete is not restored as a set."""
    import boto3
    from botocore.config import Config
    at, bucket = os.environ["S3"].rsplit("/", 1)
    s3 = boto3.client("s3", endpoint_url=at, aws_access_key_id=os.environ["S3_KEY"], aws_secret_access_key=os.environ["S3_SECRET"], region_name="us-east-1", verify=os.environ.get("S3_CA"), config=Config(s3={"addressing_style": "path"}))
    env = lambda n: stored("refused", n)
    key = lambda n, what: env(n)["GRAURI_BACKUP_URL"].split(f"/{bucket}/", 1)[1] + "/" + what
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    fill(A)
    first, second = make(A), make(A)
    assert first["set"] < second["set"]
    s3.delete_object(Bucket=bucket, Key=key("a", f"sets/{first['set']}.json"))
    s3.delete_object(Bucket=bucket, Key=key("d", f"backups/{second['backups'][2]}.json"))
    stop()
    for n in "abd":
        os.rename(f"{ROOT}/{n}", f"{ROOT}/old-refused-{n}")
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
    restore = lambda port, **body: ask(port, "POST", "/backups/restore", body)
    for port, body, why in ((A, {"set": first["set"]}, "there is no set"), (D, {"set": second["set"]}, "no complete backup"), (B, {"set": "20200101T000000Z"}, "no complete backup"),
                            (A, {"set": second["set"], "time": "2026-01-31T10:00:00Z"}, "restored whole"), (A, {"set": second["set"], "collection": "f"}, "restored whole"), (A, {"set": "latest"}, "name of a set")):
        status, answer = restore(port, **body)
        assert status == 400 and why in str(answer), (port, body, status, answer)
    assert not ok(A, "GET", "/collections")["collections"] and parts(B) == parts(D) == 0, "something was restored"
    # A backup of its own is still there for each of them.
    assert restore(A, set=second["set"])[0] == 200 and restore(D, backup=first["backups"][2])[0] == 200
    stop()
    print("refused: a set without its description, or without a backup of a cell", flush=True)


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
