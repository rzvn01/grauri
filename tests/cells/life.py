#!/usr/bin/env python3
"""What can go wrong around cells: wrong lists, a setting that takes long or is interrupted, parts
that move to other cells, a new certificate, snapshots of collections in parts, also while others write, and backups that are
restored into new servers.
usage: life.py <grauri binary> [part ...]

Needs openssl for the certificate. The parts backup, moment, moving, separate, away and refused need an S3
server: S3, S3_KEY, S3_SECRET and S3_CA. The part separate shows what happens without sets, so it has
to fail."""
import atexit, http.client, json, os, random, re, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time, uuid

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


def file(port, method, path, data=None, kind="application/octet-stream"):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=120)
    try:
        c.request(method, path, data, {"content-type": kind, "api-key": KEY})
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()


def snapshot(port, name=None):
    """Makes one of a collection, or of everything, and gives its place and contents."""
    path = (f"/collections/{name}" if name else "") + "/snapshots"
    made = ok(port, "POST", path)
    assert made["name"] in [s["name"] for s in ok(port, "GET", path)], made
    status, data = file(port, "GET", f"{path}/{made['name']}")
    assert status == 200 and len(data) == made["size"], (status, len(data), made)
    return f"{path}/{made['name']}", data


def upload(port, data, name=None):
    form = b'--end-of-file\r\ncontent-disposition: form-data; name="snapshot"; filename="x"\r\n\r\n' + data + b"\r\n--end-of-file--\r\n"
    status, body = file(port, "POST", (f"/collections/{name}" if name else "") + "/snapshots/upload", form, "multipart/form-data; boundary=end-of-file")
    return status, json.loads(body)


def everything(port, name):
    """All points, and the settings without the number of parts."""
    about = ok(port, "GET", f"/collections/{name}")
    about["config"]["params"].pop("shard_number")
    return ok(port, "POST", f"/collections/{name}/points/scroll", {"limit": 100000, "with_vector": True})["points"], about["config"], about["payload_schema"]


def files():
    return sorted(os.path.join(d, f) for d, _, names in os.walk(f"{ROOT}/a/snapshots") for f in names)


A, B, D, ALONE = BASE, BASE + 10, BASE + 20, BASE + 30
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


E, SECOND = BASE + 30, BASE + 40
MORE = f"{OTHERS},127.0.0.1:{E}"


def place(port, name="f"):
    """The cell of each part."""
    c = ok(port, "GET", f"/collections/{name}/cluster")
    cells = {s["shard_id"]: s.get("peer_id", 0) for s in c["local_shards"] + c["remote_shards"]}
    assert c["peer_id"] == 0 and sorted(cells) == list(range(c["shard_count"])), c
    return [cells[i] for i in range(c["shard_count"])]


def move(port, part, source, target, name="f"):
    return ask(port, "POST", f"/collections/{name}/cluster", {"move_shard": {"shard_id": part, "from_peer_id": source, "to_peer_id": target}}, timeout=150)


def scroll(port, name="f"):
    return ok(port, "POST", f"/collections/{name}/points/scroll?consistency=all", {"limit": 100000, "with_vector": True})["points"]


def moved():
    """A part goes to a cell that was added later, and everything in it stays as it was."""
    r = random.Random(7)
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    ok(A, "PUT", "/collections/f", {"vectors": {"x": {"size": 24, "distance": "Cosine"}, "m": {"size": 4, "distance": "Dot", "multivector_config": {"comparator": "max_sim"}}}, "sparse_vectors": {"s": {}}, "shard_number": 3})
    ok(A, "PUT", "/collections/f/index?wait=true", {"field_name": "n", "field_schema": "integer"})
    some = lambda n: [r.uniform(-1, 1) for _ in range(n)]
    sparse = lambda: {"indices": sorted(r.sample(range(60), 5)), "values": some(5)}
    name = lambda i: i if i % 3 else str(uuid.UUID(int=i * 7919 + 1))
    one = lambda i: {"id": name(i), "vector": {"x": some(24), "m": [some(4), some(4)], "s": sparse()}, "payload": {"n": i, "text": "ä word " * r.randrange(60), "list": [i, None, {"a": 0.1 * i}]}}
    for at in [*range(0, 6000, 500), 1000]:
        ok(A, "PUT", "/collections/f/points?wait=true", {"points": [one(i) for i in range(at, at + 500)]})
    ok(A, "POST", "/collections/f/points/delete?wait=true", {"points": [name(i) for i in range(2000, 2300)]})
    asked = [{"query": some(24), "using": "x"} for _ in range(9)] + [{"query": sparse(), "using": "s"} for _ in range(9)] + [{"query": [some(4), some(4)], "using": "m"} for _ in range(9)]
    asked += [{**q, "filter": {"must": [{"key": "n", "range": {"gte": 700, "lt": 2500}}]}} for q in asked]
    # The index of a copy is built anew, so its size is left out.
    about = lambda: {k: v for k, v in ok(A, "GET", "/collections/f").items() if k != "indexed_vectors_count"}
    look = lambda: (scroll(A), [ok(A, "POST", "/collections/f/points/query", {**q, "limit": 30, "params": {"exact": True}}) for q in asked], about())
    before = look()
    assert len(before[0]) == 5700
    stop("a")
    start("e", E), start("a", A, GRAURI_CELLS=MORE)
    where, all = [0, 1, 2], (A, B, D, E)
    assert place(A) == where
    # Between two other cells, from the front to another one, and back to the front.
    for part, target in ((1, 3), (0, 3), (1, 0)):
        begin = time.time()
        answer = move(A, part, where[part], target)
        assert answer[0] == 200 and answer[1]["result"] is True, answer
        where[part] = target
        assert place(A) == where and [parts(p) for p in all] == [where.count(c) for c in range(4)], (where, [parts(p) for p in all])
        after = look()
        assert after[0] == before[0], "the points are not the same"
        for q, old, new in zip(asked, before[1], after[1]):
            assert old == new, f"{q} finds something else: {[x for x in zip(old['points'], new['points']) if x[0] != x[1]][:3]}"
        assert after[2] == before[2], (before[2], after[2])
        print(f"moved: part {part} to cell {target} in {time.time() - begin:.1f} s, {len(after[0])} points and {len(asked)} searches are the same", flush=True)
    for part, source, target, why in ((1, 1, 2, "is in cell 0"), (1, 0, 0, "another cell"), (1, 0, 4, "another cell"), (3, 0, 1, "3 parts")):
        status, body = move(A, part, source, target)
        assert status == 400 and why in str(body), (status, body)
    ok(A, "PUT", "/collections/one", {"vectors": {}})
    assert place(A, "one") == [0] and move(A, 0, 0, 1, "one")[0] == 400 and move(A, 0, 0, 1, "none")[0] == 404
    status, body = ask(A, "POST", "/collections/f/cluster", {"replicate_shard": {"shard_id": 0, "from_peer_id": 0, "to_peer_id": 1}})
    assert status == 400 and "move_shard" in str(body), (status, body)
    # It is stored, and what comes later finds the new place.
    stop()
    start("b", B), start("d", D), start("e", E), start("a", A, GRAURI_CELLS=MORE)
    assert place(A) == where and look() == before
    ok(A, "PUT", "/collections/f/index?wait=true", {"field_name": "text", "field_schema": "text"})
    ok(A, "PUT", "/collections/f/points?wait=true", {"points": [one(i) for i in range(7000, 7100)]})
    time.sleep(12)
    assert count(A) == 5800 and [parts(p) for p in all] == [where.count(c) for c in range(4)]
    assert "stays" not in open(f"{ROOT}/a.log").read()
    stop()
    print("moved: refusals, a restart and later changes are right", flush=True)


def moves():
    """Parts go back and forth while others write, delete and read. Nobody gets an error."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS, GRAURI_SLOW_MOVE_MS="60")
    ok(A, "PUT", "/collections/f", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 3})
    for at in range(0, 9000, 1000):
        ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [i, 1], "payload": {"n": i, "text": "x" * 900}} for i in range(at, at + 1000)]})
    end, wrong, acked, done = threading.Event(), [], [0] * 4, {"writes": 0, "reads": 0, "longest": 0}
    own, short = (lambda t: [10000 + t * 100 + i for i in range(12)]), (lambda t: [20000 + t * 100 + i for i in range(6)])

    def guarded(f):
        def g(*a):
            try:
                f(*a)
            except BaseException as e:
                wrong.append(repr(e)[:400])
        return g

    @guarded
    def write(t):
        n = 0
        while not end.is_set():
            n += 1
            begin = time.time()
            ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [n, i], "payload": {"n": n}} for i in own(t) + short(t)]}, timeout=100)
            acked[t] = n
            ok(A, "POST", "/collections/f/points/delete?wait=true", {"points": short(t)}, timeout=100)
            done["longest"] = max(done["longest"], time.time() - begin)
            got = {p["id"]: p["payload"]["n"] for p in ok(A, "POST", "/collections/f/points", {"ids": own(t) + short(t)})}
            assert got == {i: n for i in own(t)}, f"writer {t} has written {n} and deleted {short(t)}, and finds {got}"
            done["writes"] += 1

    @guarded
    def read():
        seen = {}
        while not end.is_set():
            t = random.randrange(4)
            floor = acked[t]
            got = {p["id"]: p["payload"]["n"] for p in ok(A, "POST", "/collections/f/points", {"ids": own(t)})}
            back = [(i, got.get(i), max(floor, seen.get(i, 0))) for i in own(t) if floor and got.get(i, 0) < max(floor, seen.get(i, 0))]
            assert not back, f"values went backwards (point, now, before): {back}"
            seen |= got
            done["reads"] += 1
    all = [threading.Thread(target=write, args=(t,)) for t in range(4)] + [threading.Thread(target=read) for _ in range(2)]
    [t.start() for t in all]
    where = place(A)
    for k in range(10):
        part, goal = k % 3, list(acked)
        target = (where[part] + 1 + k % 2) % 3
        answer = move(A, part, where[part], target)
        assert answer[0] == 200, answer
        where[part] = target
        late = time.time() + 30
        while any(a <= b for a, b in zip(acked, goal)) and not wrong:
            assert time.time() < late, "writes do not go on"
            time.sleep(0.02)
        assert place(A) == where and not wrong, (where, wrong)
    end.set(), [t.join() for t in all]
    assert not wrong, wrong
    check = lambda: {p["id"]: p["payload"]["n"] for p in scroll(A)} == {**{i: i for i in range(9000)}, **{i: acked[t] for t in range(4) for i in own(t)}}
    assert check() and [parts(p) for p in (A, B, D)] == [where.count(c) for c in range(3)]
    stop()
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    assert check() and place(A) == where
    stop()
    print(f"moves: 10 moves, {done['writes']} writes with a delete and {done['reads']} reads meanwhile, all right; the longest write took {done['longest']:.1f} s", flush=True)


STEPS = ["looks for the part", "makes room for the copy", "waits for changes that have begun", "copies points", "compares the copies", "stores the new place", "goes on with the new copy", "removes the other copy"]


def killed():
    """The leader of the front dies at every step of a move. After that, one entry says where the part
    is, it is complete there and nowhere else, and it can be moved again."""
    start("b", B), start("d", D)
    front = {"a": A, "a2": SECOND}
    run = lambda n: start(n, front[n], GRAURI_DATA=f"{ROOT}/a", GRAURI_CACHE=f"{ROOT}/cache-{n}", GRAURI_ADVERTISE="127.0.0.1", HOSTNAME=n, GRAURI_TAKEOVER_SECONDS="2", GRAURI_CELLS=OTHERS, GRAURI_SLOW_MOVE_MS="500", GRAURI_ORPHAN_SECONDS="1")
    run("a"), run("a2")

    def patiently(f, *a, seconds=40, **k):
        end = time.time() + seconds
        while True:
            try:
                return f(*a, **k)
            except (OSError, AssertionError):
                assert time.time() < end, "the front does not go on"
                time.sleep(0.1)

    def leads():
        [n] = [n for n in front if n in procs and "grauri_leader 1" in ask(front[n], "GET", "/metrics")[1]]
        return n
    fill(A)
    n, chosen = 300, [int(s) for s in os.environ.get("STEPS", "0,1,2,3,4,5,6,7").split(",")]
    for step in [STEPS[s] for s in chosen]:
        lead = patiently(leads)
        other = next(x for x in front if x != lead)
        before = patiently(place, front[other])
        source, target = before[1], 3 - before[1]
        asking = threading.Thread(target=lambda: patiently(lambda: None) or quiet(move, front[lead], 1, source, target))
        asking.start()
        end = time.time() + 30
        while (now := [t["comment"] for t in ok(front[lead], "GET", "/collections/f/cluster")["shard_transfers"]]) != [step]:
            assert time.time() < end and asking.is_alive(), (step, now)
            time.sleep(0.01)
        procs[lead].kill()
        procs.pop(lead).wait()
        asking.join()
        right = target if STEPS.index(step) >= STEPS.index("goes on with the new copy") else source
        # Writes go on at the place that counts, before anything is tidied up.
        points = {"points": [{"id": i, "vector": [i, 1], "payload": {"n": i}} for i in range(n, n + 30)]}
        patiently(ok, front[other], "PUT", "/collections/f/points?wait=true", points)
        n += 30
        now = place(front[other])
        assert now == [0, right, 2], (step, now, right)
        run(lead)
        whole = lambda: [(p["id"], p["payload"]["n"], p["vector"]) for p in scroll(front[other])] == [(i, i, [i, 1]) for i in range(n)]
        assert whole(), f"{step}: points are missing"
        end = time.time() + 45
        while (have := [parts(B), parts(D)]) != [now.count(1), now.count(2)]:
            assert time.time() < end, f"{step}: the cells have {have} parts, but the parts are in {now}"
            time.sleep(0.2)
        assert place(front[other]) == now and whole(), f"{step}: the wrong copy was removed"
        answer = move(front[other], 1, right, 3 - right)
        assert answer[0] == 200, (step, answer)
        assert place(front[other]) == [0, 3 - right, 2] and whole() and [parts(B), parts(D)] == [int(right == 2), 1 + int(right == 1)]
        print(f"killed: when it {step}, the part is in the {'new' if right == target else 'old'} cell with all {n} points, and moves again", flush=True)
    # A part of several pages of which some are copied. The next move does not wait until that is gone.
    lead = patiently(leads)
    other = next(x for x in front if x != lead)
    for at in range(n, n + 1500, 500):
        ok(front[lead], "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [i, 1], "payload": {"n": i, "text": "x" * 9000}} for i in range(at, at + 500)]})
    n += 1500
    source = place(front[lead])[1]
    asking = threading.Thread(target=quiet, args=(move, front[lead], 1, source, 3 - source))
    asking.start()
    copies = lambda: "copies points" in str(ok(front[lead], "GET", "/collections/f/cluster")["shard_transfers"])
    end = time.time() + 30
    while not copies():
        assert time.time() < end, "the copy does not begin"
        time.sleep(0.01)
    # A page takes half a second, and there are five.
    time.sleep(1.3)
    assert copies(), "the part has too few pages"
    procs[lead].kill()
    procs.pop(lead).wait()
    asking.join()
    assert patiently(place, front[other]) == [0, source, 2] and [parts(B), parts(D)] == [1, 2], "there is no copy that was begun"
    patiently(ok, front[other], "POST", "/collections/f/cluster", {"move_shard": {"shard_id": 1, "from_peer_id": source, "to_peer_id": 3 - source}}, timeout=150)
    assert place(front[other]) == [0, 3 - source, 2] and [(p["id"], p["payload"]["n"], p["vector"]) for p in scroll(front[other])] == [(i, i, [i, 1]) for i in range(n)]
    assert [parts(B), parts(D)] == [int(source == 2), 1 + int(source == 1)]
    print(f"killed: with a part of the pages copied, the next move at once brings all {n} points", flush=True)
    stop()


def missing():
    """A part that is in no cell, for example until a cell is restored: searches say so at once."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS)
    fill(A)
    stop("b")
    os.rename(f"{ROOT}/b", f"{ROOT}/lost-b")
    start("b", B)
    longest = 0
    for path, body in (("points/query", {"query": [1, 1], "limit": 9}), ("points/scroll", {"limit": 999})):
        begin = time.time()
        status, answer = ask(A, "POST", f"/collections/f/{path}", body)
        longest = max(longest, time.time() - begin)
        assert status != 200 and "in this cell" in str(answer), (path, status, answer)
    assert longest < 2, f"the error came after {longest:.1f} s"
    stop()
    print(f"missing: searches say after {longest:.2f} s that a part is not there", flush=True)


def crowd():
    """Many writes come during a move. Some wait, the others hear of it at once and have changed nothing,
    and other collections do not notice."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS, GRAURI_SLOW_MOVE_MS="3000")
    fill(A), fill(A, "g")
    answers, moves, longest, others = {}, [], 0, 0

    def write(i):
        answers[i] = ask(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": i, "vector": [i, 1], "payload": {"n": i}}]}, timeout=100)
    copies = lambda: "copies points" in str(ok(A, "GET", "/collections/f/cluster")["shard_transfers"])
    moving = threading.Thread(target=lambda: moves.append(move(A, 1, 1, 2)))
    moving.start()
    while not copies():
        time.sleep(0.01)
    threads = [threading.Thread(target=write, args=(i,)) for i in range(1000, 1400)]
    [t.start() for t in threads]
    time.sleep(1)
    while copies():
        begin = time.time()
        ok(A, "PUT", "/collections/g/points?wait=true", {"points": [{"id": 1000 + others, "vector": [1, 1]}]})
        longest, others = max(longest, time.time() - begin), others + 1
    [t.join() for t in threads], moving.join()
    kept = {i for i, a in answers.items() if a[0] == 200}
    refused = [a for a in answers.values() if a[0] != 200]
    assert moves[0][0] == 200 and len(answers) == 400, moves
    assert len(kept) == 64 and all(s == 502 and "Nothing was changed" in str(b) for s, b in refused), (len(kept), refused[:2])
    assert {p["id"] for p in scroll(A) if p["id"] >= 1000} == kept, "a refused write is stored, or another one is not"
    assert others > 5 and longest < 2, f"{others} writes to another collection took up to {longest:.1f} s"
    stop()
    print(f"crowd: {len(kept)} writes waited, {len(refused)} were refused at once, and the longest of {others} to another collection took {longest:.2f} s", flush=True)


def patient():
    """A move can be allowed to take long, but no write waits for so long."""
    start("b", B), start("d", D)
    for wrong in ("5m", "0", "3601"):
        start("a", A, wait=False, GRAURI_CELLS=OTHERS, GRAURI_MOVE_SECONDS=wrong)
        assert procs.pop("a").wait(20) == 2 and "GRAURI_MOVE_SECONDS must be" in open(f"{ROOT}/a.log").read(), wrong
    start("a", A, GRAURI_CELLS=OTHERS, GRAURI_SLOW_MOVE_MS="15000", GRAURI_MOVE_SECONDS="300")
    fill(A)
    moves = []
    moving = threading.Thread(target=lambda: moves.append(move(A, 1, 1, 2)))
    moving.start()
    while "copies points" not in str(ok(A, "GET", "/collections/f/cluster")["shard_transfers"]):
        time.sleep(0.1)
    begin = time.time()
    status, body = ask(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": 1000, "vector": [1, 1]}]}, timeout=140)
    took = time.time() - begin
    assert status == 502 and "Nothing was changed" in str(body) and 69 < took < 73, (status, body, took)
    moving.join()
    assert moves[0][0] == 200 and place(A) == [0, 2, 2] and count(A) == 300, moves
    stop()
    print(f"patient: a write was given up after {took:.0f} s, and the move was not", flush=True)


def quiet(f, *a):
    try:
        return f(*a)
    except OSError:
        return None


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


def various(port, name, n=4500):
    """A collection with all kinds of vectors and ids, whose parts need several pages."""
    r, v = random.Random(5), lambda distance, **k: {"size": 4, "distance": distance, **k}
    ok(port, "PUT", f"/collections/{name}", {
        "vectors": {"cos": v("Cosine"), "half": v("Cosine", datatype="float16"), "bytes": v("Dot", datatype="uint8"), "rows": v("Cosine", multivector_config={"comparator": "max_sim"}), "again": v("Euclid"), "gone": v("Dot")},
        "sparse_vectors": {"words": {"modifier": "idf"}}, "shard_number": 3, "hnsw_config": {"m": 24}, "quantization_config": {"scalar": {"type": "int8"}}, "on_disk_payload": True, "metadata": {"made": "for a test"}})
    id = lambda i: i if i % 3 else str(uuid.UUID(int=r.getrandbits(128)))
    row = lambda: [r.gauss(0, 1) for _ in range(4)]

    def one(i):
        vectors = {"cos": row(), "half": row(), "bytes": [r.randrange(256) for _ in range(4)], "rows": [row() for _ in range(1 + i % 3)], "again": row(), "gone": row(), "words": {"indices": sorted(r.sample(range(900), 3)), "values": [0.5, r.random(), 2]}}
        payload = {"n": i, "text": f"word {i % 7}", "deep": {"list": [i / 7, None, {"ä": True}]}, "large": 2 ** 60 + i} if i % 5 else {}
        return {"id": id(i), "vector": {k: x for k, x in vectors.items() if r.random() < 0.8}, "payload": payload | ({"fill": "x" * 1_500_000} if i % 600 == 1 else {})}
    points = [one(i) for i in range(n)]
    for at in range(0, n, 500):
        ok(port, "PUT", f"/collections/{name}/points?wait=true", {"points": points[at:at + 500]})
    # Vectors of names that were removed stay in the files. One of the names comes back.
    [ok(port, "DELETE", f"/collections/{name}/vectors/{x}") for x in ("again", "gone")]
    ok(port, "PUT", f"/collections/{name}/vectors/again", {"dense": {"size": 2, "distance": "Dot"}})
    ok(port, "PUT", f"/collections/{name}/points?wait=true", {"points": [p | {"vector": {"again": [r.random(), 1], "cos": row()}} for p in points[::9]]})
    for field, kind in (("n", "integer"), ("text", {"type": "text", "scoring": True})):
        ok(port, "PUT", f"/collections/{name}/index?wait=true", {"field_name": field, "field_schema": kind})
    ok(port, "POST", f"/collections/{name}/points/delete?wait=true", {"points": [p["id"] for p in points[::11]]})


def snapshots():
    """A collection in parts is written to one file like any other, and the file is read anywhere."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS), start("alone", ALONE)
    various(A, "s")
    before, held = everything(A, "s"), lambda: [parts(p) for p in (A, B, D)]
    assert len(before[0]) == 4090 and any("again" in p["vector"] for p in before[0]) and not any("gone" in p["vector"] for p in before[0])
    place, data = snapshot(A, "s")
    status, body = upload(ALONE, data, "s")
    assert status == 200 and everything(ALONE, "s") == before, (status, body)
    print(f"snapshots: {len(data) >> 20} MB with {len(before[0])} points of three cells are the same on a server without cells", flush=True)
    # With cells, it is in parts again, and what was there before is gone at once.
    divided = lambda n: ok(A, "GET", f"/collections/{n}")["config"]["params"]["shard_number"] == 3
    recover = lambda path, where, **k: ok(A, "PUT", f"{path}/snapshots/recover", {"location": f"file:///data/snapshots/{where}", **k})
    assert held() == [1, 1, 1]
    for _ in range(2):
        assert recover("/collections/t", f"s/{place.rsplit('/', 1)[1]}") is True
        assert everything(A, "t") == before and divided("t") and held() == [2, 2, 2], held()
        ok(A, "POST", "/collections/t/points/delete?wait=true", {"points": [1, 2]}), ok(A, "PUT", "/collections/t/points?wait=true", {"points": [{"id": 4, "vector": {}}]})
    status, body = upload(A, data[:-1], "t")
    assert status == 400 and everything(A, "t") != before and held() == [2, 2, 2], (status, body, held())
    assert upload(A, data, "t")[0] == 200 and everything(A, "t") == before and held() == [2, 2, 2], held()
    # One without parts, in whose files a vector has another name.
    various(ALONE, "v")
    status, body = upload(A, snapshot(ALONE, "v")[1], "v")
    assert status == 200 and everything(A, "v") == everything(ALONE, "v") and divided("v") and held() == [3, 3, 3], (status, body, held())
    ok(A, "PUT", "/collections/v/vectors/gone", {"dense": {"size": 1, "distance": "Dot"}}), ok(A, "DELETE", "/collections/v")
    stop("a")
    start("a", A, GRAURI_CELLS=OTHERS)
    assert everything(A, "t") == before == everything(A, "s") and held() == [2, 2, 2], held()
    print("snapshots: recovered with cells, the same points and settings are in parts again", flush=True)
    ok(A, "DELETE", "/collections/t"), ok(ALONE, "DELETE", "/collections/v")
    # Everything, with collections in parts and others, and without what is hidden.
    fill(A, "none", 1), ok(A, "POST", "/collections/none/points/delete?wait=true", {"points": [0]})
    ok(A, "PUT", "/collections/one", {"vectors": {"size": 2, "distance": "Cosine"}})
    ok(A, "PUT", "/collections/one/points?wait=true", {"points": [{"id": i, "vector": [i, 3], "payload": {"n": i}} for i in range(50)]})
    ok(A, "POST", "/collections/aliases", {"actions": [{"create_alias": {"collection_name": "s", "alias_name": "nick"}}]})
    all_of_it = {n: everything(A, n) for n in ("s", "none", "one", "nick")}
    full, whole = snapshot(A)
    ok(ALONE, "DELETE", "/collections/s")
    status, body = upload(ALONE, whole)
    assert status == 200 and {n: everything(ALONE, n) for n in all_of_it} == all_of_it, (status, body)
    assert sorted(c["name"] for c in ok(ALONE, "GET", "/collections")["collections"]) == ["none", "one", "s"]
    recover("", full.rsplit("/", 1)[1], replace=True)
    assert {n: everything(A, n) for n in all_of_it} == all_of_it and [divided(n) for n in all_of_it] == [True, True, False, True] and held() == [2, 2, 2], held()
    # A cell has nothing that would be complete. Its files name also parts that are gone.
    hidden = {m.decode() for d, _, names in os.walk(f"{ROOT}/b") for f in names for m in re.findall(rb"part/[0-9a-f]{32}/\d+", open(f"{d}/{f}", "rb").read())}
    assert len(hidden) >= 2, hidden
    for path in ["/snapshots"] + [f"/collections/{h.replace('/', '%2F')}/snapshots" for h in hidden]:
        status, body = ask(B, "POST", path)
        assert status in (400, 404), (path, status, body)
    print("snapshots: everything is in one file, and cells refuse to make one:", ask(B, "POST", "/snapshots")[1]["status"]["error"], flush=True)
    # A cell is away.
    kept = files()
    stop("d")
    answers = {}
    ways = {"one": lambda: ask(A, "POST", "/collections/s/snapshots", timeout=100), "all": lambda: ask(A, "POST", "/snapshots", timeout=100), "back": lambda: upload(A, data, "u")}
    asked = [threading.Thread(target=lambda w=w: answers.update({w: ways[w]()})) for w in ways]
    [t.start() for t in asked], [t.join() for t in asked]
    for way in ways:
        status, body = answers[way]
        assert status == 502 and f"127.0.0.1:{D}" in body["status"]["error"], (way, status, body)
    assert files() == kept and len(kept) == 2, files()
    assert ask(A, "GET", "/collections/u")[0] == 404
    print("snapshots: without a cell, no file and an error:", answers["all"][1]["status"]["error"], flush=True)
    start("d", D)
    assert held() == [2, 2, 2] and everything(A, "s") == before, held()
    ok(A, "DELETE", place), ok(A, "DELETE", full)
    assert ok(A, "GET", "/collections/s/snapshots") == ok(A, "GET", "/snapshots") == [] and files() == []
    place, data = snapshot(A, "nick")
    assert upload(ALONE, data, "t")[0] == 200 and everything(ALONE, "t") == before
    ok(A, "DELETE", place)
    # A cell that has lost its part does answer.
    stop("d"), shutil.rmtree(f"{ROOT}/d"), start("d", D)
    status, body = ask(A, "POST", "/collections/s/snapshots")
    assert status == 502 and f"127.0.0.1:{D}" in body["status"]["error"] and files() == [], (status, body, files())
    stop()
    print("snapshots: a cell without its part is named:", body["status"]["error"], flush=True)


def writers():
    """A snapshot while others write: whatever was there all the time is in it, whatever was gone
    before is not, and every point is as it was at some moment of the call."""
    start("b", B), start("d", D), start("a", A, GRAURI_CELLS=OTHERS), start("alone", ALONE)
    ok(A, "PUT", "/collections/w", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 3})
    n, each, end = 12000, 8, threading.Event()
    # For each point what was sent: begin, end and value. None: it was deleted.
    done = {i: [(0, 0, 0)] for i in range(n)}
    put = lambda ids, v: ok(A, "PUT", "/collections/w/points?wait=true", {"points": [{"id": i, "vector": [v, i], "payload": {"v": v}} for i in ids]})
    [put(range(at, at + 1000), 0) for at in range(0, n, 1000)]
    failed = []

    def work(me):
        try:
            change(me)
        except Exception as e:
            failed.append(f"{me}: {e!r}")

    def change(me):
        r, v = random.Random(me), 0
        while not end.is_set():
            v += 1
            # The other half stays as it is.
            ids = {r.randrange(n // each) * each + me for _ in range(6)}
            begin = time.monotonic()
            gone = v % 2
            ok(A, "POST", "/collections/w/points/delete?wait=true", {"points": list(ids)}) if gone else put(ids, v)
            now = time.monotonic()
            [done[i].append((begin, now, None if gone else v)) for i in ids]
    # If the test fails, they do not keep it from ending.
    clients = [threading.Thread(target=work, args=(me,), daemon=True) for me in range(4)]
    [t.start() for t in clients]
    made = []
    for _ in range(12):
        time.sleep(0.3)
        begin = time.monotonic()
        name = ok(A, "POST", "/collections/w/snapshots")["name"]
        made.append((begin, time.monotonic(), name))
    # No write was refused or got lost because of a snapshot.
    assert not failed and all(t.is_alive() for t in clients), failed
    end.set(), [t.join() for t in clients]
    assert not failed, failed
    meanwhile = missing = changed = 0
    for begin, now, name in made:
        assert upload(ALONE, file(A, "GET", f"/collections/w/snapshots/{name}")[1], "w")[0] == 200
        found = {p["id"]: p for p in everything(ALONE, "w")[0]}
        assert found.keys() <= done.keys()
        for i, log in done.items():
            # A value was there until the next change ended, and not before its own began.
            right = [x[2] for x, after in zip(log, log[1:] + [None]) if x[0] <= now and (after is None or after[1] >= begin)]
            v = found[i]["payload"]["v"] if i in found else None
            assert v in right, f"the point {i} is {v} in {name}, not one of {right}"
            assert v is None or found[i]["vector"] == [v, i], found[i]
            meanwhile += len(right) > 1
            missing += v is None
            changed += v not in (None, 0)
    calls = sum(m[1] - m[0] for m in made)
    print(f"writers: {len(made)} snapshots in {calls:.1f} s, {sum(map(len, done.values())) - n} changes, {meanwhile} of them during a call; {changed} points had a new value, {missing} were deleted", flush=True)
    assert meanwhile > 100 and missing > 100 and changed > 100
    stop()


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
    snapshot(A, "f")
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


def moving():
    """Backups of all cells while parts go from cell to cell and others write. Every one of them is
    restored: it has each batch as a whole or not at all, and all points from before the first move."""
    env = lambda n: stored("moving", n)
    start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, GRAURI_SLOW_MOVE_MS="25", **env("a"))
    ok(A, "PUT", "/collections/f", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 3})
    size, numbers, done, end = 12, iter(range(10**9)), set(), threading.Event()
    put = lambda n, text: ok(A, "PUT", "/collections/f/points?wait=true", {"points": [{"id": n * size + i, "vector": [n, i], "payload": {"batch": n, "text": text}} for i in range(size)]}, timeout=100)
    # Each part needs several pages, so there is time between the first and the last of them.
    for _ in range(400):
        n = next(numbers)
        put(n, "x" * 1500), done.add(n)
    wrong, moves = [], {"done": 0, "given up": 0}

    def guarded(f):
        def g():
            try:
                while not end.is_set():
                    f()
            except BaseException as e:
                wrong.append(repr(e)[:400])
        return g

    def write():
        n = next(numbers)
        put(n, ""), done.add(n)
        time.sleep(0.02)

    def move():
        part = moves["done"] % 3
        there = ok(A, "GET", "/collections/f/cluster")
        at = {s["shard_id"]: s.get("peer_id", 0) for s in there["local_shards"] + there["remote_shards"]}[part]
        status, body = ask(A, "POST", "/collections/f/cluster", {"move_shard": {"shard_id": part, "from_peer_id": at, "to_peer_id": (at + 1) % 3}}, timeout=100)
        assert status in (200, 409, 502), (status, body)
        moves["done" if status == 200 else "given up"] += 1
    all = [threading.Thread(target=guarded(f)) for f in (write, write, move)]
    [t.start() for t in all]
    sets, until = [], time.time() + 25
    while time.time() < until and not wrong:
        before = set(done)
        status, body = ask(A, "POST", "/backups", timeout=100)
        if status == 200:
            sets.append((body["result"]["set"], before, moves["done"]))
        time.sleep(0.3)
    end.set(), [t.join() for t in all]
    stop()
    assert not wrong and moves["done"] >= 6 and len(sets) >= 4, (wrong, moves, len(sets))
    kept = sets[-8:]
    for i, (name, before, _) in enumerate(kept):
        for n in "abd":
            os.rename(f"{ROOT}/{n}", f"{ROOT}/old-moving-{i}-{n}")
        start("b", B, **env("b")), start("d", D, **env("d")), start("a", A, GRAURI_CELLS=OTHERS, **env("a"))
        [ok(p, "POST", "/backups/restore", {"set": name}) for p in (A, B, D)]
        found, offset = {}, None
        while True:
            page = ok(A, "POST", "/collections/f/points/scroll", {"limit": 2000, "offset": offset, "with_payload": ["batch"]})
            for p in page["points"]:
                found.setdefault(p["payload"]["batch"], []).append(p["id"])
            offset = page["next_page_offset"]
            if offset is None:
                break
        stop()
        torn = {n: len(ids) for n, ids in found.items() if len(ids) != size}
        assert not torn and before <= set(found), f"set {name}: {len(torn)} batches of which only some points are there: {dict(list(torn.items())[:8])}, missing {sorted(before - set(found))[:8]}"
    print(f"moving: {len(sets)} backups of all cells during {moves['done']} moves ({moves['given up']} given up); the last {len(kept)} were restored and are whole", flush=True)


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


for part in sys.argv[2:] or ["lists", "slow", "interrupted", "moved", "moves", "killed", "missing", "crowd", "patient", "certificate", "snapshots", "writers"]:
    globals()[part]()
    for n in ("a", "b", "d", "e", "a2", "alone"):
        if os.path.exists(f"{ROOT}/{n}"):
            os.rename(f"{ROOT}/{n}", f"{ROOT}/{part}-{n}")
        if os.path.exists(f"{ROOT}/{n}.log"):
            os.rename(f"{ROOT}/{n}.log", f"{ROOT}/{part}-{n}.log")
shutil.rmtree(ROOT, ignore_errors=True)
print("life ok")
