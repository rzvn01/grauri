#!/usr/bin/env python3
"""What can go wrong around cells: wrong lists, a setting that takes long or is interrupted, parts
that move to other cells, a new certificate, and a backup that is restored into new servers.
usage: life.py <grauri binary> [part ...]

Needs openssl for the certificate, and for the backup an S3 server: S3, S3_KEY, S3_SECRET and S3_CA."""
import atexit, http.client, json, os, random, shutil, signal, ssl, subprocess, sys, tempfile, threading, time, uuid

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


for part in sys.argv[2:] or ["lists", "slow", "interrupted", "moved", "moves", "killed", "missing", "crowd", "patient", "certificate"]:
    globals()[part]()
    for n in ("a", "b", "d", "e", "a2"):
        if os.path.exists(f"{ROOT}/{n}"):
            os.rename(f"{ROOT}/{n}", f"{ROOT}/{part}-{n}")
        if os.path.exists(f"{ROOT}/{n}.log"):
            os.rename(f"{ROOT}/{n}.log", f"{ROOT}/{part}-{n}.log")
shutil.rmtree(ROOT, ignore_errors=True)
print("life ok")
