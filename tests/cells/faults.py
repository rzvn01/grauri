#!/usr/bin/env python3
"""Collections in parts over three cells, faults at random, while others write and search.
usage: faults.py <grauri binary> <seconds> [fault ...]

Every cell is two servers on one directory behind an address that leads to either, as a service in
Kubernetes does. The first cell is the front.

  front     kill the leader of the front
  cell      kill the leader of another cell
  freeze    halt one of them for longer than a takeover takes, then let it go on
  away      a cell is not reached at all for a while
  late      a change is held back on its way to a cell until long after its sender gave it up
  both      kill the leaders of the front and of a cell at once
  make      make and delete collections while leaders die: no part may stay that belongs to none
  move      move parts from cell to cell while another one of these happens: afterwards every part is
            in one cell only

Every acknowledged write must be there afterwards, a point that was deleted must be gone, and
values never go backwards. Every request that writes points also brings one with an id that is
never used again: such a point must stay once its request was acknowledged, and be gone for good
once its deleting was acknowledged.

SEED is the seed of the choices: the faults, their order and their lengths. What a server does in
the meantime depends on the time, so the same seed does not repeat a run exactly. SABOTAGE=lose
deletes one acknowledged point behind the back of the writers in the middle of the run, which must
end with a failure that names the point."""
import atexit, http.client, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time

# A run without a seed chooses one, so that the end can name it.
os.environ.setdefault("SEED", str(time.time_ns()))
BIN, SECONDS = sys.argv[1], int(sys.argv[2])
FAULTS = sys.argv[3:] or ["front", "cell", "freeze", "away", "late", "both", "make", "move"]
R, KEY, BASE, WRITERS, PARTS = random.Random(int(os.environ.get("SEED", time.time_ns()))), "the-key-of-all-cells", int(os.environ.get("PORT", 7300)), 4, 6
ROOT = tempfile.mkdtemp(prefix="cells-")
procs, wrong, finished, why = {}, [], threading.Event(), {}
acked, stats = [0] * WRITERS, {"writes": 0, "unanswered": 0, "reads": 0, "failed reads": 0, "held back": 0}
port = lambda cell, i: BASE + 10 * cell + 2 * i
service = lambda cell: BASE + 50 + cell


def start(cell, i):
    env = {"GRAURI_DATA": f"{ROOT}/{cell}", "GRAURI_CACHE": f"{ROOT}/cache-{cell}-{i}", "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2", "GRAURI_API_KEY": KEY, "GRAURI_FLUSH_BYTES": "300000", "GRAURI_ORPHAN_SECONDS": "3",
           "GRAURI_ADDRESS": f"127.0.0.1:{port(cell, i)}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port(cell, i) + 1}", "HOSTNAME": f"c{cell}-{i}", "PATH": os.environ["PATH"]}
    if cell == 0:
        env["GRAURI_CELLS"] = ",".join(f"127.0.0.1:{service(c)}" for c in (1, 2))
    log = open(f"{ROOT}/{cell}-{i}.log", "ab")
    procs[cell, i] = subprocess.Popen([BIN], env=env, stdout=log, stderr=log)


class Service:
    """Leads every new connection to a server that is ready."""
    def __init__(self, cell):
        self.cell, self.away, self.hold, self.open = cell, False, 0.0, set()
        self.s = socket.create_server(("127.0.0.1", service(cell)), backlog=200)
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            c, _ = self.s.accept()
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()

    def serve(self, c):
        order = [0, 1]
        R2.shuffle(order)
        for i in order:
            if self.away:
                break
            try:
                if raw(port(self.cell, i), "GET", "/readyz", timeout=0.5)[0] != 200:
                    continue
                to = socket.create_connection(("127.0.0.1", port(self.cell, i)), timeout=1)
            except OSError:
                continue
            [s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1) for s in (c, to)]
            to.settimeout(None)
            self.open |= {c, to}
            back = threading.Thread(target=self.pump, args=(to, c, False), daemon=True)
            back.start()
            self.pump(c, to, True)
            back.join()
            self.open -= {c, to}
            to.close()
            break
        c.close()

    def pump(self, a, b, inward):
        """A change that is held back stays on its way, whatever its sender does."""
        try:
            while data := a.recv(1 << 16):
                if inward and self.hold and b"/part/change" in data:
                    stats["held back"] += 1
                    time.sleep(self.hold)
                if self.away:
                    break
                b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def cut(self, on):
        self.away = on
        if on:
            for s in list(self.open):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass


R2 = random.Random(R.random())


def raw(p, method, path, body=None, timeout=60, **head):
    c = http.client.HTTPConnection("127.0.0.1", p, timeout=timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", "api-key": KEY, **head})
        r = c.getresponse()
        return r.status, r.read()
    except http.client.HTTPException as e:
        raise OSError(repr(e))
    finally:
        c.close()


def call(method, path, body=None, timeout=60, at=None, **head):
    status, text = raw(service(0) if at is None else at, method, path, body, timeout, **head)
    if status != 200:
        raise OSError(f"{status} {text[:300]}")
    return json.loads(text)["result"] if path.startswith("/coll") else text.decode()


def leader(cell, patience=40):
    end = time.time() + patience
    while time.time() < end:
        for i in (0, 1):
            try:
                if procs[cell, i].poll() is None and "grauri_leader 1" in call("GET", "/metrics", timeout=5, at=port(cell, i)):
                    return i
            except OSError:
                pass
        time.sleep(0.05)
    raise AssertionError(f"nobody leads cell {cell}")


C = "/collections/f"
ids = lambda t: [t * 100 + i for i in range(12)]
# Points with an id of their own: those of acknowledged requests that nobody asked to delete, and
# those whose deleting was acknowledged. A request without an answer leaves its point in neither.
there, gone, FIRST, sabotage = set(), set(), 10**6, {os.environ.get("SABOTAGE")}


def write(t, seed):
    """Twelve points get a new value again and again. Every request also brings a point of its
    own, and every eighth of those is deleted later."""
    r, n, k, short = random.Random(seed), 0, 0, []
    while not finished.is_set():
        n += 1
        points = [{"id": i, "vector": [n, i], "payload": {"n": n}} for i in ids(t)]
        while not finished.is_set():
            k += 1
            new = FIRST * (t + 1) + k
            try:
                call("PUT", C + "/points?wait=true", {"points": points + [{"id": new, "vector": [n, 0], "payload": {"n": n}}]})
            except OSError as e:
                stats["unanswered"] += 1
                why[str(e)[:110]] = why.get(str(e)[:110], 0) + 1
                time.sleep(0.05)
                continue
            acked[t] = n
            there.add(new)
            if k % 8 == 0:
                short.append(new)
            stats["writes"] += 1
            break
        if short and r.random() < 0.1:
            # From now on nobody may count on it, and after the answer it must be gone.
            old = short.pop(r.randrange(len(short)))
            there.discard(old)
            while not finished.is_set():
                try:
                    call("POST", C + "/points/delete?wait=true", {"points": [old]})
                except OSError:
                    stats["unanswered"] += 1
                    time.sleep(0.05)
                    continue
                gone.add(old)
                stats["deletes"] = stats.get("deletes", 0) + 1
                break
        time.sleep(r.uniform(0, 0.02))


def churn(t, seed):
    """Writes a few points and deletes them at once, or changes them by a filter. The one with an id
    of its own stays."""
    r, own, new = random.Random(seed), [5000 + t * 50 + i for i in range(9)], FIRST * (WRITERS + t + 1)
    while not finished.is_set():
        mine, new = r.sample(own, 4), new + 1
        try:
            mark = r.randrange(1 << 40)
            call("PUT", C + "/points?wait=true", {"points": [{"id": i, "vector": [0, 0], "payload": {"n": -1, "mark": mark}} for i in [*mine, new]]})
            there.add(new)
            if r.random() < 0.5:
                call("POST", C + "/points/delete?wait=true", {"points": mine})
                want = []
            else:
                call("POST", C + "/points/payload?wait=true", {"payload": {"seen": mark}, "filter": {"must": [{"key": "mark", "match": {"value": mark}}]}})
                want = mine
            stats["turns"] = stats.get("turns", 0) + 1
        except OSError:
            continue
        for patience in (0, 0, 1.5):
            time.sleep(patience)
            try:
                got = {p["id"]: p["payload"] for p in call("POST", C + "/points?consistency=all", {"ids": mine})}
            except OSError:
                got = None
                break
            if sorted(got) == sorted(want) and all(p.get("seen") == mark for p in got.values()):
                break
        else:
            wrong.append(f"after {'a change' if want else 'deleting'} {mine}: {str(got)[:300]}")
        time.sleep(r.uniform(0, 0.02))


def read(seed):
    r, seen = random.Random(seed), {}
    while not finished.is_set():
        t = r.randrange(WRITERS)
        floor = acked[t]
        try:
            if r.random() < 0.3:
                got = {p["id"]: p["payload"]["n"] for p in call("POST", C + "/points/query", {"query": [1, 0], "limit": 12, "with_payload": True, "filter": {"must": [{"has_id": ids(t)}]}})["points"]}
            else:
                got = {p["id"]: p["payload"]["n"] for p in call("POST", C + "/points", {"ids": ids(t)})}
        except OSError:
            stats["failed reads"] += 1
            time.sleep(0.02)
            continue
        stats["reads"] += 1
        # A standby of the front is a moment behind with its own parts, so only what stays missing
        # is wrong.
        if floor and len(got) != 12:
            time.sleep(1.5)
            try:
                got = call("POST", C + "/points", {"ids": ids(t)})
            except OSError:
                continue
            if len(got) != 12:
                wrong.append(f"writer {t}: {len(got)} of 12 points, {floor} was acknowledged")
        time.sleep(0.005)


def lose(among):
    """Deletes an acknowledged point that no writer will ask for: they delete only every eighth."""
    lost = R.choice(sorted(i for i in among if i % 8))
    while True:
        try:
            call("POST", C + "/points/delete?wait=true", {"points": [lost]})
            break
        except OSError:
            time.sleep(0.1)
    print(f"  sabotage: point {lost} was acknowledged and is now deleted behind the back of the writers", flush=True)


def everything(i):
    """The ids of all points that a server of the front shows, page by page. With this header, a
    standby that is behind what was written through it refuses the request. Without it, the leader
    would answer in its place."""
    found, offset, end = set(), None, time.time() + 20
    while True:
        try:
            page = call("POST", C + "/points/scroll", {"limit": 20000, "offset": offset, "with_payload": False}, at=port(0, i), **{"x-grauri-forwarded": "1"})
        except OSError as e:
            if "does not lead" not in str(e):
                raise
            if time.time() > end:
                raise OSError(f"server {i} of the front stays behind what was written through it")
            time.sleep(0.002)
            continue
        found, offset = found | {p["id"] for p in page["points"]}, page["next_page_offset"]
        if offset is None:
            return found


def compare(patience=40):
    """No value may be older than what was acknowledged. Both servers of the front must show every
    acknowledged point with an id of its own, and none that was deleted. Returns how many of these
    points it looked for."""
    floor, must, never, end = list(acked), set(there), set(gone), time.time() + patience
    if "lose" in sabotage and time.time() > until - SECONDS / 2:
        sabotage.clear()
        lose(must)
    while True:
        try:
            got = {p["id"]: p["payload"]["n"] for p in call("POST", C + "/points/scroll", {"limit": 1000})["points"] if p["id"] < 5000}
            have = [everything(i) for i in (0, 1)]
            # What a writer asked to delete meanwhile may be gone.
            must &= there
            found = {"acknowledged writes are missing (point, has, acknowledged)": [(p, got.get(p), floor[t]) for t in range(WRITERS) for p in ids(t) if floor[t] and got.get(p, 0) < floor[t]],
                     "acknowledged points are missing (server of the front, point)": [(i, p) for i, h in enumerate(have) for p in sorted(must - h)],
                     "deleted points are back (server of the front, point)": [(i, p) for i, h in enumerate(have) for p in sorted(never & h)]}
            behind = "; ".join(f"{what}: {str(rows[:40])[:500]}" for what, rows in found.items() if rows)
        except OSError as e:
            behind = repr(e)
        if not behind:
            return len(must), len(never)
        assert time.time() < end, behind
        time.sleep(0.1)


def kill(cell):
    i = leader(cell)
    procs[cell, i].kill()
    procs[cell, i].wait()
    return cell, i


def parts(cell):
    """Names of all parts that a cell has, from its files."""
    import re, glob
    raw_names = call("GET", "/metrics", at=port(cell, leader(cell)))
    return int(re.search(r"grauri_parts (\d+)", raw_names).group(1))


def move(part, to, timeout=100):
    """Brings a part to this cell, if it is in another one."""
    at = {s["shard_id"]: s.get("peer_id", 0) for c in [call("GET", C + "/cluster")] for s in c["local_shards"] + c["remote_shards"]}[part]
    if at != to:
        call("POST", C + "/cluster", {"move_shard": {"shard_id": part, "from_peer_id": at, "to_peer_id": to}}, timeout)
        stats["moves"] = stats.get("moves", 0) + 1


def carry_out(fault):
    if fault == "move":
        stop = threading.Event()

        def busy():
            r = random.Random(R.random())
            while not stop.is_set():
                try:
                    move(r.randrange(PARTS), r.randrange(3))
                except OSError as e:
                    # A move whose answer was lost can still be carried out, and then the part is elsewhere.
                    if str(e)[:3].isdigit() and str(e)[:3] not in ("409", "502", "503") and "is in cell" not in str(e):
                        wrong.append(f"a move is refused: {e}")
                    stats["moves given up"] = stats.get("moves given up", 0) + 1
                    why[str(e)[:110]] = why.get(str(e)[:110], 0) + 1
                    time.sleep(0.1)
        mover = threading.Thread(target=busy)
        mover.start()
        for k in range(2):
            time.sleep(R.uniform(0.2, 1.5))
            # A late change is the most dangerous one, so it comes in every run.
            carry_out(R.choice(("front", "cell", "freeze", "away", "late", "both")) if k or rounds["move"] else "late")
        stop.set()
        mover.join()
        # Where they were at first, as the other faults expect it. What was left behind has to go.
        end = time.time() + 90
        for part in range(PARTS):
            while True:
                try:
                    move(part, part % 3)
                    break
                except OSError as e:
                    assert time.time() < end, f"part {part} cannot be moved back: {e}"
                    time.sleep(0.2)
        while (have := [parts(c) for c in range(3)]) != [PARTS // 3] * 3:
            assert time.time() < end, f"after moves, the cells have {have} parts instead of {PARTS // 3} each"
            time.sleep(0.5)
        # A front that did not know whether a move was stored has ended.
        for (cell, i), p in list(procs.items()):
            if p.poll() is not None:
                assert (cell, p.returncode) == (0, 5), f"a server of cell {cell} has ended with {p.returncode}"
                stats["ended"] = stats.get("ended", 0) + 1
                start(cell, i)
    elif fault in ("front", "cell", "both"):
        down = ([kill(0)] if fault != "cell" else []) + ([kill(R.choice((1, 2)))] if fault != "front" else [])
        time.sleep(R.uniform(0, 3))
        [start(*d) for d in down]
    elif fault == "freeze":
        cell = R.randrange(3)
        i = leader(cell)
        procs[cell, i].send_signal(signal.SIGSTOP)
        time.sleep(R.uniform(2.5, 6))
        procs[cell, i].send_signal(signal.SIGCONT)
    elif fault == "away":
        s = R.choice(services[1:])
        s.cut(True)
        time.sleep(R.uniform(0.5, 6))
        s.cut(False)
    elif fault == "late":
        s = R.choice(services[1:])
        s.hold = R.choice((1, 4, 8, 12))
        time.sleep(0.3)
        if R.random() < 0.5:
            down = kill(0)
            start(*down)
        else:
            s.hold, held = 0.0, s.hold
            # The connections break for the sender, but what was sent is still on its way.
            time.sleep(held + 1)
        s.hold = 0.0
        time.sleep(3)
    elif fault == "make":
        stop = threading.Event()

        def busy(k):
            n = 0
            while not stop.is_set():
                n += 1
                name = f"/collections/m{k}-{rounds['make']}-{n}"
                for what, body in ((("PUT", name), {"vectors": {}, "shard_number": PARTS}), (("PUT", name + "/index"), {"field_name": "a", "field_schema": "integer"}), (("DELETE", name), None)):
                    try:
                        call(*what, body, timeout=60)
                    except OSError:
                        pass
        all = [threading.Thread(target=busy, args=(k,)) for k in range(3)]
        [t.start() for t in all]
        for _ in range(2):
            time.sleep(R.uniform(0.3, 1.5))
            down = kill(R.randrange(3))
            start(*down)
        time.sleep(1)
        stop.set()
        [t.join() for t in all]
        for c in call("GET", "/collections")["collections"]:
            if c["name"].startswith("m"):
                call("DELETE", "/collections/" + c["name"])
        end = time.time() + 60
        while (have := [parts(c) for c in range(3)]) != [PARTS // 3] * 3:
            assert time.time() < end, f"parts that belong to no collection stay: {have} instead of {PARTS // 3} in each cell"
            time.sleep(0.5)


@atexit.register
def clean():
    [p.kill() for p in procs.values()]
    if not wrong and not error:
        shutil.rmtree(ROOT, ignore_errors=True)


error, services = None, []
for cell in range(3):
    [start(cell, i) for i in (0, 1)]
services = [Service(c) for c in range(3)]
try:
    [leader(c) for c in range(3)]
    call("PUT", C, {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": PARTS})
    call("PUT", C + "/index?wait=true", {"field_name": "n", "field_schema": "integer"})
except Exception as e:
    error = f"start: {type(e).__name__}: {e}"
threads = [threading.Thread(target=write, args=(t, R.random())) for t in range(WRITERS)] + [threading.Thread(target=read, args=(R.random(),)) for _ in range(2)] + [threading.Thread(target=churn, args=(t, R.random())) for t in range(3)]
[t.start() for t in threads if not error]
rounds, until, fault = {f: 0 for f in FAULTS}, time.time() + SECONDS, "start"
try:
    while time.time() < until and not wrong and not error:
        fault = min(FAULTS, key=lambda f: rounds[f] + R.random())
        carry_out(fault)
        [leader(c) for c in range(3)]
        before, late = list(acked), time.time() + 60
        while any(a <= b for a, b in zip(acked, before)):
            assert time.time() < late, "writes do not continue"
            time.sleep(0.05)
        compare()
        rounds[fault] += 1
except Exception as e:
    error = f"{fault}: {type(e).__name__}: {e}"
finished.set()
[t.join() for t in threads if t.ident]
checked = None
try:
    if not error and not wrong:
        compare()
        # In the other cells only leaders answer the front. Now their standbys must have everything.
        [kill(c) for c in (1, 2)]
        [leader(c) for c in (1, 2)]
        checked = compare()
except Exception as e:
    error = f"end: {type(e).__name__}: {e}"
text = "".join(open(f"{ROOT}/{c}-{i}.log", errors="replace").read() for c in range(3) for i in (0, 1))
wrong += [f"in the log: {l}" for l in text.split("\n") if "panicked" in l or "damaged" in l][:3]
if rounds.get("move") and not stats["held back"]:
    wrong.append("no change was held back")
print("  rounds:", rounds)
[print(f"  {n} times {m}") for m, n in sorted(why.items(), key=lambda x: -x[1])[:5]]
if checked:
    print(f"  at the end both servers of the front showed all {checked[0]} acknowledged points with an id of their own and none of the {checked[1]} deleted ones, with the former standbys of the other cells as leaders")
print(f"cells: {sum(rounds.values())} rounds, {stats}, {len(wrong) + bool(error)} failures, seed {os.environ['SEED']}", flush=True)
for w in ([error] if error else []) + wrong[:5]:
    print("  " + w)
if error or wrong:
    print("  logs: " + ROOT)
    for c in range(3):
        for i in (0, 1):
            print(f"--- {c}-{i}\n" + "".join(open(f"{ROOT}/{c}-{i}.log", errors="replace").readlines()[-6:]))
    print(f"cells: failed with SEED={os.environ['SEED']}", flush=True)
clean()
os._exit(bool(error or wrong))
