#!/usr/bin/env python3
"""Three servers with a directory each, faults at random, while others write and search.
usage: faults.py <grauri binary> <seconds> [fault ...]      as root, with network namespaces

  kill      kill the leader and start it again
  stop      stop the leader as an upgrade would
  freeze    halt the leader's process, then let it continue
  cut       drop all packets of the leader, then restore them
  standby   the same three for a standby
  wipe      kill one, remove all it has, start it again: a new volume
  late      the same, and the leader dies while the new volume gets everything
  half      a new volume takes the place of an old one, and the leader dies between the two
            steps of that change
  again     the leader is alone for a while, but nobody else can lead: it goes on in the same
            time of leading, with changes that nobody got an answer for
  two       kill two at once: nobody may acknowledge anything until one is back, and the one that
            is left goes on answering searches, whether it led or not
  all       kill all at once and start them with another API key
  crash     let one end by itself in the middle of writing a file, each time at the next of 16 steps;
            a step that was tried and never came up is a failure at the end, which also names the
            steps that were not tried: all of them need 16 rounds of this fault
  stranger  kill the leader, and somebody else has its address at once and says yes to everything;
            sometimes a standby starts just then and finds nobody else
  unread    the leader is alone for a while, but nobody else can lead, and it cannot read its files
            again: it must let another one lead
  hang      the volume of the leader does not answer any more, but its network works: another one
            must lead, and it must not be ready. Needs HANG_DIR, a directory on NFS, and HANG_NODE,
            the network namespace with that mount, as tests/nfs/setup.sh makes them
  behind    kill one, write more than the others keep in their log, start it again

Every acknowledged write must be on all servers afterwards. A write must be visible on the server
that acknowledged it, and values never go backwards. A write is all or nothing. Every request that
writes points also brings one with an id that is never used again: such a point must stay on all
servers once its request was acknowledged, and be gone for good once its deleting was acknowledged.

SEED is the seed of the choices: the faults, their order and their lengths. What a server does in
the meantime depends on the time, so the same seed does not repeat a run exactly. SABOTAGE=lose
deletes one acknowledged point behind the back of the writers in the middle of the run, which must
end with a failure that names the point."""
import atexit, http.client, json, os, random, shutil, signal, subprocess, sys, tempfile, threading, time

BIN, SECONDS = sys.argv[1], int(sys.argv[2])
FAULTS = sys.argv[3:] or ["kill", "stop", "freeze", "cut", "standby", "wipe", "late", "half", "again", "two", "all", "crash", "stranger", "unread"]
SEED = int(os.environ.get("SEED", time.time_ns()))
NODES, WRITERS, R = ("a", "b", "c"), 4, random.Random(SEED)
ROOT, KEY, BASE = tempfile.mkdtemp(prefix="group-"), "the-key-of-the-group", int(os.environ.get("NET", 77))
IP = {n: f"10.{BASE}.0.{i + 1}" for i, n in enumerate(NODES)}
SPACE = {n: f"g{BASE}{n}" for n in NODES}
procs, wrong, removed = {}, [], set()
if os.environ.get("HANG_DIR"):
    os.symlink(tempfile.mkdtemp(prefix="group-", dir=os.environ["HANG_DIR"]), f"{ROOT}/a")
acked, sent = [0] * WRITERS, [0] * WRITERS
# Points with an id of their own: those of acknowledged requests that nobody asked to delete, and
# those whose deleting was acknowledged. A request without an answer leaves its point in neither.
there, gone, FIRST = set(), set(), 10**6
stats = {"writes": 0, "deletes": 0, "unanswered": 0, "reads": 0, "failed reads": 0, "strangers": 0, "strangers asked": 0}
finished, gap, kept = threading.Event(), {"longest": 0.0}, threading.local()
# A request without an answer can be carried out later than newer ones, one with an answer never again.
unanswered = set()
run = lambda *a: subprocess.run(a, check=True, stdout=subprocess.DEVNULL)


def network():
    run("ip", "link", "add", f"g{BASE}", "type", "bridge")
    run("ip", "addr", "add", f"10.{BASE}.0.100/24", "dev", f"g{BASE}")
    run("ip", "link", "set", f"g{BASE}", "up")
    for n in NODES:
        s = SPACE[n]
        run("ip", "netns", "add", s)
        run("ip", "link", "add", s, "type", "veth", "peer", "name", "eth0", "netns", s)
        run("ip", "link", "set", s, "master", f"g{BASE}", "up")
        run("ip", "-n", s, "addr", "add", IP[n] + "/24", "dev", "eth0")
        run("ip", "-n", s, "link", "set", "eth0", "up")
        run("ip", "-n", s, "link", "set", "lo", "up")
        # Names of the pods, as a headless service gives them.
        os.makedirs(f"/etc/netns/{s}", exist_ok=True)
        open(f"/etc/netns/{s}/hosts", "w").write("127.0.0.1 localhost\n" + "".join(f"{IP[x]} {x}.group\n" for x in NODES))


def clean():
    [p.kill() for p in procs.values()], [p.wait() for p in procs.values()]
    for n in NODES:
        subprocess.run(["ip", "netns", "del", SPACE[n]], stderr=subprocess.DEVNULL)
        shutil.rmtree(f"/etc/netns/{SPACE[n]}", ignore_errors=True)
    subprocess.run(["ip", "link", "del", f"g{BASE}"], stderr=subprocess.DEVNULL)
    if not wrong and not error:
        shutil.rmtree(ROOT)


POINTS = ("group-file-written", "group-file-removed", "group-log-made", "group-log-half-written", "group-log-before-sync", "group-log-after-sync", "adopt-before-commit", "contents-received",
          "log-half-written", "log-before-sync", "log-after-sync", "files-before-commit", "committed-before-cleanup", "segment-half-written", "written-before-visible", "visible-before-answer")
# The crashes are tried in turn, and the seed says where the turn begins. Only a leader comes to the
# steps of LEADS. A step of every write comes up all the time, so any of its first thirty times can
# be the one. The steps of LATER come when a server opens its folder and then with every log that
# becomes a segment, so the first time is left out. The others are rare.
LEADS = ("written-before-visible", "visible-before-answer")
OFTEN = ("group-log-half-written", "group-log-before-sync", "group-log-after-sync", "log-half-written", "log-before-sync", "log-after-sync", *LEADS)
LATER = ("files-before-commit", "committed-before-cleanup", "segment-half-written")
reached, tried, TURN = {}, {}, R.randrange(len(POINTS))


def start(n, **more):
    env = {"GRAURI_DATA": f"{ROOT}/{n}", "GRAURI_CACHE": f"{ROOT}/cache-{n}", "GRAURI_ADVERTISE": IP[n], "GRAURI_TAKEOVER_SECONDS": "2", "HOSTNAME": n, "GRAURI_API_KEY": KEY,
           "GRAURI_GROUP": ",".join(f"{x}.group:7000" for x in NODES), "GRAURI_ADDRESS": "0.0.0.0:7000", "GRAURI_GRPC_ADDRESS": "0.0.0.0:7001", **{k: v for k, v in os.environ.items() if k in ("GRAURI_FLUSH_BYTES", "GRAURI_GROUP_FILE_BYTES", "GRAURI_GROUP_LATE_MS", "RUST_BACKTRACE")}, **more}
    log = open(f"{ROOT}/{n}.log", "ab")
    procs[n] = subprocess.Popen(["ip", "netns", "exec", SPACE[n], BIN], env={**env, "PATH": os.environ["PATH"]}, stdout=log, stderr=log)


def call(n, method, path, body=None, timeout=30, **head):
    """Connections are kept, as real clients do."""
    if not hasattr(kept, "all"):
        kept.all = {}
    c = kept.all.pop(n, None) or http.client.HTTPConnection(IP[n], 7000, timeout=timeout)
    if c.sock:
        c.sock.settimeout(timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", "api-key": KEY, **head})
        r = c.getresponse()
        raw = r.read()
    except (OSError, http.client.HTTPException) as e:
        c.close()
        raise e if isinstance(e, OSError) else OSError(repr(e))
    kept.all[n] = c
    if r.status != 200:
        raise OSError(f"{r.status} {raw[:200]}")
    return json.loads(raw)["result"] if path.startswith("/collections") else raw.decode()


def leaders():
    found = []
    for n in NODES:
        try:
            if "grauri_leader 1" in call(n, "GET", "/metrics", timeout=1):
                found.append(n)
        except OSError:
            pass
    return found


def leader(patience=60, among=NODES):
    end = time.time() + patience
    while time.time() < end:
        found = [n for n in leaders() if n in among]
        if found:
            return found[0]
        time.sleep(0.05)
    raise AssertionError("nobody leads")


def ready(n, patience=90):
    end = time.time() + patience
    while time.time() < end:
        try:
            return call(n, "GET", "/readyz", timeout=1)
        except OSError:
            assert procs[n].poll() is None, f"server {n} ended with {procs[n].poll()}"
            time.sleep(0.05)
    raise AssertionError(f"server {n} is not ready")


C = "/collections/f"


def write(t, seed):
    """Ten points get a new value again and again. Every request also brings a point of its own,
    and every eighth of those is deleted later."""
    r, n, k, short = random.Random(seed), 0, 0, []
    while not finished.is_set():
        n += 1
        sent[t] = n
        begin = time.time()
        while not finished.is_set():
            on, k = r.choice(NODES), k + 1
            new = FIRST * (t + 1) + k
            points = [{"id": t * 100 + i, "vector": [n, i], "payload": {"n": n, "k": k}} for i in range(10)] + [{"id": new, "vector": [n, 0], "payload": {"n": n}}]
            try:
                call(on, "PUT", C + "/points?wait=true", {"points": points}, timeout=8)
            except (OSError, http.client.HTTPException):
                stats["unanswered"] += 1
                unanswered.add((t, k))
                time.sleep(0.05)
                continue
            acked[t] = n
            there.add(new)
            if k % 8 == 0:
                short.append(new)
            stats["writes"] += 1
            gap["longest"] = max(gap["longest"], time.time() - begin)
            try:
                got = call(on, "GET", f"{C}/points/{t * 100}", timeout=3)["payload"]
                if got["n"] < n and (t, got["k"]) not in unanswered:
                    wrong.append(f"server {on} acknowledged {n} and then showed {got['n']}")
            except (OSError, http.client.HTTPException):
                pass
            break
        if short and r.random() < 0.1:
            # From now on nobody may count on it, and after the answer it must be gone.
            old = short.pop(r.randrange(len(short)))
            there.discard(old)
            while not finished.is_set():
                try:
                    call(r.choice(NODES), "POST", C + "/points/delete?wait=true", {"points": [old]}, timeout=8)
                except (OSError, http.client.HTTPException):
                    stats["unanswered"] += 1
                    time.sleep(0.05)
                    continue
                gone.add(old)
                stats["deletes"] += 1
                break
        time.sleep(0.005)


def read(seed):
    r = random.Random(seed)
    while not finished.is_set():
        on, t = r.choice(NODES), r.randrange(WRITERS)
        try:
            floor = acked[t]
            rows = call(on, "POST", C + "/points", {"ids": [t * 100 + i for i in range(10)], "with_vector": True}, timeout=3)
            stats["reads"] += 1
            values = {p["payload"]["n"] for p in rows} | {p["vector"][0] for p in rows}
            if len(values) > 1:
                wrong.append(f"server {on} shows half of a write: {values}")
            strict = call(on, "GET", C + "/points/%d?consistency=all" % (t * 100), timeout=3)["payload"] if r.random() < 0.2 and floor else {"n": floor}
            if strict["n"] < floor and (t, strict["k"]) not in unanswered:
                wrong.append(f"strict read on {on} shows {strict['n']} after {floor} was acknowledged")
        except (OSError, http.client.HTTPException):
            stats["failed reads"] += 1
            time.sleep(0.1)
        time.sleep(0.01)


def hang(on):
    """Packets to the NFS server are dropped, all others arrive."""
    run("ip", "netns", "exec", os.environ["HANG_NODE"], "iptables", "-w", "-A" if on else "-D", "OUTPUT", "-p", "tcp", "--dport", "2049", "-j", "DROP")


def status(n):
    """What the probe of Kubernetes gets, on a connection of its own."""
    c = http.client.HTTPConnection(IP[n], 7000, timeout=3)
    try:
        c.request("GET", "/readyz")
        return c.getresponse().status
    except (OSError, http.client.HTTPException):
        return 0
    finally:
        c.close()


def becomes(what, n, patience=40):
    until = time.time() + patience
    while (got := status(n)) != what:
        assert time.time() < until, f"/readyz of server {n} answers {got} and not {what}"
        time.sleep(0.1)


def cut(n, on):
    run("ip", "link", "set", SPACE[n], "down" if on else "up")


def end(n, how):
    p = procs[n]
    # The process below `ip netns exec` is the server itself: it replaces the command.
    p.send_signal(how)
    code = p.wait(30)
    assert how == signal.SIGKILL or code == 0, f"server {n} did not stop cleanly: {code}"


def own(n, body, patience=20):
    """A page of what a server has itself. With this header, a standby that is behind what was
    written through it refuses the request. Without it, the leader would answer in its place."""
    until = time.time() + patience
    while True:
        try:
            return call(n, "POST", C + "/points/scroll", body, **{"x-grauri-forwarded": "1"})
        except OSError as e:
            if "does not lead" not in str(e):
                raise
            if time.time() > until:
                raise OSError(f"server {n} stays behind what was written through it")
            time.sleep(0.002)


def scroll(n, **more):
    """All points that a server has itself, page by page."""
    found, at = [], None
    while True:
        page = own(n, {"limit": 20000, "offset": at, **more})
        found, at = found + page["points"], page["next_page_offset"]
        if at is None:
            return found


def compare(patience=60):
    """All servers must agree and hold every acknowledged write, every acknowledged point with an
    id of its own, and none that was deleted. Returns how many of these points it looked for."""
    floor, must, never, until = list(acked), set(there), set(gone), time.time() + patience
    while True:
        try:
            dumps = [{p["id"]: p["payload"]["n"] for p in own(n, {"limit": 1000})["points"] if p["id"] < 100 * WRITERS} for n in NODES]
            have = [{p["id"] for p in scroll(n, with_payload=False)} for n in NODES]
            # What a writer asked to delete meanwhile may be gone.
            must &= there
            found = {"acknowledged writes are missing (server, writer, has, acknowledged)": [(n, t, d.get(t * 100, 0), floor[t]) for n, d in zip(NODES, dumps) for t in range(WRITERS) if floor[t] and d.get(t * 100, 0) < floor[t]],
                     "acknowledged points are missing (server, point)": [(n, i) for n, h in zip(NODES, have) for i in sorted(must - h)],
                     "deleted points are back (server, point)": [(n, i) for n, h in zip(NODES, have) for i in sorted(never & h)]}
            behind = "; ".join(f"{what}: {rows[:12]}" for what, rows in found.items() if rows)
        except OSError as e:
            behind = repr(e)
        if not behind:
            return len(must), len(never)
        assert time.time() < until, behind
        time.sleep(0.1)


def lose():
    """Deletes an acknowledged point that no writer will ask for: they delete only every eighth."""
    lost = R.choice(sorted(i for i in set(there) if i % 8))
    while True:
        try:
            call(leader(), "POST", C + "/points/delete?wait=true", {"points": [lost]})
            break
        except OSError:
            time.sleep(0.1)
    print(f"  sabotage: point {lost} was acknowledged and is now deleted behind the back of the writers", flush=True)


def number(n):
    return json.load(open(f"{ROOT}/{n}/group/member"))["id"]


def silence():
    """With two of three away, nothing may be acknowledged."""
    before, deleted = list(acked), len(gone)
    time.sleep(3)
    late = [t for t in range(WRITERS) if acked[t] > before[t]]
    assert not late and len(gone) == deleted, f"writers {late} got an answer without a majority, and so did {len(gone) - deleted} that deleted"


def searches(n, role, patience=10):
    """The only one of three that is left answers from what it has."""
    until, floor = time.time() + patience, list(acked)
    # Without this, the newest points of faster writers can fill the whole answer.
    mine = {"must": [{"has_id": [t * 100 for t in range(WRITERS)]}]}
    while True:
        try:
            ready(n, 1)
            found = call(n, "POST", C + "/points/search", {"vector": [1, 1], "limit": 1000, "with_payload": True, "filter": mine}, timeout=5)
            break
        except (OSError, AssertionError) as e:
            assert time.time() < until, f"server {n}, which {role} and is alone, answers no search: {e}"
            time.sleep(0.1)
    has = {p["id"]: p["payload"]["n"] for p in found}
    less = [(t, has.get(t * 100, 0), floor[t]) for t in range(WRITERS) if has.get(t * 100, 0) < floor[t]]
    # One that followed can be a little behind.
    assert found and (role != "led" or not less), f"server {n}, which {role} and is alone, has less than it acknowledged (writer, has, acknowledged): {less}"


STRANGER = r'''
import socket, sys, threading
def read(c, port):
    c.settimeout(3)
    first = True
    try:
        while part := c.recv(65536):
            print(port, first, repr(part), flush=True)
            first = False
            # Clients that ask it directly get nothing: no server can protect them.
            if b"x-grauri-forwarded" in part:
                yes = b'{"result":{"operation_id":1,"status":"completed"},"status":"ok","time":0}'
                c.sendall(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: %d\r\n\r\n" % len(yes) + yes)
    except OSError:
        pass
    c.close()
def serve(port):
    s = socket.create_server(("0.0.0.0", port), backlog=64)
    while True:
        threading.Thread(target=read, args=(s.accept()[0], port), daemon=True).start()
[threading.Thread(target=serve, args=(p,)).start() for p in (7000, 7001)]
'''


def carry_out(fault):
    global KEY
    first = leader()
    others = [n for n in NODES if n != first]
    victim = first if fault not in ("standby", "wipe", "late", "behind") else R.choice(others if fault != "wipe" else NODES)
    kind = R.choice(("kill", "freeze", "cut", "stop")) if fault == "standby" else fault
    if kind in ("kill", "stop"):
        end(victim, signal.SIGKILL if kind == "kill" else signal.SIGTERM)
        assert leader() != victim
        time.sleep(R.uniform(0, 1.5))
        start(victim)
    elif kind == "stranger":
        end(victim, signal.SIGKILL)
        lonely = R.random() < 0.5
        with open(f"{ROOT}/stranger.txt", "w+") as heard:
            p = subprocess.Popen(["ip", "netns", "exec", SPACE[victim], sys.executable, "-c", STRANGER], stdout=heard)
            try:
                if lonely:
                    # It knows the leader only from its own log.
                    procs[others[1]].send_signal(signal.SIGSTOP)
                    end(others[0], signal.SIGKILL)
                    start(others[0])
                    until = time.time() + R.uniform(3, 6)
                    while time.time() < until:
                        try:
                            call(others[0], "PUT", "/collections/nothing", {"vectors": {}}, timeout=2)
                        except (OSError, http.client.HTTPException, ValueError):
                            time.sleep(0.02)
                else:
                    time.sleep(R.uniform(3, 7))
            finally:
                p.kill(), p.wait()
                procs[others[1]].send_signal(signal.SIGCONT)
            heard.seek(0)
            heard = heard.read().splitlines()
        plain = [line for line in heard if "x-grauri-forwarded" in line or "PRI * HTTP/2" in line]
        assert not plain, f"a standby passed a request on to a stranger: {plain[0][:200]}"
        # A standby that has just started knows no certificate, so it may ask nobody.
        asked = [line for line in heard if line.startswith("7000 True b'\\x16")]
        stats["strangers asked"] += bool(asked) and not lonely
        stats["strangers"] += not lonely
        start(victim)
    elif kind == "freeze":
        procs[victim].send_signal(signal.SIGSTOP)
        time.sleep(R.uniform(1, 6))
        procs[victim].send_signal(signal.SIGCONT)
    elif kind == "cut":
        cut(victim, True)
        try:
            time.sleep(R.uniform(1, 6))
        finally:
            cut(victim, False)
    elif kind == "wipe":
        old = number(victim)
        end(victim, signal.SIGKILL)
        shutil.rmtree(f"{ROOT}/{victim}")
        time.sleep(R.uniform(0, 2))
        start(victim)
        ready(victim)
        assert number(victim) != old, "an empty volume must be a new member"
        # From now on it counts: another one may go.
        members(3)
    elif kind == "late":
        end(victim, signal.SIGKILL)
        shutil.rmtree(f"{ROOT}/{victim}")
        start(victim)
        time.sleep(R.uniform(0.2, 2))
        end(first, signal.SIGKILL)
        time.sleep(R.uniform(0, 1))
        start(first)
        members(3)
    elif kind == "half":
        victim, *rest = R.sample(NODES, 3)
        for n in rest:
            end(n, signal.SIGTERM)
            start(n, GRAURI_CRASH_AT="group-half-changed")
            ready(n)
        end(victim, signal.SIGKILL)
        shutil.rmtree(f"{ROOT}/{victim}")
        start(victim)
        until = time.time() + 60
        while all(procs[n].poll() is None for n in rest):
            assert time.time() < until, "nobody ended between the two steps"
            time.sleep(0.02)
        time.sleep(R.uniform(0, 1))
        for n in rest:
            if procs[n].poll() is None:
                end(n, signal.SIGKILL)
            assert procs[n].poll() in (-signal.SIGABRT, -signal.SIGKILL), f"server {n} ended with {procs[n].poll()}"
            start(n)
        # Somebody has to finish the change, or the lost volume counts for ever.
        members(3)
    elif kind == "crash":
        point = POINTS[(TURN + sum(tried.values())) % len(POINTS)]
        tried[point] = tried.get(point, 0) + 1
        # With small files, new ones are made and old ones go all the time.
        small, empty = {"GRAURI_FLUSH_BYTES": "100000", "GRAURI_GROUP_FILE_BYTES": "20000"}, point in ("contents-received", "adopt-before-commit")
        if empty:
            # An empty volume only gets everything if the others no longer have the whole log.
            for n in others:
                end(n, signal.SIGTERM)
                start(n, **small)
                ready(n)
            until = time.time() + 60
            while any(os.path.exists(f"{ROOT}/{n}/group/log-{0:020}") for n in others):
                assert time.time() < until, "the others keep the whole log"
                time.sleep(0.05)
        # While one of three is away, one of the two others has to lead.
        armed, away = (others, [victim]) if point in LEADS else ([victim], [])
        [end(n, signal.SIGKILL) for n in away + armed]
        if empty:
            shutil.rmtree(f"{ROOT}/{victim}")
        for n in armed:
            start(n, GRAURI_CRASH_AT=f"{point}:{R.randint(1, 30) if point in OFTEN else R.randint(2, 4) if point in LATER else 1}", **small)
        until = time.time() + 60
        while all(procs[n].poll() is None for n in armed) and time.time() < until:
            time.sleep(0.05)
        codes = {n: procs[n].poll() for n in armed}
        assert set(codes.values()) <= {None, -signal.SIGABRT}, f"servers ended with {codes} at {point}"
        reached[point] = reached.get(point, 0) + any(codes.values())
        # Without the crash point, which could still be reached later.
        [end(n, signal.SIGKILL) for n in armed if codes[n] is None]
        [start(n) for n in away + armed]
        if empty:
            # From now on it counts: another one may go.
            ready(victim)
            members(3)
    elif kind == "again":
        # Signs of life arrive before changes that were sent earlier.
        for n in NODES:
            end(n, signal.SIGTERM)
            start(n, GRAURI_GROUP_LATE_MS="700")
            ready(n)
        first = leader()
        others = [n for n in NODES if n != first]
        dead, alone = R.sample(others, 2)
        name = f"x{sum(rounds.values())}"
        call(first, "PUT", f"/collections/{name}", {"vectors": {}})
        end(dead, signal.SIGKILL)
        cut(alone, True)
        try:
            asked = []
            for what, body in ((("DELETE", f"/collections/{name}"), None), (("PUT", f"/collections/{name}-new"), {"vectors": {}})):
                asked.append(threading.Thread(target=attempt, args=(first, *what, body)))
                asked[-1].start()
            time.sleep(R.uniform(2.3, 5))
        finally:
            cut(alone, False)
        leader()
        [t.join() for t in asked]
        start(dead)
        ready(dead)
        # Whoever leads must know what became of them.
        until = time.time() + 20
        while len(have := {n: str(sorted(x["name"] for x in call(n, "GET", "/collections")["collections"])) for n in NODES}) and len(set(have.values())) > 1:
            assert time.time() < until, f"the servers have different collections: {have}, leader {leaders()}"
            time.sleep(0.1)
        for n in NODES:
            end(n, signal.SIGTERM)
            start(n)
            ready(n)
    elif kind == "two":
        left = first if rounds["two"] % 2 == 0 else R.choice(others)
        both = R.sample([n for n in NODES if n != left], 2)
        [end(n, signal.SIGKILL) for n in both]
        time.sleep(2.5)
        silence()
        searches(left, "led" if left == first else "followed")
        start(both[0])
        leader()
        time.sleep(R.uniform(0, 1))
        start(both[1])
    elif kind == "all":
        [end(n, signal.SIGKILL) for n in NODES]
        KEY = f"another-key-{R.random()}"
        [start(n) for n in NODES]
    elif kind == "unread":
        # Without new files, it reads the old ones only when it loads everything again.
        for n in NODES:
            end(n, signal.SIGTERM)
            start(n, GRAURI_FLUSH_BYTES="1000000000")
            ready(n)
        victim = leader()
        dead, other = R.sample([n for n in NODES if n != victim], 2)
        files = [x for x in os.listdir(f"{ROOT}/{victim}") if x.startswith("seg-")]
        assert files, "the leader has no file to take away"
        said = lambda: open(f"{ROOT}/{victim}.log", errors="replace").read().count("loading: ")
        before = said()
        for x in files:
            os.rename(f"{ROOT}/{victim}/{x}", f"{ROOT}/away-{x}")
        try:
            # Nobody else can be chosen, so it stays the leader for the others, but has to load.
            end(dead, signal.SIGKILL)
            cut(other, True)
            try:
                until = time.time() + 30
                while said() == before:
                    assert time.time() < until, "the leader did not load its data again, so this shows nothing"
                    time.sleep(0.05)
            finally:
                cut(other, False)
            leader(30, [other])
        finally:
            for x in files:
                os.rename(f"{ROOT}/away-{x}", f"{ROOT}/{victim}/{x}")
            start(dead)
    elif kind == "hang":
        # Only this one has its volume there.
        for _ in range(20):
            if leader() == "a":
                break
            # The lead goes to whoever is least behind, and a volume on NFS is slower. So nobody else is there.
            n = leader()
            third = ({"b", "c"} - {n}).pop()
            end(third, signal.SIGKILL)
            end(n, signal.SIGTERM)
            [start(x) for x in (n, third)]
            [ready(x) for x in (n, third)]
        assert leader() == "a", "the server with the volume on NFS never leads"
        hang(True)
        try:
            becomes(503, "a")
            leader(40, ["b", "c"])
            # Asked directly: the writers can all wait for an answer of the server that hangs.
            for i, n in enumerate(("b", "c")):
                new = FIRST * (WRITERS + 2) + rounds["hang"] * 10 + i
                call(n, "PUT", C + "/points?wait=true", {"points": [{"id": new, "vector": [1, 1], "payload": {"n": 0}}]}, timeout=10)
                there.add(new)
            assert [status(n) for n in ("b", "c")] == [200, 200], "the servers with volumes that work are not ready"
        finally:
            hang(False)
    elif kind == "behind":
        end(victim, signal.SIGKILL)
        big = "x" * 200_000
        for i in range(300):
            on, new = R.choice([n for n in NODES if n != victim]), FIRST * (WRITERS + 1) + rounds["behind"] * 1000 + i
            call(on, "PUT", C + "/points?wait=true", {"points": [{"id": 10_000 + i * 10 + j % 3, "vector": [1, 1], "payload": {"n": 0, "big": big}} for j in range(8)] + [{"id": new, "vector": [1, 1], "payload": {"n": 0}}]}, timeout=60)
            there.add(new)
        start(victim)
    return kind


def attempt(n, method, path, body):
    try:
        call(n, method, path, body)
    except OSError:
        pass


def members(want, patience=60):
    until = time.time() + patience
    while time.time() < until:
        try:
            text = call(leader(), "GET", "/metrics", timeout=2)
            if f"grauri_group_voters {want}\n" in text and "grauri_group_learners 0\n" in text:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise AssertionError(f"the group does not have {want} members again")


def strangers():
    """Without the key, nobody gets an answer that a member would believe."""
    for what in ("hello", "append", "vote", "contents", "join"):
        c = http.client.HTTPConnection(IP["a"], 7000, timeout=5)
        c.request("POST", "/group/" + what, b"{}", {"api-key": KEY, "x-grauri-from": "1", "x-grauri-to": "0", "x-grauri-nonce": "0" * 32, "x-grauri-size": "2", "x-grauri-sign": "0" * 64, "x-grauri-size-sign": "0" * 64})
        r = c.getresponse()
        assert r.status == 403 and not r.read() and not r.headers.get("x-grauri-sign"), what


error = None
atexit.register(clean)
network()
[start(n) for n in NODES]
try:
    [ready(n) for n in NODES]
    leader()
    strangers()
    call("a", "PUT", C, {"vectors": {"size": 2, "distance": "Dot"}})
    call("b", "PUT", C + "/index?wait=true", {"field_name": "n", "field_schema": "integer"})
except Exception as e:
    error = f"start: {type(e).__name__}: {e}"
threads = [threading.Thread(target=write, args=(t, R.random())) for t in range(WRITERS)] + [threading.Thread(target=read, args=(R.random(),)) for _ in range(3)]
[t.start() for t in threads if not error]
rounds, pauses, until, fault = {f: 0 for f in FAULTS}, {f: [] for f in FAULTS}, time.time() + SECONDS, "start"
sabotage, checked = os.environ.get("SABOTAGE") == "lose", None
try:
    while time.time() < until and not wrong and not error:
        fault = min(FAULTS, key=lambda f: rounds[f] + R.random())
        if sabotage and time.time() > until - SECONDS / 2:
            lose()
            sabotage = False
        gap["longest"] = 0.0
        carry_out(fault)
        [ready(n) for n in NODES]
        before, late = list(acked), time.time() + 30
        while any(a <= b for a, b in zip(acked, before)):
            assert time.time() < late, "writes do not continue"
            time.sleep(0.05)
        compare()
        rounds[fault] += 1
        pauses[fault].append(gap["longest"])
except Exception as e:
    error = f"{fault}: {type(e).__name__}: {e}"
finished.set()
[t.join() for t in threads if t.ident]
try:
    if not error and not wrong:
        [ready(n) for n in NODES]
        # A short run can be over before a round begins in its second half.
        if sabotage:
            lose()
        checked = compare()
        dumps = [json.dumps(scroll(n, with_vector=True), sort_keys=True) for n in NODES]
        if len(set(dumps)) > 1:
            wrong.append("the servers have different contents at the end")
except Exception as e:
    error = f"end: {type(e).__name__}: {e}"
for f in FAULTS:
    if pauses[f]:
        s = sorted(pauses[f])
        print(f"  {f:8s} {rounds[f]:3d} rounds, longest pause of a write: median {s[len(s) // 2]:.1f} s, worst {s[-1]:.1f} s")
# Whether a standby asks before it knows the next leader is a matter of moments.
if stats["strangers"] >= 2 and not stats["strangers asked"]:
    wrong.append("no standby ever asked the stranger, so this shows nothing")
text = "".join(open(f"{ROOT}/{n}.log", errors="replace").read() for n in NODES)
wrong += [f"in the log: {l}" for l in text.split("\n") if "panicked" in l or "damaged" in l][:3]
wrong += [f"the crash at {p} was tried {n} times and never happened" for p, n in tried.items() if not reached.get(p)]
print(f"  everything was sent anew {text.count('received all contents')} times; crashes that happened, of those tried: { {p: f'{reached.get(p, 0)} of {n}' for p, n in tried.items()} }; never tried: {[p for p in POINTS if p not in tried]}")
if checked:
    print(f"  at the end every server had itself all {checked[0]} acknowledged points with an id of their own and none of the {checked[1]} deleted ones")
print(f"group: {sum(rounds.values())} rounds, {stats}, {len(wrong) + bool(error)} failures, seed {SEED}")
for w in ([error] if error else []) + wrong[:5]:
    print("  " + w)
if error or wrong:
    print("  logs: " + ROOT)
    for n in NODES:
        print(f"--- {n}\n" + "".join(open(f"{ROOT}/{n}.log", errors="replace").readlines()[-12:]))
    print(f"group: failed with SEED={SEED}")
sys.exit(bool(error or wrong))
