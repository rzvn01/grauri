#!/usr/bin/env python3
"""Failover of two servers on two NFS clients while others write and search.
Run setup.sh first, as root.

usage: failover.py <grauri binary> <seconds> [fault ...]

  kill      kill the leader and start it again
  stop      stop the leader as an upgrade would
  freeze    halt the leader's process, then let it continue
  cut       drop all packets of the leader's node, then restore them
  standby   kill the standby and start it again
  hang      the volume of one server does not answer any more, but its network works: it must not
            be ready while the other one is. Then the same for both: both must be ready again,
            because nothing can change that they do not know. In every second round, the other one
            was started a moment before

Every acknowledged write must be on both servers afterwards, a write must be
visible on the server that acknowledged it, and values never go backwards.
Every request that writes points also brings one with an id that is never used
again: such a point must stay on both servers once its request was acknowledged,
and be gone for good once its deleting was acknowledged.

SEED is the seed of the choices: the faults, their order and their lengths. What
a server does in the meantime depends on the time, so the same seed does not
repeat a run exactly. SABOTAGE=lose deletes one acknowledged point behind the
back of the writers in the middle of the run, which must end with a failure that
names the point."""
import atexit, http.client, json, os, random, signal, subprocess, sys, threading, time

BIN, SECONDS = sys.argv[1], int(sys.argv[2])
FAULTS = sys.argv[3:] or ["kill", "stop", "freeze", "cut", "standby", "hang"]
SEED = int(os.environ.get("SEED", time.time_ns()))
NODES, WRITERS, R = (1, 2), 4, random.Random(SEED)
NAME = f"failover-{os.getpid()}"
TLS = os.environ.get("FAILOVER_TLS")
procs, logs, wrong = {}, {}, []
acked, sent = [0] * WRITERS, [0] * WRITERS
# Points with an id of their own: those of acknowledged requests that nobody asked to delete, and
# those whose deleting was acknowledged. A request without an answer leaves its point in neither.
there, gone, FIRST = set(), set(), 10**6
stats = {"writes": 0, "deletes": 0, "unanswered": 0, "reads": 0, "failed reads": 0}
finished = threading.Event()
# A request without an answer can be carried out later than newer ones, one with an answer never again.
unanswered = set()
# Servers that are not ready. A service of Kubernetes sends nothing there.
away = set()
gap = {"longest": 0.0}


def start(n):
    env = {"GRAURI_DATA": f"/mnt/node{n}/{NAME}", "GRAURI_CACHE": f"/tmp/{NAME}", "GRAURI_ADVERTISE": f"10.213.{n}.2", "GRAURI_TAKEOVER_SECONDS": "3",
           "GRAURI_ADDRESS": "0.0.0.0:7000", "GRAURI_GRPC_ADDRESS": "0.0.0.0:7001"}
    if TLS:
        env |= {"GRAURI_TLS_CERT": f"{TLS}/tls.crt", "GRAURI_TLS_KEY": f"{TLS}/tls.key"}
    logs[n] = open(f"/tmp/{NAME}-{n}.log", "ab")
    procs[n] = subprocess.Popen(["nsenter", f"--net=/run/netns/node{n}", BIN], env=env, stdout=logs[n], stderr=logs[n])


kept = threading.local()


def connect(n, timeout):
    if TLS:
        import ssl
        return http.client.HTTPSConnection(f"10.213.{n}.2", 7000, timeout=timeout, context=ssl._create_unverified_context())
    return http.client.HTTPConnection(f"10.213.{n}.2", 7000, timeout=timeout)


def call(n, method, path, body=None, timeout=30, **head):
    """Connections are kept, as real clients do."""
    if not hasattr(kept, "all"):
        kept.all = {}
    c = kept.all.pop(n, None) or connect(n, timeout)
    if c.sock:
        c.sock.settimeout(timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json", **head})
        r = c.getresponse()
        raw = r.read()
    except (OSError, http.client.HTTPException) as e:
        c.close()
        raise e if isinstance(e, OSError) else OSError(repr(e))
    kept.all[n] = c
    if r.status != 200:
        raise OSError(f"{r.status} {raw[:200]}")
    return json.loads(raw)["result"] if path.startswith("/collections") else raw.decode()


def leader(patience=40):
    end = time.time() + patience
    while time.time() < end:
        for n in NODES:
            try:
                if "grauri_leader 1" in call(n, "GET", "/metrics", timeout=1):
                    return n
            except OSError:
                pass
        time.sleep(0.05)
    raise AssertionError("nobody leads")


def ready(n):
    end = time.time() + 40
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
            on, k = r.choice([x for x in NODES if x not in away] or NODES), k + 1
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
            strict = call(on, "GET", C + "/points/%d?consistency=all" % (t * 100), timeout=3)["payload"] if r.random() < 0.1 and floor else {"n": floor}
            if strict["n"] < floor and (t, strict["k"]) not in unanswered:
                wrong.append(f"strict read on {on} shows {strict['n']} after {floor} was acknowledged")
        except (OSError, http.client.HTTPException):
            stats["failed reads"] += 1
            time.sleep(0.1)
        time.sleep(0.01)


def cut(n, on):
    for chain, flag in (("INPUT", "-i"), ("OUTPUT", "-o")):
        subprocess.run(["ip", "netns", "exec", f"node{n}", "iptables", "-w", "-A" if on else "-D", chain, flag, "eth0", "-j", "DROP"], check=True)


def hang(n, on):
    """Packets to the NFS server are dropped, all others arrive."""
    subprocess.run(["ip", "netns", "exec", f"node{n}", "iptables", "-w", "-A" if on else "-D", "OUTPUT", "-p", "tcp", "--dport", "2049", "-j", "DROP"], check=True)


def status(n):
    """What the probe of Kubernetes gets, on a connection of its own."""
    c = connect(n, 3)
    try:
        c.request("GET", "/readyz")
        r = c.getresponse()
        # It has lost the lead and has no data until its storage answers.
        return "loading" if r.status == 503 and r.read() == b"loading" else r.status
    except (OSError, http.client.HTTPException):
        return 0
    finally:
        c.close()


def probe():
    while not finished.is_set():
        for n in NODES:
            (away.discard if status(n) == 200 else away.add)(n)
        time.sleep(0.5)


def becomes(what, n, patience=40):
    until = time.time() + patience
    while (got := status(n)) != what and not (what == 200 and got == "loading"):
        assert time.time() < until, f"/readyz of server {n} answers {got} and not {what}"
        time.sleep(0.1)


def own(n, body, patience=60):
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


def compare():
    """Both servers must agree and hold every acknowledged write, every acknowledged point with an
    id of its own, and none that was deleted. Returns how many of these points it looked for."""
    floor, must, never = list(acked), set(there), set(gone)
    end = time.time() + 90
    while True:
        try:
            dumps = [{p["id"]: p["payload"]["n"] for p in own(n, {"limit": 1000})["points"]} for n in NODES]
            have = [{p["id"] for p in scroll(n, with_payload=False)} for n in NODES]
            # What a writer asked to delete meanwhile may be gone.
            must &= there
            found = {"acknowledged writes are missing (server, writer)": [(n, t) for n, d in zip(NODES, dumps) for t in range(WRITERS) if floor[t] and d.get(t * 100, 0) < floor[t]],
                     "acknowledged points are missing (server, point)": [(n, i) for n, h in zip(NODES, have) for i in sorted(must - h)],
                     "deleted points are back (server, point)": [(n, i) for n, h in zip(NODES, have) for i in sorted(never & h)]}
            behind = "; ".join(f"{what}: {rows[:12]}" for what, rows in found.items() if rows)
        except OSError as e:
            behind = repr(e)
        if not behind:
            return len(must), len(never)
        assert time.time() < end, behind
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


atexit.register(lambda: [p.kill() for p in procs.values()])
for n in NODES:
    start(n)
def tell():
    """What the servers said, if they do not even begin."""
    if not checked:
        for n in NODES:
            print(f"--- server {n}\n" + "".join(open(f"/tmp/{NAME}-{n}.log", errors="replace").readlines()[-15:]))


checked = None
atexit.register(tell)
[ready(n) for n in NODES]
leader()
call(1, "PUT", C, {"vectors": {"size": 2, "distance": "Dot"}})
call(2, "PUT", C + "/index?wait=true", {"field_name": "n", "field_schema": "integer"})
threads = [threading.Thread(target=write, args=(t, R.random())) for t in range(WRITERS)] + [threading.Thread(target=read, args=(R.random(),)) for _ in range(3)] + [threading.Thread(target=probe)]
[t.start() for t in threads]
rounds, pauses, until = {f: 0 for f in FAULTS}, {f: [] for f in FAULTS}, time.time() + SECONDS
error, checked, sabotage = None, None, os.environ.get("SABOTAGE") == "lose"
try:
    while time.time() < until and not wrong:
        fault = min(FAULTS, key=lambda f: rounds[f] + R.random())
        if sabotage and time.time() > until - SECONDS / 2:
            lose()
            sabotage = False
        first = leader()
        victim = first if fault != "standby" else NODES[0] + NODES[1] - first
        gap["longest"] = 0.0
        p = procs[victim]
        if fault in ("kill", "standby"):
            p.kill()
            p.wait()
        elif fault == "stop":
            p.terminate()
            assert p.wait(30) == 0, "the leader did not stop cleanly"
        elif fault == "freeze":
            p.send_signal(signal.SIGSTOP)
            time.sleep(R.uniform(4, 7))
            p.send_signal(signal.SIGCONT)
        elif fault == "hang":
            # Sometimes the standby. It has nothing to hand over, but would show old data.
            victim = R.choice(NODES)
            other = NODES[0] + NODES[1] - victim
            hung = []
            if rounds["hang"] % 2 == 0:
                # The other one has just started, with a certificate that nobody has seen before.
                procs[other].kill()
                procs[other].wait()
                start(other)
                ready(other)
            try:
                for n in (victim, other):
                    hang(n, True)
                    hung.append(n)
                    if n == victim:
                        becomes(503, victim)
                        assert (got := status(other)) in (200, "loading"), f"the server with a volume that works is not ready: {got}"
                    else:
                        becomes(200, victim)
                        time.sleep(15)
                        assert {status(x) for x in NODES} <= {200, "loading"}, "nobody reaches the volume, so all should answer"
            finally:
                [hang(n, False) for n in hung]
        else:
            cut(victim, True)
            try:
                time.sleep(R.uniform(4, 7))
            finally:
                cut(victim, False)
        now = leader()
        if fault in ("kill", "stop"):
            assert now != victim, "the stopped server cannot lead"
        if fault in ("kill", "stop", "standby"):
            time.sleep(R.uniform(0, 1))
            start(victim)
        [ready(n) for n in NODES]
        before = list(acked)
        end = time.time() + 60
        while any(a <= b for a, b in zip(acked, before)):
            assert time.time() < end, "writes do not continue"
            time.sleep(0.05)
        compare()
        rounds[fault] += 1
        pauses[fault].append(gap["longest"])
        if gap["longest"] > 12:
            print(f"  slow: {fault} of server {victim} paused a write for {gap['longest']:.1f} s", flush=True)
except Exception as e:
    error = f"{fault}: {type(e).__name__}: {e}"
finished.set()
[t.join() for t in threads]
try:
    if not error and not wrong:
        [ready(n) for n in NODES]
        # A short run can be over before a round begins in its second half.
        if sabotage:
            lose()
        checked = compare()
except Exception as e:
    error = f"end: {type(e).__name__}: {e}"
for p in procs.values():
    p.kill()
for f in FAULTS:
    if pauses[f]:
        s = sorted(pauses[f])
        print(f"  {f:8s} {rounds[f]:3d} rounds, longest pause of a write: median {s[len(s) // 2]:.1f} s, worst {s[-1]:.1f} s")
if checked:
    print(f"  at the end both servers had themselves all {checked[0]} acknowledged points with an id of their own and none of the {checked[1]} deleted ones")
for w in ([error] if error else []) + wrong[:5]:
    print("  " + w)
print(f"failover: {sum(rounds.values())} rounds, {stats}, {len(wrong) + bool(error)} failures, seed {SEED}")
sys.exit(bool(error or wrong))
