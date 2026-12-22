#!/usr/bin/env python3
"""Failover of two servers on two NFS clients while others write and search.
Run setup.sh first, as root.

usage: failover.py <grauri binary> <seconds> [fault ...]

  kill      kill the leader and start it again
  stop      stop the leader as an upgrade would
  freeze    halt the leader's process, then let it continue
  cut       drop all packets of the leader's node, then restore them
  standby   kill the standby and start it again

Every acknowledged write must be on both servers afterwards, a write must be
visible on the server that acknowledged it, and values never go backwards."""
import atexit, http.client, json, os, random, signal, subprocess, sys, threading, time

BIN, SECONDS = sys.argv[1], int(sys.argv[2])
FAULTS = sys.argv[3:] or ["kill", "stop", "freeze", "cut", "standby"]
NODES, WRITERS, R = (1, 2), 4, random.Random()
NAME = f"failover-{os.getpid()}"
TLS = os.environ.get("FAILOVER_TLS")
procs, logs, wrong = {}, {}, []
acked, sent = [0] * WRITERS, [0] * WRITERS
stats = {"writes": 0, "unanswered": 0, "reads": 0, "failed reads": 0}
finished = threading.Event()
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


def call(n, method, path, body=None, timeout=30):
    """Connections are kept, as real clients do."""
    if not hasattr(kept, "all"):
        kept.all = {}
    c = kept.all.pop(n, None) or connect(n, timeout)
    if c.sock:
        c.sock.settimeout(timeout)
    try:
        c.request(method, path, None if body is None else json.dumps(body), {"content-type": "application/json"})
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


def write(t):
    n = 0
    while not finished.is_set():
        n += 1
        sent[t] = n
        begin = time.time()
        while not finished.is_set():
            on = R.choice(NODES)
            points = [{"id": t * 100 + i, "vector": [n, i], "payload": {"n": n}} for i in range(10)]
            try:
                call(on, "PUT", C + "/points?wait=true", {"points": points}, timeout=8)
            except (OSError, http.client.HTTPException):
                stats["unanswered"] += 1
                time.sleep(0.05)
                continue
            acked[t] = n
            stats["writes"] += 1
            gap["longest"] = max(gap["longest"], time.time() - begin)
            try:
                got = call(on, "GET", f"{C}/points/{t * 100}", timeout=3)["payload"]["n"]
                if got < n:
                    wrong.append(f"server {on} acknowledged {n} and then showed {got}")
            except (OSError, http.client.HTTPException):
                pass
            break
        time.sleep(0.005)


def read():
    while not finished.is_set():
        on, t = R.choice(NODES), R.randrange(WRITERS)
        try:
            floor = acked[t]
            rows = call(on, "POST", C + "/points", {"ids": [t * 100 + i for i in range(10)], "with_vector": True}, timeout=3)
            stats["reads"] += 1
            values = {p["payload"]["n"] for p in rows} | {p["vector"][0] for p in rows}
            if len(values) > 1:
                wrong.append(f"server {on} shows half of a write: {values}")
            strict = call(on, "GET", C + "/points/%d?consistency=all" % (t * 100), timeout=3)["payload"]["n"] if R.random() < 0.1 and floor else floor
            if strict < floor:
                wrong.append(f"strict read on {on} shows {strict} after {floor} was acknowledged")
        except (OSError, http.client.HTTPException):
            stats["failed reads"] += 1
            time.sleep(0.1)
        time.sleep(0.01)


def cut(n, on):
    for chain, flag in (("INPUT", "-i"), ("OUTPUT", "-o")):
        subprocess.run(["ip", "netns", "exec", f"node{n}", "iptables", "-w", "-A" if on else "-D", chain, flag, "eth0", "-j", "DROP"], check=True)


def compare():
    """Both servers must agree and hold every acknowledged write."""
    floor = list(acked)
    end = time.time() + 30
    while True:
        dumps = [{p["id"]: p["payload"]["n"] for p in call(n, "POST", C + "/points/scroll", {"limit": 1000})["points"]} for n in NODES]
        behind = [(n, t) for n, d in zip(NODES, dumps) for t in range(WRITERS) if floor[t] and d.get(t * 100, 0) < floor[t]]
        if not behind:
            return
        assert time.time() < end, f"acknowledged writes are missing (server, writer): {behind}"
        time.sleep(0.1)


atexit.register(lambda: [p.kill() for p in procs.values()])
for n in NODES:
    start(n)
[ready(n) for n in NODES]
leader()
call(1, "PUT", C, {"vectors": {"size": 2, "distance": "Dot"}})
call(2, "PUT", C + "/index?wait=true", {"field_name": "n", "field_schema": "integer"})
threads = [threading.Thread(target=write, args=(t,)) for t in range(WRITERS)] + [threading.Thread(target=read) for _ in range(3)]
[t.start() for t in threads]
rounds, pauses, until = {f: 0 for f in FAULTS}, {f: [] for f in FAULTS}, time.time() + SECONDS
error = None
try:
    while time.time() < until and not wrong:
        fault = min(FAULTS, key=lambda f: rounds[f] + R.random())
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
        end = time.time() + 30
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
if not error and not wrong:
    [ready(n) for n in NODES]
    compare()
for p in procs.values():
    p.kill()
for f in FAULTS:
    if pauses[f]:
        s = sorted(pauses[f])
        print(f"  {f:8s} {rounds[f]:3d} rounds, longest pause of a write: median {s[len(s) // 2]:.1f} s, worst {s[-1]:.1f} s")
print(f"failover: {sum(rounds.values())} rounds, {stats}, {len(wrong) + bool(error)} failures")
for w in ([error] if error else []) + wrong[:5]:
    print("  " + w)
sys.exit(bool(error or wrong))
