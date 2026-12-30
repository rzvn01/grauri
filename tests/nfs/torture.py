#!/usr/bin/env python3
"""Crash and takeover tests on real NFS. Run setup.sh first.

usage: torture.py <torture binary> <mode> <seconds> <workers>

  kill      kill the writer at random moments
  points    crash the writer at every critical step
  takeover  cut node1 from the network while node2 takes over
  pause     freeze the writer while the helper on another machine takes over
  full      fill the disk under the writer (GRAURI_ROOTS on a small file system)
  serve     helper for pause; listens on port 7400

GRAURI_ROOTS   the test directory as seen by two clients, comma separated
GRAURI_HELPER  address of the machine running "serve"
"""
import json, os, random, shutil, signal, socket, subprocess, sys, threading, time

BIN, MODE, SECONDS, WORKERS = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
THREADS = 4
ROOTS = os.environ.get("GRAURI_ROOTS", "/mnt/node1,/mnt/node2").split(",")
ROOTS = (ROOTS * 2)[:2]
POINTS = ["claimed", "owner-written", "manifest-before-link", "manifest-after-link",
          "log-half-written", "log-before-sync", "log-after-sync", "segment-half-written",
          "files-before-commit", "committed-before-cleanup", "merged-before-commit"]
failures, rounds, acked_total, lock, writers = [], 0, 0, threading.Lock(), []
# Crash steps at which a writer ended as planned.
reached = set()


class Writer:
    def __init__(self, path, crash=None):
        env = dict(os.environ, **({"GRAURI_CRASH_AT": crash} if crash else {}))
        self.p = subprocess.Popen([BIN, "write", path, str(THREADS)], env=env, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        writers.append(self.p)
        self.ready, self.sent, self.acked, self.errors = threading.Event(), {}, {}, []
        self.t = threading.Thread(target=self.read, daemon=True)
        self.t.start()

    def read(self):
        for line in self.p.stdout:
            f = line.split(None, 3)
            if not line.endswith("\n"):
                break
            if f[0] == "READY":
                self.ready.set()
            elif f[0] == "S":
                self.sent[int(f[1])] = int(f[2])
            elif f[0] == "A":
                self.acked[int(f[1])] = int(f[2])
            elif f[0] == "E":
                self.errors.append(f[3].strip())

    def finish(self, timeout=60):
        self.p.wait(timeout)
        self.t.join(timeout)


def recover(path):
    r = subprocess.run([BIN, "check", path], capture_output=True, text=True, timeout=90)
    if r.returncode:
        raise AssertionError(f"recovery failed: {r.stderr.strip()}")
    return {int(l.split()[1]): int(l.split()[2]) for l in r.stdout.splitlines()}


def verify(before, w, after):
    for t in range(THREADS):
        low = w.acked.get(t, before.get(t, 0))
        high = w.sent.get(t, before.get(t, 0))
        if not low <= after[t] <= high:
            raise AssertionError(f"thread {t}: acknowledged {low}, sent {high}, found {after[t]}")


def cut(node, on):
    # Drops packets instead of taking the link down, like a real partition.
    subprocess.run(["ip", "netns", "exec", node, "iptables", "-w", "-A" if on else "-D", "OUTPUT",
                    "-o", "eth0", "-j", "DROP"], check=True)


def crash_worker(i, end):
    rel, state, n = f"{MODE}-{i}", {}, 0
    while time.time() < end and not failures:
        n += 1
        node = random.choice((1, 2))
        crash = None
        if MODE == "points":
            step = POINTS[(n + i) % len(POINTS)]
            # The first hit of a step until a writer has ended there, so that a short run reaches every step.
            crash = f"{step}:{random.choice((1, 1, 2, 3, 5)) if step in reached else 1}"
        w = Writer(f"{ROOTS[node - 1]}/{rel}", crash)
        if MODE == "kill":
            time.sleep(random.uniform(0.02, 1.2))
            w.p.send_signal(signal.SIGKILL)
        else:
            try:
                w.p.wait(5)
            except subprocess.TimeoutExpired:
                w.p.kill()
        w.finish()
        # At its step a writer aborts. One that was killed after five seconds or ended otherwise did not get there.
        if crash and w.p.returncode == -signal.SIGABRT:
            with lock:
                reached.add(step)
        done(rel, state, w, recover(f"{ROOTS[-node]}/{rel}"), crash)


def done(rel, state, w, after, note=None):
    global rounds, acked_total
    try:
        verify(state, w, after)
    except AssertionError as e:
        raise AssertionError(f"{rel} ({note}): {e}")
    with lock:
        rounds += 1
        acked_total += sum(w.acked.get(t, state.get(t, 0)) - state.get(t, 0) for t in range(THREADS))
    state.update(after)


def takeover(end):
    """All writers run on node1. Its network is cut, node2 takes over, then
    node1 comes back and must not get anything acknowledged."""
    states = [{} for _ in range(WORKERS)]
    while time.time() < end and not failures:
        ws = [Writer(f"/mnt/node1/takeover-{i}") for i in range(WORKERS)]
        for w in ws:
            assert w.ready.wait(60), w.p.stderr.read()
        time.sleep(random.uniform(0.3, 1.5))
        cut("node1", True)
        try:
            time.sleep(0.3)
            afters = [recover(f"/mnt/node2/takeover-{i}") for i in range(WORKERS)]
        finally:
            cut("node1", False)
        for i, w in enumerate(ws):
            w.finish()
            if not w.errors:
                raise AssertionError(f"takeover-{i}: old writer was not stopped")
            # Acknowledged after the takeover: the old writer trusted an outdated copy of OWNER.
            late = [(t, w.acked[t], afters[i][t]) for t in w.acked if w.acked[t] > afters[i][t]]
            if late:
                raise AssertionError(f"takeover-{i}: acknowledged after the takeover (thread, number, found): {late}")
            done(f"takeover-{i}", states[i], w, afters[i], w.errors[0])
            again = recover(f"/mnt/node1/takeover-{i}")
            if again != afters[i]:
                raise AssertionError(f"takeover-{i}: data changed after the takeover")


def pause_worker(i, end):
    rel, state = f"pause-{i}", {}
    while time.time() < end and not failures:
        w = Writer(f"{ROOTS[0]}/{rel}")
        assert w.ready.wait(60), w.p.stderr.read()
        time.sleep(random.uniform(0.1, 1.5))
        w.p.send_signal(signal.SIGSTOP)
        with socket.create_connection((os.environ["GRAURI_HELPER"], 7400), 90) as s:
            s.sendall((rel + "\n").encode())
            reply = json.loads(s.makefile().readline())
        if "error" in reply:
            raise AssertionError(reply["error"])
        after = {int(k): v for k, v in reply.items()}
        w.p.send_signal(signal.SIGCONT)
        w.finish()
        if not w.errors or "took over" not in w.errors[0]:
            raise AssertionError(f"{rel}: old writer was not stopped: {w.errors}")
        done(rel, state, w, after)
        if recover(f"{ROOTS[0]}/{rel}") != after:
            raise AssertionError(f"{rel}: data changed after the takeover")


def serve():
    def handle(c):
        rel = c.makefile().readline().strip()
        try:
            reply = recover(f"{ROOTS[0]}/{rel}")
        except Exception as e:
            reply = {"error": str(e)}
        c.sendall((json.dumps(reply) + "\n").encode())
        c.close()

    srv = socket.create_server(("", 7400), backlog=16)
    while True:
        threading.Thread(target=handle, args=(srv.accept()[0],), daemon=True).start()


def full_worker(_, end):
    """One worker per file system. Writes must fail cleanly on a full disk and
    everything acknowledged must be there once space is available again."""
    state, filler = {}, f"{ROOTS[0]}/filler"
    while time.time() < end and not failures:
        w = Writer(f"{ROOTS[0]}/full-0")
        assert w.ready.wait(60), w.p.stderr.read()
        fs = os.statvfs(ROOTS[0])
        try:
            with open(filler, "wb") as f:
                f.write(bytes(max(0, fs.f_bavail * fs.f_frsize - random.randrange(300_000))))
        except OSError:
            pass  # the writer took the rest first
        # Cleanup inside the writer frees space, so keep taking it away.
        while w.p.poll() is None:
            try:
                with open(filler, "ab") as f:
                    f.write(bytes(4096))
            except OSError:
                time.sleep(0.01)
        w.finish()
        if w.p.returncode or not w.errors:
            raise AssertionError(f"writer died instead of reporting: {w.p.returncode} {w.p.stderr.read()}")
        os.remove(filler)
        done("full-0", state, w, recover(f"{ROOTS[0]}/full-0"))


def guarded(f, *a):
    try:
        f(*a)
    except Exception as e:
        failures.append(f"{type(e).__name__}: {e} (line {e.__traceback__.tb_next.tb_lineno})")


if MODE == "serve":
    serve()
marker = f"marker-{os.getpid()}"
open(f"{ROOTS[0]}/{marker}", "w").close()
if not os.path.exists(f"{ROOTS[1]}/{marker}"):
    sys.exit("both roots must show the same directory; is it mounted?")
os.remove(f"{ROOTS[0]}/{marker}")
for i in range(WORKERS):
    shutil.rmtree(f"{ROOTS[-1]}/{MODE}-{i}", ignore_errors=True)
end = time.time() + SECONDS
if MODE == "takeover":
    guarded(takeover, end)
else:
    worker = {"pause": pause_worker, "full": full_worker}.get(MODE, crash_worker)
    ts = [threading.Thread(target=guarded, args=(worker, i, end)) for i in range(WORKERS)]
    [t.start() for t in ts]
    [t.join() for t in ts]
for p in writers:
    if p.poll() is None:
        p.kill()
if MODE == "points":
    # A step at which no writer ended was not tested.
    missing = [step for step in POINTS if step not in reached]
    print(f"points: a writer ended at {len(reached)} of {len(POINTS)} steps: {', '.join(sorted(reached))}")
    if missing:
        failures.append("no writer ended at: " + ", ".join(missing))
print(f"{MODE}: {rounds} rounds, {acked_total} acknowledged batches, {len(failures)} failures")
for f in failures[:5]:
    print("  " + f)
sys.stdout.flush()
os._exit(1 if failures else 0)
