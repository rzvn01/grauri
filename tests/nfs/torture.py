#!/usr/bin/env python3
"""Crash and takeover tests on real NFS. Run setup.sh first.

usage: torture.py <torture binary> kill|points|takeover <seconds> <workers>
"""
import os, random, shutil, signal, subprocess, sys, threading, time

BIN, MODE, SECONDS, WORKERS = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
THREADS = 4
POINTS = ["claimed", "owner-written", "manifest-before-link", "manifest-after-link",
          "log-half-written", "log-before-sync", "log-after-sync", "segment-half-written",
          "files-before-commit", "committed-before-cleanup"]
failures, rounds, acked_total, lock = [], 0, 0, threading.Lock()


class Writer:
    def __init__(self, path, crash=None):
        env = dict(os.environ, **({"VECSTORE_CRASH_AT": crash} if crash else {}))
        self.p = subprocess.Popen([BIN, "write", path, str(THREADS)], env=env, text=True,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE)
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
            crash = f"{POINTS[(n + i) % len(POINTS)]}:{random.choice((1, 1, 2, 3, 5))}"
        w = Writer(f"/mnt/node{node}/{rel}", crash)
        if MODE == "kill":
            time.sleep(random.uniform(0.02, 1.2))
            w.p.send_signal(signal.SIGKILL)
        else:
            try:
                w.p.wait(5)
            except subprocess.TimeoutExpired:
                w.p.kill()
        w.finish()
        done(rel, state, w, recover(f"/mnt/node{3 - node}/{rel}"), crash)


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
            done(f"takeover-{i}", states[i], w, afters[i], w.errors[0])
            again = recover(f"/mnt/node1/takeover-{i}")
            if again != afters[i]:
                raise AssertionError(f"takeover-{i}: data changed after the takeover")


def guarded(f, *a):
    try:
        f(*a)
    except Exception as e:
        failures.append(f"{type(e).__name__}: {e}")


for i in range(WORKERS):
    shutil.rmtree(f"/srv/vecstore-test/{MODE}-{i}", ignore_errors=True)
end = time.time() + SECONDS
if MODE == "takeover":
    guarded(takeover, end)
else:
    ts = [threading.Thread(target=guarded, args=(crash_worker, i, end)) for i in range(WORKERS)]
    [t.start() for t in ts]
    [t.join() for t in ts]
print(f"{MODE}: {rounds} rounds, {acked_total} acknowledged batches, {len(failures)} failures")
for f in failures[:5]:
    print("  " + f)
sys.stdout.flush()
os._exit(1 if failures else 0)
