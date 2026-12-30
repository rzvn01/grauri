#!/usr/bin/env python3
"""Many clients write and search at once, also while leaders are stopped. Only the standard library.

usage: crowd.py <url of the service> <minutes> [writers=32] [searchers=8] [url of pod 1] [url of pod 2] ...
       crowd.py local <grauri program> <minutes> [writers] [searchers]
GRAURI_API_KEY is the key. The test deletes the collection crowd and makes it again. The first way
stops nothing itself, chaos.py can run beside it. The second way starts two servers on one
directory, behind an address that leads every new connection to a server that is ready. It stops
the leader after 10 seconds and then every 20 to 40 seconds, in turn with SIGTERM, with SIGKILL,
and with SIGSTOP for longer than a takeover takes, and lets it run again. Each stop gets a line;
"taken_over" says whether the other server led by then.
SEED=<number> makes the changes of an earlier run again, but not at the same moments. The first
line names the number.

Every writer owns 1000 ids and knows exactly what they must show. It upserts 1, 10, 100 or 500
points, changes payloads by id and deletes by id; a change without an answer is sent again until
it is answered. All writers overwrite 16 shared points with {"writer": w, "n": its own rising
counter}. Searchers search with and without a filter and read points by id, half of the time with
consistency=all. Every change follows from SEED, the writer and its counter, so every client
knows what was really sent. Exit code 1 and a line "WRONG ..." at the first wrong answer:
  (a) After a change was acknowledged, a read with consistency=all that began later shows that
      state of the points of its writer or a later one: nothing lost, nothing older, no deleted
      point back. Every writer reads its last changes again, searchers check all that they get.
  (b) A shared point shows only values that were really sent, and the counter of one writer never
      goes back between two reads with consistency=all of which the second began after the first
      ended. A read that began after a change was acknowledged shows no value, of any writer, that
      was acknowledged before this change was sent.
  (c) Every minute, or every 15 seconds in runs under 10 minutes, all clients pause. Then every
      point of every writer is compared through the service with consistency=all and with every
      pod by itself, which may take 10 minutes to be there again or to catch up. Every shared
      point has the same value on all pods: the last acknowledged one of a writer that (b) allows.
  (d) The results of a search with a filter fulfil the filter, and no result shows a version
      that was never written.
One line for each pause, and one for the whole run at the end:
  changes_s, searches_s  acknowledged changes and searches in a second, without reads by id
  change_ms, search_ms   median, 95 %, 99 % and the longest time, sending again included
  outages, no_ack        how often no writer at all got a change acknowledged for more than a
                         second, and the longest such time; the pauses do not count
  behind                 seconds until each pod showed the same as the service, with the reading
                         of this pod and of those before it
  memory_mb              one number for each pod
  gave_up                changes that got no answer within 30 seconds
A failed change that took longer than two seconds gets a line that says where it waited.

What this test cannot show:
  - a wrong state that its writer replaced before anybody read it
  - points that a search should have found and did not, and wrong scores
  - that a shared point lost its newest acknowledged value, if it shows one of another writer that
    was under way at the same time: either of the two may be the last
  - a wrong vector, unless its page is one of the 5 % that are read with vectors
  - faults that need a network file system, a cut network, a full disk or several cells: the
    servers of the second way share a directory of one machine
  - which stop caused what in Kubernetes: there it sees only the outages
A copy of a change that got no answer within 30 seconds can still be carried out after newer
changes. That looks like an older state and is no fault of the server. So if gave_up is not 0, or
such a failed change has a line, look at the order of the changes behind WRONG first.

Proof that it can fail, once after half of the time: SABOTAGE=back writes a deleted point again.
In a pause, SABOTAGE=lose deletes one point of a writer without telling it, SABOTAGE=old sets a
shared point back to an earlier counter of the same writer, and SABOTAGE=other to an older value of
another writer. Each such run must end with WRONG. back proves (a), old and other prove (b), and
lose proves the comparison of all points in (c); for (d) there is no such proof. Exit code 2 if the
run was too short to carry out the sabotage."""
import collections, functools, http.client, json, os, random, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time, traceback, urllib.parse

LOCAL = sys.argv[1] == "local"
MINUTES, more = float(sys.argv[3 if LOCAL else 2]), sys.argv[4 if LOCAL else 3:]
W, S = ([int(a) for a in more if a.isdigit()] + [32, 8][sum(a.isdigit() for a in more):])[:2]
URL, PODS = sys.argv[1], [a for a in more if not a.isdigit()]
SEED, SABOTAGE, sabotaged = int(os.environ.get("SEED", time.time_ns() % 10**9)), os.environ.get("SABOTAGE", ""), []
HEAD = {"content-type": "application/json", "api-key": os.environ.get("GRAURI_API_KEY", "")}
CONNECT, ANSWER, PATIENCE, INTERVAL, DIM, SHARED, C = 3, 30, 600, 60 if MINUTES >= 10 else 15, 16, 10_000_000, "/collections/crowd"
if SABOTAGE not in ("", "lose", "old", "other", "back"):
    raise SystemExit("SABOTAGE must be lose, old, other or back")
if LOCAL:
    BIN, BASE, ROOT = sys.argv[2], int(os.environ.get("PORT", 7400)), tempfile.mkdtemp(prefix="crowd-")
    HEAD["api-key"] = "the-key-of-the-crowd"
    URL, PODS = f"http://127.0.0.1:{BASE + 9}", [f"http://127.0.0.1:{BASE + 2 * i}" for i in (0, 1)]
# What each writer got acknowledged: id -> (version, seen), and id -> (the change that deleted it, version).
model, gone = [{} for _ in range(W)], [{} for _ in range(W)]
# The last counter that each writer got acknowledged on a shared point, and the one before.
mine, before, written = [{} for _ in range(W)], [{} for _ in range(W)], set()
begun, acked, locks = [0] * W, [0] * W, [threading.Lock() for _ in range(W)]
# The last changes of each writer: counter, first sent, answered, how often it was sent.
past = [collections.deque(maxlen=400) for _ in range(W)]
# For each shared point and writer, the highest counter that was acknowledged or seen by a finished read
# with consistency=all, and the last acknowledged change: counter, when it was sent, when it was answered.
high, latest = collections.defaultdict(dict), collections.defaultdict(dict)
cv, paused, resting, finished, wrong = threading.Condition(), [False], [0], threading.Event(), []
tl, quiet, kept, behind, worst = threading.Lock(), [0.0], threading.local(), [0.0] * len(PODS), [0.0] * len(PODS)
times, total = [{"change": collections.Counter(), "search": collections.Counter()} for _ in range(2)]
stats, sums = [{"outages": 0, "no_ack": 0.0, "gave_up": 0} for _ in range(2)]
# While the lead changes, requests can get 503. Before the clients start, a pod may not know the collection yet.
again_after = {None, 503, 404}
procs, stopped, start = {}, collections.Counter(), time.time()
stamp = lambda t: time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t % 1 * 1000):03}Z"


class Stop(Exception):
    """Another client found a wrong answer."""


def say(line):
    """One write for each line, so that the lines of two threads never mix."""
    sys.stdout.write((line if isinstance(line, str) else json.dumps(line)) + "\n")
    sys.stdout.flush()


def call(method, path, body=None, pod=None, who=None):
    """Sends a request until the answer is 200, on a connection that this thread keeps. kept.tries is how often."""
    data = None if body is None else json.dumps(body)
    # Without the header, a pod that is behind asks the leader and gives its answer.
    head, url, failed = dict(HEAD, **{"x-grauri-forwarded": "1"}) if pod else HEAD, pod or URL, None
    all, kept.tries, kept.first = kept.__dict__.setdefault("all", {}), 0, time.time()
    while True:
        if wrong:
            raise Stop()
        t, c, step = time.time(), all.pop(url, None), "connect"
        old, kept.tries = c is not None and c.sock is not None, kept.tries + 1
        try:
            if c is None:
                u = urllib.parse.urlsplit(url)
                c = http.client.HTTPConnection(u.hostname, u.port, timeout=CONNECT)
            if c.sock is None:
                c.connect()
            step = "answer"
            c.sock.settimeout(ANSWER)
            c.request(method, path, data, head)
            r = c.getresponse()
            status, raw = r.status, r.read()
            # A new connection now and then: otherwise all clients stay where the first stop has sent them.
            if random.random() < 0.05:
                c.close()
            why, all[url] = status, c
        except (OSError, http.client.HTTPException) as e:
            c.close()
            status, why = None, f"{type(e).__name__} {e}"
            if who and step == "answer" and isinstance(e, TimeoutError):
                with tl:
                    stats["gave_up"] += 1
        now = time.time()
        if status == 200:
            return json.loads(raw)["result"] if path != "/metrics" else raw.decode()
        # The first sending can have made the collection although its answer was lost.
        if status == 409 and (method, path) == ("PUT", C) and kept.tries > 1:
            return None
        assert status in again_after, f"{method} {path}: {status} {raw[:300]}"
        if who and now - t > 2:
            say({"failed_after": round(now - t, 2), "step": step, "why": str(why), "request": f"{method} {path}", "who": who, "at": stamp(now)})
        failed = failed or t
        assert now - failed < PATIENCE, f"no answer to {method} {path} from {url} for {PATIENCE} seconds: {why}"
        # A kept connection may just have been closed, so the first new one is tried at once.
        time.sleep(0 if old and status is None else 0.2)


def vector(v):
    r = random.Random(v)
    return [round(r.uniform(-1, 1), 4) for _ in range(DIM)]


def row(i, v):
    return {"id": i, "vector": vector(v), "payload": {"v": v, "group": i % 50}}


def common(i, w, n):
    return {"id": i, "vector": vector(n), "payload": {"writer": w, "n": n}}


def state(p):
    return p["payload"]["v"], p["payload"].get("seen", 0)


@functools.lru_cache(maxsize=4096)
def plan(w, op):
    """What writer w does in its change number op: the kind and the ids. It follows from the seed alone."""
    r = random.Random(f"{SEED}/{w}/{op}")
    x, own = r.random(), range(w * 1000, w * 1000 + 1000)
    if x < 0.45:
        return "upsert", tuple(r.sample(own, r.choice((1, 10, 100, 500))))
    if x < 0.85:
        return "delete" if x < 0.65 else "payload", tuple(r.sample(own, 100))
    return "shared", (SHARED + r.randrange(16),)


def history(i):
    """The last changes that named a point: writer, counter, kind, first sent, answered, how often it was sent."""
    who = range(W) if i >= SHARED else range(i // 1000, min(i // 1000 + 1, W))
    return sorted(((w, e[0], plan(w, e[0])[0], *e[1:]) for w in who for e in list(past[w]) if i in plan(w, e[0])[1]), key=lambda e: e[3])[-8:]


def rest(r, longest=0.1):
    """Every client waits here while all points are compared. False when the run ends."""
    end = time.time() + r.uniform(0, longest)
    with cv:
        while not wrong:
            if paused[0]:
                resting[0] += 1
                cv.notify_all()
                while paused[0] and not wrong:
                    cv.wait(1)
                resting[0] -= 1
            if end <= time.time() or finished.is_set():
                break
            cv.wait(end - time.time())
    return not finished.is_set() and not wrong


def note(kind, t):
    """Counts an answered change or search, and the time in which no writer got a change acknowledged."""
    now = time.time()
    with tl:
        times[kind][float(f"{(now - t) * 1000:.3g}")] += 1
        if kind == "change":
            gap, quiet[0] = now - quiet[0], now
            stats["outages"] += gap > 1
            stats["no_ack"] = max(stats["no_ack"], gap)


def differ(i, want, got):
    """Says what is wrong with a point that does not show the state of the model."""
    if got is None:
        return f"point {i} is lost, wanted {want}"
    if want is None:
        return f"deleted point {i} is back as {got}" if any(i in g for g in gone) else f"point {i} shows {got} and was never written"
    return f"point {i} shows the {'older' if got < want else 'unknown'} state {got} instead of {want}"


def look_again(w, ids):
    """Check (a): a writer reads its last changes again, also the points that must be gone."""
    found = call("POST", C + "/points?consistency=all", {"ids": sorted(ids), "with_payload": True})
    seen = {p["id"]: state(p) for p in found}
    bad = [differ(i, model[w].get(i), seen.get(i)) for i in sorted(ids) if model[w].get(i) != seen.get(i)]
    assert not bad, f"writer {w} read again after its change {acked[w]}, {len(bad)} wrong: {'; '.join(bad[:5])}"


def known():
    """What acknowledged changes and finished reads have shown of the shared points until now."""
    with tl:
        return {i: (dict(h), dict(latest[i])) for i, h in high.items()}


def judge(found, floor, top, was, strict, asked=()):
    """Checks (a), (b) and (d) for the points of one answer. floor, top and was are from before the request."""
    for p in found:
        i, pay = p["id"], p["payload"]
        if i >= SHARED:
            w, n = pay["writer"], pay["n"]
            assert 1 <= n <= begun[w] and plan(w, n) == ("shared", (i,)), f"shared point {i} shows {pay}, which nobody sent"
            if strict:
                most, acks = top.get(i, ({}, {}))
                assert n >= most.get(w, 0), f"shared point {i} went back to the counter {n} of writer {w} after {most[w]} was read or acknowledged"
                # What was answered before another change was sent is older than that change.
                x, (m, sent, _) = max(acks.items(), key=lambda a: a[1][1], default=(w, (0, 0, 0)))
                own = acks.get(w, (0, 0, 0))
                assert own[0] != n or own[2] >= sent, f"shared point {i} shows the older counter {n} of writer {w} after the counter {m} of writer {x} was acknowledged"
                with tl:
                    high[i][w] = max(high[i].get(w, 0), n)
            continue
        w, (v, seen) = i // 1000, state(p)
        kind, ids = plan(w, v // 1000)
        ok = w < W and 1 <= v // 1000 <= begun[w] and kind == "upsert" and v % 1000 < len(ids) and ids[v % 1000] == i
        if ok and seen:
            ok = v // 1000 < seen <= begun[w] and plan(w, seen)[0] == "payload" and i in plan(w, seen)[1]
        assert ok, f"point {i} shows {pay}, which its writer never sent"
        if strict:
            m, g, _ = floor[w]
            assert i not in m or (v, seen) >= m[i], f"point {i} shows the older state {(v, seen)} after {m[i]} was acknowledged"
            assert i in m or i not in g or v // 1000 > g[i][0], f"deleted point {i} is back as {(v, seen)}, change {g[i][0]} of its writer deleted it"
    have = {p["id"] for p in found}
    for i in asked if strict else ():
        if i >= SHARED:
            assert i in have or i not in was, f"shared point {i} is lost"
        elif i not in have:
            w, (m, _, a) = i // 1000, floor[i // 1000]
            # Only a delete that was sent since then explains a missing point.
            assert i not in m or any(plan(w, o)[0] == "delete" and i in plan(w, o)[1] for o in range(a + 1, begun[w] + 1)), f"point {i} is lost: {m[i]} was acknowledged and no later change deleted it"


def writer(w):
    r, op, last, m = random.Random(f"{SEED}/rest/{w}"), 0, set(), model[w]
    while rest(r):
        op += 1
        # What has begun may show in a read, what is acknowledged must.
        begun[w] = op
        kind, ids = plan(w, op)
        if kind == "upsert":
            rows = [row(i, op * 1000 + k) for k, i in enumerate(ids)]
            what = "PUT", "/points?wait=true", {"points": rows}
        elif kind == "shared":
            what = "PUT", "/points?wait=true", {"points": [common(ids[0], w, op)]}
        else:
            # Only points that exist are named, so the model stays exact.
            ids = [i for i in ids if i in m]
            what = ("POST", "/points/delete?wait=true", {"points": ids}) if kind == "delete" else ("POST", "/points/payload?wait=true", {"payload": {"seen": op}, "points": ids})
        again = False
        if ids:
            t, sent = time.time(), time.monotonic()
            past[w].append([op, stamp(t), None, None])
            call(what[0], C + what[1], what[2], who=f"writer {w} change {op}")
            note("change", t)
            past[w][-1][2:] = stamp(time.time()), kept.tries
            again = kept.tries > 1
            if kind == "shared":
                with tl:
                    high[ids[0]][w] = max(high[ids[0]].get(w, 0), op)
                    latest[ids[0]][w] = op, sent, time.monotonic()
        with locks[w]:
            if kind == "upsert":
                for p in rows:
                    m[p["id"]] = state(p)
                    gone[w].pop(p["id"], None)
            elif kind == "shared":
                before[w][ids[0]], mine[w][ids[0]] = mine[w].get(ids[0]), op
                written.add(ids[0])
            elif kind == "delete":
                for i in ids:
                    gone[w][i] = op, m.pop(i)[0]
            else:
                for i in ids:
                    m[i] = m[i][0], op
            acked[w] = op
        if kind != "shared":
            last.update(ids)
        if w == 0 and SABOTAGE == "back" and not sabotaged and time.time() - start > MINUTES * 30 and gone[0]:
            # A change that the model does not know, and the read again at once.
            i = min(gone[0])
            sabotaged.append(i)
            call("PUT", C + "/points?wait=true", {"points": [row(i, gone[0][i][1])]})
            last.add(i)
            again = True
        if last and (op % 5 == 0 or again):
            look_again(w, last)
            last.clear()


def snapshot(w):
    with locks[w]:
        return dict(model[w]), dict(gone[w]), acked[w]


def searcher(s):
    r = random.Random(f"{SEED}/search/{s}")
    # After a long rest a request can wait on a kept connection to a server that was replaced meanwhile.
    while rest(r, 6 if r.random() < 0.03 else 0.1):
        strict, kind, w, g = r.random() < 0.5, r.randrange(4), r.randrange(W), r.randrange(50)
        floor = {x: snapshot(x) for x in (range(W) if kind < 2 else [w])} if strict and kind < 3 else {}
        top, was = known(), set(written)
        t, q = time.time(), "?consistency=all" * strict
        if kind < 2:
            body = {"query": vector(r.randrange(1 << 30)), "limit": 5, "with_payload": True}
            if kind:
                body["filter"] = {"must": [{"key": "group", "match": {"value": g}}]}
            found, asked = call("POST", C + "/points/query" + q, body)["points"], ()
            assert not kind or all(p["payload"].get("group") == g and p["id"] % 50 == g for p in found), f"the filter group = {g} was ignored: {found}"
        else:
            asked = r.sample(range(w * 1000, w * 1000 + 1000), 20) if kind == 2 else [SHARED + j for j in range(16)]
            found = call("POST", C + "/points" + q, {"ids": asked, "with_payload": True})
        if kind < 2:
            note("search", t)
        judge(found, floor, top, was, strict, asked)


def scroll(pod=None):
    seen, offset = {}, None
    while True:
        page = call("POST", C + "/points/scroll" + "?consistency=all" * (not pod), {"limit": 2000, "offset": offset, "with_payload": True, "with_vector": random.random() < 0.05}, pod=pod)
        for p in page["points"]:
            seen[p["id"]] = p["payload"]
            if "vector" in p:
                assert all(abs(a - b) < 1e-6 for a, b in zip(p["vector"], vector(p["payload"].get("v") or p["payload"]["n"]))), f"the vector of point {p['id']} does not belong to {p['payload']}"
        offset = page["next_page_offset"]
        if offset is None:
            return seen


def compare():
    """Check (c), while all clients rest: the models, the service and every pod by itself show the same."""
    want = {i: s for m in model for i, s in m.items()}
    top = known()
    got = scroll()
    own = {i: (p["v"], p.get("seen", 0)) for i, p in got.items() if i < SHARED}
    bad = [differ(i, want.get(i), own.get(i)) for i in sorted(want.keys() | own.keys()) if want.get(i) != own.get(i)]
    bad += [f"point {i} shows {p}, its group is {i % 50}" for i, p in got.items() if i < SHARED and p.get("group") != i % 50]
    assert not bad, f"through the service, {len(bad)} wrong: {'; '.join(bad[:5])}"
    judge([{"id": i, "payload": p} for i, p in got.items() if i >= SHARED], {}, top, written, True, sorted(written))
    for i in sorted(written):
        last = sorted((w, mine[w][i]) for w in range(W) if i in mine[w])
        assert (got[i]["writer"], got[i]["n"]) in last, f"shared point {i} shows {got[i]}, the last acknowledged values (writer, counter) are {last}"
    t = time.time()
    for k, pod in enumerate(PODS):
        while (there := scroll(pod)) != got and time.time() - t < PATIENCE:
            time.sleep(0.2)
        behind[k] = max(behind[k], time.time() - t)
        bad = [f"point {i} shows {there.get(i)} instead of {got.get(i)}" for i in sorted(got.keys() | there.keys()) if got.get(i) != there.get(i)]
        assert not bad, f"{pod} still differs from the service after {PATIENCE} seconds, {len(bad)} wrong: {'; '.join(bad[:5])}"
    return len(want)


def spread(h):
    """Median, 95 %, 99 % and the longest of the times in a histogram, in milliseconds."""
    out, n, below = [], sum(h.values()), 0
    for ms in sorted(h):
        below += h[ms]
        out += [ms] * sum(below >= q * n > below - h[ms] for q in (0.5, 0.95, 0.99))
    return out + [max(h)] if h else []


def memory(pod):
    line = [l for l in call("GET", "/metrics", pod=pod).splitlines() if l.startswith("process_resident_memory_bytes")]
    return int(float(line[0].split()[1]) / 1e6) if line else None


def report(seconds, points, end=False):
    """The line of the time since the last pause, or of the whole run."""
    for k in times:
        total[k].update(times[k])
    sums.update(outages=sums["outages"] + stats["outages"], gave_up=sums["gave_up"] + stats["gave_up"], no_ack=max(sums["no_ack"], stats["no_ack"]))
    worst[:] = [max(a, b) for a, b in zip(worst, behind)]
    h, st, late = (total, sums, worst) if end else (times, stats, behind)
    say({"minutes": round((time.time() - start) / 60, 2), "whole_run": end, "points": points, "changes_s": round(sum(h["change"].values()) / seconds, 1), "searches_s": round(sum(h["search"].values()) / seconds, 1),
         "change_ms": spread(h["change"]), "search_ms": spread(h["search"]), "outages": st["outages"], "no_ack": round(st["no_ack"], 2), "behind": [round(b, 2) for b in late],
         "memory_mb": [memory(pod) for pod in PODS or [None]], "gave_up": st["gave_up"], **({"stops": dict(stopped)} if end and LOCAL else {})})
    [times[k].clear() for k in times]
    stats.update(outages=0, no_ack=0.0, gave_up=0)
    behind[:] = [0.0] * len(PODS)


def start_server(i):
    env = {"GRAURI_DATA": ROOT + "/data", "GRAURI_CACHE": f"{ROOT}/cache-{i}", "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2", "GRAURI_API_KEY": HEAD["api-key"], "GRAURI_FLUSH_BYTES": "300000",
           "GRAURI_ADDRESS": f"127.0.0.1:{BASE + 2 * i}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{BASE + 2 * i + 1}", "HOSTNAME": f"crowd-{i}", "PATH": os.environ["PATH"]}
    log = open(f"{ROOT}/{i}.log", "ab")
    procs[i] = subprocess.Popen([BIN], env=env, stdout=log, stderr=log)


def ask(i, path, timeout):
    """One question to a server by itself: the text of a good answer, or nothing."""
    c = http.client.HTTPConnection("127.0.0.1", BASE + 2 * i, timeout=timeout)
    try:
        c.request("GET", path, headers=HEAD)
        r = c.getresponse()
        return r.read().decode() if r.status == 200 else ""
    except (OSError, http.client.HTTPException):
        return ""
    finally:
        c.close()


def pump(a, b):
    try:
        while data := a.recv(1 << 16):
            b.sendall(data)
    except OSError:
        pass
    for s in (a, b):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def serve(c):
    """The built-in service leads every new connection to a server that is ready."""
    for i in random.sample((0, 1), 2):
        try:
            if not ask(i, "/readyz", 0.5):
                continue
            to = socket.create_connection(("127.0.0.1", BASE + 2 * i), timeout=1)
        except OSError:
            continue
        [s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1) for s in (c, to)]
        to.settimeout(None)
        threading.Thread(target=pump, args=(to, c), daemon=True).start()
        return pump(c, to)
    c.close()


def accept(s):
    while True:
        threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()


leads = lambda i: "grauri_leader 1" in ask(i, "/metrics", 5)


def until(what, true):
    """Waits for something that a server must do within a minute."""
    end = time.time() + 60
    while not true():
        ended = [i for i, p in procs.items() if p.poll() is not None]
        assert not ended, f"server {ended[0]} ended by itself with code {procs[ended[0]].returncode}"
        assert time.time() < end, f"for a minute, {what}"
        if wrong:
            raise Stop()
        time.sleep(0.05)


def stops():
    """Stops the leader again and again, in turn in three ways, also while the clients pause."""
    r, wait = random.Random(f"{SEED}/stops"), 10
    while not finished.wait(wait):
        began, how, found = time.time(), (signal.SIGTERM, signal.SIGKILL, signal.SIGSTOP)[sum(stopped.values()) % 3], []
        until("no server leads", lambda: found.extend(i for i in (0, 1) if leads(i)) or found)
        i = found[0]
        procs[i].send_signal(how)
        if how == signal.SIGSTOP:
            # Longer than a takeover takes, so the other one leads when this one goes on.
            time.sleep(r.uniform(4, 8))
        else:
            try:
                procs[i].wait(60)
            except subprocess.TimeoutExpired:
                raise AssertionError(f"server {i} still runs 60 seconds after {how.name}")
            time.sleep(r.uniform(0, 3))
        taken = leads(1 - i)
        procs[i].send_signal(signal.SIGCONT) if how == signal.SIGSTOP else start_server(i)
        until(f"server {i} is not ready after its stop", lambda: ask(i, "/readyz", 1))
        stopped[how.name] += 1
        say({"stopped": sum(stopped.values()), "pod": i, "kind": how.name, "at": stamp(began), "taken_over": taken, "back": round(time.time() - began, 1)})
        wait = max(0, began + r.uniform(20, 40) - time.time())


def spoil():
    """SABOTAGE in a pause: a point is lost, or a shared point gets an older value of its writer or of another one."""
    if SABOTAGE == "lose":
        sabotaged.append(min(model[0]))
        return call("POST", C + "/points/delete?wait=true", {"points": sabotaged})
    if SABOTAGE == "other":
        # The value that was answered first, of those that another writer replaced later.
        old = min(((a[2], i, w, a[0]) for i, h in latest.items() for w, a in h.items() if a[2] < max(b[1] for b in h.values())), default=None)
        if old:
            sabotaged.append(old[1])
            call("PUT", C + "/points?wait=true", {"points": [common(*old[1:])]})
        return
    found = call("POST", C + "/points?consistency=all", {"ids": sorted(written), "with_payload": True})
    judge(found, {}, {}, set(), True)
    # Best one that its writer wrote at least twice, so the earlier counter was really sent.
    earlier = lambda p: before[p["payload"]["writer"]][p["id"]] or 0
    p = max(found, key=earlier)
    sabotaged.append(p["id"])
    call("PUT", C + "/points?wait=true", {"points": [common(p["id"], p["payload"]["writer"], earlier(p) or p["payload"]["n"] - 1)]})


def conduct():
    """Starts all clients, compares everything in each pause and once more at the end."""
    global start
    call("DELETE", C)
    call("PUT", C, {"vectors": {"size": DIM, "distance": "Dot"}})
    call("PUT", C + "/index?wait=true", {"field_name": "group", "field_schema": "integer"})
    # For a moment, the other pods may show an older collection or none.
    time.sleep(1)
    for pod in PODS:
        t = time.time()
        while scroll(pod):
            assert time.time() - t < PATIENCE, f"{pod} still shows an earlier collection after {PATIENCE} seconds"
            time.sleep(0.2)
    again_after.discard(404)
    clients, active = [threading.Thread(target=run, args=a) for a in [(writer, w) for w in range(W)] + [(searcher, s) for s in range(S)]], 0.0
    start = quiet[0] = since = time.time()
    [t.start() for t in clients + [stopper] * LOCAL]
    while time.time() - start < MINUTES * 60 and not wrong:
        time.sleep(0.1)
        if time.time() - since > INTERVAL:
            with cv:
                paused[0] = True
                cv.notify_all()
                while resting[0] < len(clients) and not wrong:
                    cv.wait(1)
            seconds = time.time() - since
            active += seconds
            if SABOTAGE not in ("", "back") and not sabotaged and written and model[0] and time.time() - start > MINUTES * 30:
                spoil()
            report(seconds, compare())
            with cv:
                paused[0] = False
                cv.notify_all()
            quiet[0] = since = time.time()
    finish()
    if wrong:
        raise Stop()
    [t.join() for t in clients]
    active += time.time() - since
    if LOCAL:
        stopper.join()
    report(active, compare(), True)
    if not LOCAL:
        call("DELETE", C)


def finish():
    with cv:
        finished.set()
        cv.notify_all()


def run(f, *a):
    """A wrong answer in one thread stops all of them."""
    try:
        f(*a)
    except Stop:
        pass
    except BaseException as e:
        if not isinstance(e, AssertionError):
            traceback.print_exc()
        with cv:
            wrong.append((str(e) if isinstance(e, AssertionError) else f"{type(e).__name__}: {e}", getattr(kept, "first", start), getattr(kept, "tries", 0)))
            cv.notify_all()


stopper = threading.Thread(target=run, args=(stops,))
say({"seed": SEED, "writers": W, "searchers": S, "minutes": MINUTES, "sabotage": SABOTAGE})
if LOCAL:
    [start_server(i) for i in (0, 1)]
    threading.Thread(target=accept, args=(socket.create_server(("127.0.0.1", BASE + 9), backlog=200),), daemon=True).start()
run(conduct)
finish()
if LOCAL:
    if stopper.ident:
        stopper.join()
    logs = {i: open(f"{ROOT}/{i}.log", errors="replace").read().splitlines() for i in procs}
    bad = [f"in the log of server {i}: {l}" for i in logs for l in logs[i] if "panicked" in l or "damaged" in l]
    wrong += [(l, start, 0) for l in bad[:1]]
    [(p.kill(), p.wait()) for p in procs.values()]
if wrong:
    text, first, tries = wrong[0]
    say(f"WRONG after {(time.time() - start) / 60:.1f} minutes (seed {SEED}): {text}")
    # What is needed to tell the order of events: the last request of the client that found it, and the changes of the point.
    named = re.search(r"point (\d+)", text)
    say({"request_sent": stamp(first), "tries": tries, "changes_of_the_point": history(int(named[1])) if named else []})
    if LOCAL:
        [say(l) for l in bad[:3]]
        [say(f"--- server {i}\n" + "\n".join(logs[i][-12:])) for i in logs]
        say(f"data and logs of the servers: {ROOT}")
elif LOCAL:
    shutil.rmtree(ROOT, ignore_errors=True)
unproven = not wrong and SABOTAGE and not sabotaged
if not wrong:
    say("SABOTAGE was not carried out, the run is too short for it" if unproven else "crowd ok")
os._exit(2 if unproven else bool(wrong))
