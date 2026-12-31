#!/usr/bin/env python3
"""Checks of backups, and restores to a chosen time.

usage: restore.py <grauri binary> <https://server/bucket> <access key> <secret key> <CA file> [older binary]
The bucket must exist; the folder restore-test in it is used. Needs root for a small file system in memory.
PORT sets the first of 40 ports, ONLY runs single parts (comma separated), LOG keeps what the servers print."""
import atexit, base64, hashlib, hmac, http.server, json, os, random, re, shutil, signal, subprocess, sys, tempfile, threading, time
from datetime import datetime, timezone
from urllib.parse import urlparse
import boto3, requests
from botocore.config import Config

BIN, URL, ACCESS, SECRET, CA = sys.argv[1:6]
OLD = sys.argv[6] if len(sys.argv) > 6 else None
PORT = int(os.environ.get("PORT", 7900))
at = urlparse(URL)
bucket = at.path.strip("/")
s3 = boto3.client("s3", endpoint_url=f"{at.scheme}://{at.netloc}", aws_access_key_id=ACCESS, aws_secret_access_key=SECRET, region_name="us-east-1", verify=CA, config=Config(s3={"addressing_style": "path"}))
root = tempfile.mkdtemp(dir=os.environ.get("BACKUP_TEST_DIR"))
running = {}
logs = open(os.environ.get("LOG", root + "/servers.log"), "ab")
R = random.Random(5)


@atexit.register
def end():
    [p.kill() for p in running.values()]
    subprocess.run(["umount", root + "/small"], stderr=subprocess.DEVNULL)
    shutil.rmtree(root, ignore_errors=True)


class Between(http.server.BaseHTTPRequestHandler):
    """Stands between Grauri and the storage: old objects, slow or no answers."""
    protocol_version = "HTTP/1.1"
    old = down = sealed = False
    slow = 0

    def pass_on(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        sealed = Between.sealed and self.command == "PUT" and ("/files/" in self.path or "/backups/" in self.path)
        if Between.down or sealed:
            self.send_response(503 if Between.down else 403)
            self.send_header("content-length", "0")
            return self.end_headers()
        r = requests.request(self.command, f"{at.scheme}://{at.netloc}{self.path}", data=body, headers=dict(self.headers), verify=CA)
        raw = r.content
        if Between.old and b"<LastModified>" in raw:
            raw = re.sub(rb"<LastModified>[^<]*<", b"<LastModified>2026-01-01T00:00:00.000Z<", raw)
        self.send_response(r.status_code)
        for k, v in r.headers.items():
            if k.lower() not in ("content-length", "transfer-encoding", "connection", "content-encoding"):
                self.send_header(k, v)
        self.send_header("content-length", str(len(raw)))
        self.end_headers()
        for i in range(0, len(raw), 1 << 20):
            self.wfile.write(raw[i : i + (1 << 20)])
            if "/files/" in self.path and self.command == "GET":
                time.sleep(Between.slow)

    do_GET = do_PUT = do_POST = do_DELETE = do_HEAD = pass_on

    def log_message(self, *a):
        pass


between = http.server.ThreadingHTTPServer(("127.0.0.1", PORT + 39), Between)
# Checks that stop close their connection.
between.handle_error = lambda *a: None
threading.Thread(target=between.serve_forever, daemon=True).start()


def server(n, folder, data=None, binary=BIN, between=False, **env):
    port = PORT + 2 * n
    base = f"http://127.0.0.1:{PORT + 39}/{bucket}" if between else URL
    data = data or tempfile.mkdtemp(dir=root)
    env = {"GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_BACKUP_URL": f"{base}/restore-test/{folder}", "GRAURI_BACKUP_CHECK_HOURS": "0",
           "GRAURI_BACKUP_ACCESS_KEY": ACCESS, "GRAURI_BACKUP_SECRET_KEY": SECRET, "GRAURI_BACKUP_CA": CA, "HOSTNAME": f"node{n}", **env}
    running[n] = subprocess.Popen([binary], env=env, stdout=logs, stderr=logs)
    for _ in range(600):
        try:
            if requests.get(f"http://127.0.0.1:{port}/readyz").ok:
                return data
        except requests.ConnectionError:
            assert running[n].poll() is None, "the server ended, see " + logs.name
        time.sleep(0.05)
    raise SystemExit("server is not ready")


def stop(n, how=signal.SIGKILL):
    p = running.pop(n)
    p.send_signal(how)
    p.wait(30)


def call(n, method, path, body=None, fine=True):
    r = requests.request(method, f"http://127.0.0.1:{PORT + 2 * n}{path}", json=body)
    out = r.json()
    if fine:
        assert r.status_code == 200, (path, r.status_code, out)
        return out["result"]
    return r.status_code, out.get("result") or out["status"]["error"]


def backup(n):
    while True:
        time.sleep(1.1)
        code, r = call(n, "POST", "/backups", fine=False)
        if code != 409:  # The first one on time can be running.
            assert code == 200, r
            return r["name"]


def metric(n, name):
    text = requests.get(f"http://127.0.0.1:{PORT + 2 * n}/metrics").text
    return next((int(l.split()[1]) for l in text.splitlines() if l.startswith(f"grauri_{name} ")), None)


def rows(n, name):
    r = call(n, "POST", f"/collections/{name}/points/scroll", {"limit": 100000, "with_vector": True})
    return {p["id"]: (p["payload"], p["vector"]) for p in r["points"]}


def put(n, name, points):
    call(n, "PUT", f"/collections/{name}/points?wait=true", {"points": points})


def create(n, name, size=2):
    call(n, "PUT", f"/collections/{name}", {"vectors": {"size": size, "distance": "Dot"}})


def text(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds")


def when(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def moment():
    """A time that is not the same millisecond as any write."""
    time.sleep(0.004)
    t = time.time()
    time.sleep(0.004)
    return t


def copied(n, t, seconds=60):
    end = time.time() + seconds
    while time.time() < end:
        all = call(n, "GET", "/backups")
        if all and "until" in all[-1] and when(all[-1]["until"]) >= t:
            return
        time.sleep(0.3)
    raise AssertionError(f"the logs up to {text(t)} were not copied: {all[-1:]}")


def folder(name, sub=""):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"restore-test/{name}/{sub}")
    return {o["Key"]: o["Size"] for p in pages for o in p.get("Contents", [])}


def read(key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def write(key, body):
    s3.put_object(Bucket=bucket, Key=key, Body=body)


def index(name, b):
    return json.loads(read(f"restore-test/{name}/backups/{b}.json"))


def stored(name):
    return sorted(k.rsplit("/", 1)[1][:-5] for k in folder(name, "backups/"))


def aged(name, b, days):
    """Gives a backup the name of an earlier day."""
    old = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(time.time() - days * 86400))
    write(f"restore-test/{name}/backups/{old}.json", read(f"restore-test/{name}/backups/{b}.json"))
    s3.delete_object(Bucket=bucket, Key=f"restore-test/{name}/backups/{b}.json")
    return old


def on_time(name, known, seconds=60):
    """Waits for a backup that nobody asked for."""
    end = time.time() + seconds
    while not set(stored(name)) - set(known):
        assert time.time() < end, "no backup was made on time"
        time.sleep(0.5)
    return stored(name)[-1]


def hurt(key):
    was = read(key)
    now = bytearray(was)
    now[len(now) // 2] ^= 1
    write(key, bytes(now))
    return was


def scratch(data):
    dir = data + "/cache"
    return [d for d in os.listdir(dir) if d.startswith(("check", "restore"))] if os.path.isdir(dir) else []


def settled(data):
    """Waits until no files are merged in the background, which takes and gives room."""
    look = lambda: {f: os.path.getsize(f"{data}/{f}") for f in os.listdir(data) if f.startswith("seg-")}
    was = None
    while was != (was := look()):
        time.sleep(1.5)


def proof():
    data = server(0, "proof", between=True)
    create(0, "docs", 256)
    create(0, "none")
    for i in range(0, 8000, 1000):
        put(0, "docs", [{"id": i + k, "vector": [i + k] + [0.25] * 255, "payload": {"n": i + k}} for k in range(1000)])
        i % 3000 == 0 and backup(0)
    call(0, "POST", "/collections/docs/points/delete?wait=true", {"points": list(range(0, 8000, 7))})
    b = backup(0)
    begin = time.time()
    assert call(0, "POST", "/backups/check") == {"backup": b, "result": "proven"}
    print(f"check of {sum(f['size'] for f in index('proof', b)['files']) >> 20} MB: {time.time() - begin:.2f} s")
    last = call(0, "GET", "/backups")[-1]
    assert last["check"]["result"] == "proven" and time.time() - when(last["check"]["time"]) < 9 and last["collections"] == {"docs": 6857, "none": 0}, last
    assert time.time() - metric(0, "backup_check_last_success_timestamp_seconds") < 9 and metric(0, "backup_check_failures_total") == 0
    assert scratch(data) == [], "files of the check are left"
    # Each kind of damage is found, and nothing is reported as proven afterwards.
    entry = f"restore-test/proof/backups/{b}.json"
    # The backup that follows the first finding would repair the files too early.
    Between.sealed = True
    files = ["restore-test/proof/files/" + f["sha256"] for f in index("proof", b)["files"]]
    fails = 0

    def broken(say):
        nonlocal fails
        fails += 1
        code, why = call(0, "POST", "/backups/check", {"backup": b}, fine=False)
        assert code == 502 and say in why, (code, why)
        shown = next(x for x in call(0, "GET", "/backups") if x["name"] == b)
        assert shown["check"]["result"] == "damaged" and say in shown["check"]["problem"], shown
        assert metric(0, "backup_check_failures_total") == fails

    for f in files:
        was = hurt(f)
        broken("is damaged")
        s3.delete_object(Bucket=bucket, Key=f)
        broken("is missing")
        write(f, was)
    good = read(entry)
    i = json.loads(good)
    if len(i["files"]) > 1:
        write(entry, json.dumps({**i, "files": i["files"][:-1]}))
        broken("the collection docs")
    i["contents"]["collections"]["docs"]["points"] += 1
    write(entry, json.dumps(i))
    broken("6857 points instead of 6858")
    write(entry, good)
    assert call(0, "POST", "/backups/check", {"backup": b})["result"] == "proven"
    # A backup without the values, as older versions made them.
    for k in ("contents", "moment", "log"):
        i.pop(k)
    write("restore-test/proof/backups/20260101T000000Z.json", json.dumps(i))
    old = {"backup": "20260101T000000Z"}
    assert call(0, "POST", "/backups/check", old)["result"] == "not comparable"
    shown = call(0, "GET", "/backups")[0]
    assert shown["check"]["result"] == "not comparable" and "until" not in shown, shown
    assert call(0, "POST", "/backups/restore", {**old, "collection": "docs", "as": "old"})["collections"] == ["old"] and rows(0, "old") == rows(0, "docs")
    code, why = call(0, "POST", "/backups/restore", {"time": "2026-01-02T00:00:00Z", "replace": True}, fine=False)
    assert code == 400 and "older version" in why, why
    # The next backup repairs a file that a check found damaged, if it is still in use here:
    # files are merged in the background, so wait until that is done.
    Between.sealed = False
    used, b = None, backup(0)
    while used != (used := index("proof", b)["files"]):
        b = backup(0)
    hurt("restore-test/proof/files/" + index("proof", b)["files"][0]["sha256"])
    call(0, "POST", "/backups/check", {"backup": b}, fine=False)
    again = backup(0)
    assert call(0, "POST", "/backups/check")["backup"] == again and call(0, "POST", "/backups/check", {"backup": b})["result"] == "proven"
    stop(0)
    print("proof: complete backups are proven, damaged and missing files are found")


def versions():
    if not OLD:
        return print("SKIPPED versions: backups of an older version and going back to it were not tested, because no older binary was given", flush=True)
    data = server(0, "versions", binary=OLD)
    # Backups name what they hold since 0.11.
    knows = [int(x) for x in requests.get(f"http://127.0.0.1:{PORT}/").json()["build"].split(".")[:2]] >= [0, 11]
    create(0, "docs")
    put(0, "docs", [{"id": i, "vector": [i, 1], "payload": {"n": i}} for i in range(500)])
    a = backup(0)
    want = rows(0, "docs")
    stop(0, signal.SIGTERM)
    server(0, "versions", data, GRAURI_BACKUP_LOG_SECONDS="5")
    result = call(0, "POST", "/backups/check", {"backup": a})["result"]
    assert result == ("proven" if knows else "not comparable"), result
    assert call(0, "POST", "/backups/restore", {"backup": a, "collection": "docs", "as": "x"}) and rows(0, "x") == want
    b = backup(0)
    put(0, "docs", [{"id": 1, "vector": [0, 0], "payload": {"n": "later"}}])
    copied(0, time.time())
    stop(0, signal.SIGTERM)
    # Back to the older version: it restores new backups and removes nothing that they need.
    parts = folder("versions", "logs/")
    server(0, "versions", data, binary=OLD)
    call(0, "DELETE", "/collections/x")
    assert call(0, "POST", "/backups/restore", {"backup": b, "collection": "docs", "as": "x"}) and rows(0, "x") == want
    backup(0)
    assert parts.items() <= folder("versions", "logs/").items()
    stop(0)
    print("versions: old backups stay readable, and new ones can be read by the older version")


def times():
    """Random changes; every state can be had again by its time."""
    data = server(0, "times", between=True, GRAURI_BACKUP_LOG_SECONDS="5")
    server(1, "times")
    create(0, "docs")
    model, states = {}, []
    names = []
    for step in range(150):
        kind = R.random()
        ids = [R.randrange(60) for _ in range(R.randrange(1, 9))]
        if kind < 0.6:
            put(0, "docs", [{"id": i, "vector": [step, i], "payload": {"n": step}} for i in set(ids)])
            model |= {i: ({"n": step}, [step, i]) for i in ids}
        elif kind < 0.8:
            call(0, "POST", "/collections/docs/points/delete?wait=true", {"points": ids})
            [model.pop(i, None) for i in ids]
        elif kind < 0.9:
            call(0, "POST", "/collections/docs/points/payload?wait=true", {"payload": {"m": step}, "points": ids})
            model |= {i: ({**model[i][0], "m": step}, model[i][1]) for i in ids if i in model}
        else:
            if "extra" in names:
                call(0, "DELETE", "/collections/extra")
                names.remove("extra")
            else:
                create(0, "extra")
                names.append("extra")
        states.append((moment(), dict(model), list(names)))
        if step in (10, 60, 110):
            backup(0)
        elif step % 25 == 24:
            time.sleep(6)
    # Large changes, so that the log changes many times between two rounds.
    begin, big = time.time(), 0
    for step in range(12):
        filler = os.urandom(1 << 19).hex()
        for k in range(20):
            put(0, "docs", [{"id": 1000 + k, "vector": [step, k], "payload": {"big": filler, "k": k}}])
            big += 1
        model |= {1000 + k: ({"big": filler, "k": k}, [step, k]) for k in range(20)}
        states.append((moment(), dict(model), list(names)))
    print(f"times: {big} MB in {time.time() - begin:.1f} s while the logs are copied")
    copied(0, states[-1][0])
    late = moment()
    copied(0, late)
    states.append((late, dict(model), list(names)))
    all = call(0, "GET", "/backups")
    assert len(all) >= 3
    first = when(all[0]["moment"])
    tried = [s for s in states if s[0] > first]
    chosen = R.sample(tried[:-13], 25) + tried[-13:]
    for t, want, others in chosen:
        plan = call(1, "POST", "/backups/restore/preview", {"time": text(t)})
        r = call(1, "POST", "/backups/restore", {"time": text(t), "replace": True})
        assert rows(1, "docs") == want, (text(t), r)
        assert (plan["backup"], plan["collections"]) == (r["backup"], sorted(r["collections"])), (plan, r)
        assert ("extra" in r["collections"]) == ("extra" in others), (text(t), r, others)
    # The same from the first backup: all logs in between make one chain.
    r = call(1, "POST", "/backups/restore", {"time": text(late), "backup": all[0]["name"], "collection": "docs", "as": "long"})
    assert rows(1, "long") == model and r["backup"] == all[0]["name"]
    print(f"times: {len(chosen)} times between two writes give exactly the state of that time")
    for t, say in ((first - 5, "no backup"), (time.time() + 60, "newest moment")):
        code, why = call(1, "POST", "/backups/restore", {"time": text(t), "replace": True}, fine=False)
        assert code == 400 and say in why, (code, why)
        code, why = call(1, "POST", "/backups/restore/preview", {"time": text(t)}, fine=False)
        assert code == 400 and say in why, (code, why)
    for wrong in ("yesterday", "2026-01-01T00:00:00", 5):
        assert call(1, "POST", "/backups/restore", {"time": wrong}, fine=False)[0] == 400
    code, why = call(1, "POST", "/backups/restore", {"time": text(tried[0][0]), "collection": "nobody"}, fine=False)
    assert code == 404, why
    # A quiet time costs one small object, however long it is.
    n = len(folder("times", "logs/"))
    time.sleep(12)
    assert len(folder("times", "logs/")) == n
    copied(0, time.time() - 6)
    # Damaged and missing parts are found and never skipped.
    b = all[-1]["name"]
    assert call(0, "POST", "/backups/check", {"backup": b})["result"] == "proven"
    parts = [k for k in folder("times", "logs/") if not k.endswith("until")]
    parts = [k for k in parts if int(k.split("/")[-1].split("-")[2]) > when(all[-1]["moment"]) * 1000]
    largest = max(parts, key=lambda k: folder("times", "logs/")[k])
    # The end of a log names the next one. Without it, nothing shows that there is more.
    ends = [k for k in parts if len(k.split("/")[-1].split("-")) == 5]
    assert ends, "the log did not change"
    Between.sealed = True
    lose = lambda k: s3.delete_object(Bucket=bucket, Key=k)
    for part, harm, say in ((largest, hurt, "is damaged"), (largest, lose, "missing"), (ends[0], lose, "missing"), (ends[-1], lose, "missing")):
        was = read(part)
        harm(part)
        # From the newest backup, and from the first over all others.
        for name in (b, all[0]["name"]):
            code, why = call(0, "POST", "/backups/check", {"backup": name}, fine=False)
            assert code == 502 and say in why, (part, name, code, why)
        print("times: check:", why[-90:])
        code, why = call(1, "POST", "/backups/restore", {"time": text(late), "replace": True}, fine=False)
        assert code in (400, 502) and rows(1, "docs"), (code, why)
        print("times: restore:", why[-110:])
        write(part, was)
    assert call(0, "POST", "/backups/check", {"backup": b})["result"] == "proven"
    Between.sealed = False
    assert call(1, "POST", "/backups/restore", {"time": text(late), "replace": True})
    held = [f for f in os.listdir(data) if f.startswith("log-")]
    assert len(held) < 9, held
    stop(0), stop(1)
    print("times: damaged and missing logs are found")


def leaders():
    """The lead changes between restore points, by a stop and by a kill."""
    data = tempfile.mkdtemp(dir=root)
    pair = {"GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "2", "GRAURI_BACKUP_LOG_SECONDS": "5"}
    server(0, "leaders", data, **pair)
    server(1, "leaders", data, **pair)
    server(2, "leaders")
    leads = lambda: next((n for n in (0, 1) if n in running and metric(n, "leader") == 1), None)
    create(leads(), "docs")
    backup(leads())
    states, n = [], 0

    def writes(seconds):
        nonlocal n
        end = time.time() + seconds
        while time.time() < end:
            on = leads()
            if on is None:
                time.sleep(0.05)
                continue
            n += 1
            put(on, "docs", [{"id": n % 50, "vector": [n, 1], "payload": {"n": n}}, {"id": 99, "vector": [n, 1], "payload": {"n": n}}])
            states.append((moment(), n))
            time.sleep(0.02)

    refused = 0
    for how in (signal.SIGTERM, signal.SIGKILL, signal.SIGTERM, signal.SIGKILL):
        writes(7)
        # Right after a copy, so that some writes are not copied when the leader ends.
        copied(leads(), states[-1][0])
        writes(2)
        old = leads()
        stop(old, how)
        end = time.time() + 30
        while leads() is None:
            assert time.time() < end, "nobody leads"
            time.sleep(0.05)
        writes(3)
        server(old, "leaders", data, **pair)
        count = len(states)
        writes(5)
        copied(leads(), states[-1][0])
        unknown = 0
        for t, want in states[count - 90 :]:
            code, r = call(2, "POST", "/backups/restore", {"time": text(t), "replace": True}, fine=False)
            if code == 400:
                assert how == signal.SIGKILL and "the lead changed" in r, (how, r)
                unknown += 1
                a, b = re.findall(r"\d{4}-\S+Z", r)
                got = []
                for x in (a, b):
                    call(2, "POST", "/backups/restore", {"time": x, "replace": True})
                    got.append(rows(2, "docs")[99][0]["n"])
                assert got[0] <= want <= got[1], (got, want)
            else:
                assert code == 200 and rows(2, "docs")[99][0]["n"] == want, (text(t), want, r)
        assert (unknown > 0) == (how == signal.SIGKILL), "nothing was unknown after a kill"
        refused += unknown
        print(f"leaders: after {how.name}, {90 - unknown} times are exact, {unknown} refused with the nearest two")
    assert len(call(leads(), "GET", "/backups")) == 1, "the chain was not continued"
    check = call(leads(), "POST", "/backups/check")
    assert check["result"] == "proven"
    [stop(i) for i in (0, 1, 2)]
    print("leaders: one chain over all changes of the lead")


def watch():
    """A standby knows too that the leader is busy with a backup."""
    data = tempfile.mkdtemp(dir=root)
    for n in (0, 1):
        server(n, "watch", data, between=True, GRAURI_ADVERTISE="127.0.0.1", GRAURI_TAKEOVER_SECONDS="2")
    create(0, "docs")
    put(0, "docs", [{"id": 1, "vector": [1, 1]}])
    backup(0)
    now = lambda: [call(n, "GET", "/backups/running") for n in (0, 1)]
    assert now() == [{"backup": False, "check": False, "restore": False}] * 2, now()
    Between.slow = 3
    work = threading.Thread(target=call, args=(0, "POST", "/backups/check", {}))
    work.start()
    time.sleep(1.5)
    seen = now()
    Between.slow = 0
    work.join()
    assert [s["check"] for s in seen] == [True, True], seen
    assert call(0, "GET", "/backups") == call(1, "GET", "/backups")
    stop(0), stop(1)
    print("watch: a standby tells what the leader does")


def fork():
    """The data directory goes back to an older copy. Its new history is another one."""
    data = server(0, "fork", GRAURI_BACKUP_LOG_SECONDS="5")
    create(0, "docs")
    backup(0)
    put(0, "docs", [{"id": 1, "vector": [1, 1], "payload": {"n": "before"}}])
    before = moment()
    copied(0, before)
    stop(0, signal.SIGTERM)
    shutil.copytree(data, data + "-copy")
    server(0, "fork", data, GRAURI_BACKUP_LOG_SECONDS="5")
    put(0, "docs", [{"id": 1, "vector": [1, 1], "payload": {"n": "lost branch"}}])
    lost = moment()
    copied(0, lost)
    stop(0, signal.SIGKILL)
    gap = moment()
    server(0, "fork", data + "-copy", GRAURI_BACKUP_LOG_SECONDS="5")
    put(0, "docs", [{"id": 2, "vector": [1, 1], "payload": {"n": "new branch"}}])
    copied(0, time.time())
    new = moment()
    copied(0, new)
    assert len(call(0, "GET", "/backups")) >= 2, "no new backup was made"
    server(1, "fork")
    for t, want in ((before, {1: "before"}), (lost, {1: "lost branch"}), (new, {1: "before", 2: "new branch"})):
        call(1, "POST", "/backups/restore", {"time": text(t), "replace": True})
        assert {i: p["n"] for i, (p, _) in rows(1, "docs").items()} == want, want
    code, why = call(1, "POST", "/backups/restore", {"time": text(gap), "replace": True}, fine=False)
    assert code == 400 and "newest moment" in why, (code, why)
    stop(0), stop(1)
    print("fork: two histories are not mixed")


def outage():
    """Without the storage, logs are held back, but not for ever, and a new backup closes the gap."""
    data = server(0, "outage", between=True, GRAURI_BACKUP_LOG_SECONDS="5")
    create(0, "docs")
    backup(0)
    good = moment()
    copied(0, good)
    Between.down = True
    filler = os.urandom(1 << 20).hex()
    for i in range(700):
        put(0, "docs", [{"id": i % 20, "vector": [i, 1], "payload": {"big": filler}}])
    gap = moment()
    held = sum(os.path.getsize(f"{data}/{f}") for f in os.listdir(data) if f.startswith("log-"))
    print(f"outage: {held >> 20} MB of logs after 1400 MB of changes")
    assert held < 20 * (68 << 20)
    Between.down = False
    copied(0, time.time(), 120)
    now = moment()
    copied(0, now)
    server(1, "outage")
    call(1, "POST", "/backups/restore", {"time": text(good)})
    code, why = call(1, "POST", "/backups/restore", {"time": text(gap), "replace": True}, fine=False)
    assert code == 400, why
    call(1, "POST", "/backups/restore", {"time": text(now), "replace": True})
    assert rows(1, "docs") == rows(0, "docs")
    assert metric(0, "backup_log_failures_total") > 0
    stop(0), stop(1)
    print("outage: the gap is refused, a new backup follows")


def disk():
    """The check leaves the reserve alone and removes its files, also after a crash."""
    small = root + "/small"
    os.mkdir(small)
    subprocess.run(["mount", "-t", "tmpfs", "-o", "size=700m", "tmpfs", small], check=True)
    server(0, "disk", small + "/data", between=True)
    create(0, "docs")
    for i in range(120):
        put(0, "docs", [{"id": i, "vector": [i, 1], "payload": {"big": os.urandom(1 << 19).hex()}}])
    backup(0)
    settled(small + "/data")
    b = backup(0)
    settled(small + "/data")
    free = lambda: metric(0, "disk_free_bytes") - metric(0, "disk_reserve_bytes")

    def ballast(mb):
        with open(small + "/ballast", "wb") as f:
            f.write(b"x" * (mb << 20))

    size = sum(f["size"] for f in index("disk", b)["files"]) >> 20
    ballast((free() >> 20) - size + 20)
    code, why = call(0, "POST", "/backups/check", fine=False)
    assert code == 502 and "not enough free space" in why, why
    print("disk:", why)
    os.remove(small + "/ballast")
    # Room is there at the start and taken by others meanwhile.
    Between.slow = 0.03
    answer = []
    t = threading.Thread(target=lambda: answer.append(call(0, "POST", "/backups/check", fine=False)))
    t.start()
    while not scratch(small + "/data"):
        time.sleep(0.01)
    time.sleep(0.5)
    ballast((free() >> 20) - 40)
    t.join()
    assert answer[0][0] == 502 and "not enough free space" in answer[0][1], answer
    assert scratch(small + "/data") == []
    put(0, "docs", [{"id": 1, "vector": [1, 1], "payload": {"n": 1}}])
    assert call(0, "GET", "/backups")[-1]["check"] is None, "a check that was not finished says nothing"
    os.remove(small + "/ballast")
    # Killed in the middle.
    t = threading.Thread(target=lambda: requests.post(f"http://127.0.0.1:{PORT}/backups/check"), daemon=True)
    threading.excepthook = lambda a: None
    t.start()
    while not scratch(small + "/data"):
        time.sleep(0.01)
    time.sleep(0.5)
    stop(0)
    assert scratch(small + "/data"), "it was killed too late to show anything"
    Between.slow = 0
    server(0, "disk", small + "/data", between=True)
    assert scratch(small + "/data") == [], "files of the check are left after a crash"
    assert call(0, "POST", "/backups/check")["result"] == "proven"
    stop(0)
    subprocess.run(["umount", small])
    print("disk: the reserve stays free, nothing is left behind")


def cleaning():
    """What a kept backup needs stays, however old it is. The rest goes, except files of others."""
    Between.old = True
    server(0, "cleaning", between=True, GRAURI_BACKUP_LOG_SECONDS="5")
    server(1, "cleaning")
    create(0, "docs")
    states = []
    for i in range(5):
        backup(0)
        for k in range(3):
            put(0, "docs", [{"id": k, "vector": [i, k], "payload": {"i": i}}, {"id": 9, "vector": [i, k], "payload": {"i": i * 10 + k}}])
            states.append((moment(), i * 10 + k))
        copied(0, states[-1][0])
    foreign = ["restore-test/other/logs/x", "restore-test/cleaning2/files/y", "logs/z", "restore-test/cleaning/mine/a"]
    [write(k, b"others") for k in foreign]
    write("restore-test/cleaning/files/unused", b"x")
    write("restore-test/cleaning/logs/00000000000000aa/0000000000000-0000000000020-0000000000001-exact", b"x")
    before = folder("cleaning")
    # The two oldest get names of long ago; their moment stays.
    names = [b["name"] for b in call(0, "GET", "/backups")]
    for n, old in zip(names[:2], ("20240101T000000Z", "20240102T000000Z")):
        write(f"restore-test/cleaning/backups/{old}.json", read(f"restore-test/cleaning/backups/{n}.json"))
        s3.delete_object(Bucket=bucket, Key=f"restore-test/cleaning/backups/{n}.json")
    backup(0)
    after = folder("cleaning")
    assert not any("/backups/2024" in k or k.endswith("unused") or "00aa/" in k for k in after), after
    parts = lambda all: {k for k in all if "/logs/" in k and not k.endswith("until")}
    assert parts(after) < parts(before), "logs that nothing needs were kept"
    kept = when(call(0, "GET", "/backups")[0]["moment"])
    assert all(read(k) == b"others" for k in foreign), "files of others were touched"
    good = 0
    for t, want in states:
        code, r = call(1, "POST", "/backups/restore", {"time": text(t), "replace": True}, fine=False)
        if t >= kept:
            assert code == 200 and rows(1, "docs")[9][0]["i"] == want, (t, want, r)
            good += 1
        else:
            assert code == 400, r
    assert good == 9, good
    for b in call(0, "GET", "/backups"):
        assert call(0, "POST", "/backups/check", {"backup": b["name"]})["result"] == "proven"
    Between.old = False
    stop(0), stop(1)
    print("cleaning: every time since the oldest kept backup can still be restored")


def busy():
    """Writes go on while backups and checks run."""
    server(0, "busy", GRAURI_BACKUP_LOG_SECONDS="5")
    create(0, "a"), create(0, "b"), create(0, "big", 768)
    for i in range(0, 60000, 1000):
        put(0, "big", [{"id": i + k, "vector": [i + k] + [0.5] * 767} for k in range(1000)])
    stopped, longest, count = threading.Event(), {"alone": 0, "check": 0, "backup": 0}, [0]
    phase = ["alone"]

    def go():
        while not stopped.is_set():
            count[0] += 1
            for n in "ab":
                begin, now = time.time(), phase[0]
                put(0, n, [{"id": 1, "vector": [1, 1], "payload": {"n": count[0]}}])
                longest[now] = max(longest[now], time.time() - begin)

    t = threading.Thread(target=go)
    t.start()
    time.sleep(3)
    names = []
    for _ in range(4):
        phase[0] = "backup"
        names.append(backup(0))
        phase[0] = "check"
        begin = time.time()
        assert call(0, "POST", "/backups/check")["result"] == "proven"
        took = time.time() - begin
    memory = int(next(l for l in open(f"/proc/{running[0].pid}/status") if l.startswith("VmHWM")).split()[1]) >> 10
    end = moment()
    stopped.set()
    t.join()
    copied(0, end)
    size = sum(f["size"] for f in index("busy", names[-1])["files"]) >> 20
    print(f"busy: check of {size} MB in {took:.1f} s; longest write " + ", ".join(f"{k} {v * 1000:.0f} ms" for k, v in longest.items()) + f"; largest memory {memory} MB")
    server(1, "busy")
    begin = time.time()
    call(1, "POST", "/backups/restore", {"time": text(end)})
    a, b = (rows(1, n)[1][0]["n"] for n in "ab")
    assert b <= a <= b + 1 and a >= count[0] - 5, (a, b, count)
    print(f"busy: restored to a time in {time.time() - begin:.1f} s")
    stop(0), stop(1)


def schedule():
    """The leader checks by itself, and a new one remembers that."""
    data = server(0, "schedule", GRAURI_BACKUP_CHECK_HOURS="1", GRAURI_BACKUP_LOG_SECONDS="5")
    create(0, "docs")
    # A time that the leader does not know is missing, and never 0 or 1.
    real = lambda: all(metric(0, f"backup_{n}last_success_timestamp_seconds") not in (0, 1) for n in ("", "check_", "log_"))
    end = time.time() + 90
    while not metric(0, "backup_check_last_success_timestamp_seconds"):
        assert real(), "a time was exported before it was known"
        assert time.time() < end, "no check was made"
        time.sleep(0.5)
    first = metric(0, "backup_check_last_success_timestamp_seconds")
    stop(0)
    server(0, "schedule", data, GRAURI_BACKUP_CHECK_HOURS="1", GRAURI_BACKUP_LOG_SECONDS="5")
    end = time.time() + 60
    while not metric(0, "backup_check_last_success_timestamp_seconds"):
        assert real(), "a time was exported before it was known"
        assert time.time() < end, "the last check was forgotten"
        time.sleep(0.5)
    assert abs(metric(0, "backup_check_last_success_timestamp_seconds") - first) <= 2, "it was checked again"
    assert time.time() - metric(0, "backup_log_last_success_timestamp_seconds") < 20
    stop(0)
    for wrong in ({"GRAURI_BACKUP_CHECK_HOURS": "x"}, {"GRAURI_BACKUP_CHECK_HOURS": "745"}, {"GRAURI_BACKUP_LOG_SECONDS": "4"}):
        try:
            server(0, "schedule", data, **wrong)
        except AssertionError:
            assert running.pop(0).returncode == 2
        else:
            raise SystemExit(f"{wrong} was accepted")
    print("schedule: checks run by themselves")


def newcomer():
    """A new, empty installation beside real backups makes none on time and does not push them out."""
    server(0, "newcomer")
    create(0, "docs")
    put(0, "docs", [{"id": i, "vector": [i, 1], "payload": {"n": i}} for i in range(50)])
    backup(0)
    put(0, "docs", [{"id": 50, "vector": [5, 0], "payload": {"n": 50}}])
    backup(0)
    want = rows(0, "docs")
    stop(0)
    # The real ones are weeks old: older than the interval and than the days to keep.
    real = [aged("newcomer", b, 40 - i) for i, b in enumerate(stored("newcomer"))]
    assert len(real) >= 2 and stored("newcomer") == real
    server(1, "newcomer")
    end = time.time() + 60
    while not metric(1, "backup_last_success_timestamp_seconds"):
        assert time.time() < end, "the schedule never asked the storage"
        time.sleep(0.5)
    time.sleep(3)
    while call(1, "GET", "/backups/running")["backup"]:
        time.sleep(0.5)
    assert stored("newcomer") == real, "an empty installation made a backup on time"
    # Asked for, empty ones are made. They are not the latest, and the real ones stay.
    empty = [backup(1) for _ in range(3)]
    assert stored("newcomer") == real + empty, "empty backups pushed the real ones out"
    assert call(1, "POST", "/backups/restore/preview", {"backup": "latest"})["backup"] == real[-1]
    r = call(1, "POST", "/backups/restore", {"backup": empty[-1]})
    assert r["collections"] == [] and "no collections" in r["note"], r
    r = call(1, "POST", "/backups/restore", {"backup": "latest"})
    assert r["backup"] == real[-1] and r["collections"] == ["docs"] and "note" not in r, r
    assert rows(1, "docs") == want and len(want) == 51
    # It has no accounts, so a restore that asks for them is refused.
    code, why = call(1, "POST", "/backups/restore", {"backup": "latest", "replace": True, "accounts": True}, fine=False)
    assert code == 400 and "no users and no API keys" in why, why
    # Three newer ones with data, and the old ones go.
    new = [backup(1) for _ in range(3)]
    now = stored("newcomer")
    assert not set(real) & set(now) and set(empty + new) <= set(now), now
    stop(1)
    print("newcomer: an empty installation leaves the real backups alone, and latest is the newest with data")


def early():
    """An application creates its collection before the restore. It has no points, so the real backups stay."""
    server(0, "early")
    create(0, "docs")
    put(0, "docs", [{"id": i, "vector": [i, 1], "payload": {"n": i}} for i in range(50)])
    backup(0)
    want = rows(0, "docs")
    stop(0)
    real = [aged("early", b, 40 - i) for i, b in enumerate(stored("early"))]
    server(1, "early")
    create(1, "own")
    time.sleep(35)
    assert stored("early") == real, "an installation without points made a backup on time"
    # Asked for, they are made, and the three newest with points stay beside them.
    new = [backup(1) for _ in range(3)]
    assert stored("early") == real + new, "backups without points pushed the real ones out"
    assert call(1, "POST", "/backups/restore", {"backup": real[-1]})["collections"] == ["docs"]
    assert rows(1, "docs") == want and len(want) == 50
    stop(1)
    print("early: collections without points leave the real backups alone")


def piece():
    """After a restore of only a part, no backup on time becomes the latest."""
    server(0, "piece")
    for c in "ab":
        create(0, c)
        put(0, c, [{"id": i, "vector": [i, 1], "payload": {"c": c}} for i in range(10)])
    backup(0)
    want = {c: rows(0, c) for c in "ab"}
    stop(0)
    real = [aged("piece", b, 9 - i) for i, b in enumerate(stored("piece"))]
    # One restores a single collection, and for the other a restore of everything fails after the first one.
    server(1, "piece"), server(2, "piece")
    r = call(1, "POST", "/backups/restore", {"backup": "latest", "collection": "a"})
    assert r["collections"] == ["a"] and "no backup is made on time before" in r["note"], r
    create(2, "own")
    call(2, "POST", "/collections/aliases", {"actions": [{"create_alias": {"alias_name": "b", "collection_name": "own"}}]})
    code, why = call(2, "POST", "/backups/restore", {"backup": "latest", "replace": True}, fine=False)
    assert code == 409 and "Alias" in why, why
    assert rows(2, "a") == want["a"]
    time.sleep(35)
    assert stored("piece") == real, "a part became a backup on time"
    r = call(1, "POST", "/backups/restore", {"backup": "latest", "collection": "b"})
    assert r["backup"] == real[-1] and rows(1, "b") == want["b"], r
    call(2, "POST", "/collections/aliases", {"actions": [{"delete_alias": {"alias_name": "b"}}]})
    r = call(2, "POST", "/backups/restore", {"backup": "latest", "replace": True})
    assert r["backup"] == real[-1] and sorted(r["collections"]) == ["a", "b"] and "note" not in r, r
    assert {c: rows(2, c) for c in "ab"} == want
    # Everything is back, so backups go on.
    assert set(index("piece", on_time("piece", real))["collections"]) == {"a", "b", "own"}
    stop(1), stop(2)
    print("piece: no backup on time while only a part is back, and one after everything is")


def cell():
    """A cell that holds only parts of a collection of another cell is not empty: it makes backups on time."""
    KEY = "the-key-of-all-cells"
    send = lambda n, method, path, body=None: requests.request(method, f"http://127.0.0.1:{PORT + 2 * n}{path}", json=body, headers={"api-key": KEY})
    data = server(0, "cell", GRAURI_API_KEY=KEY)
    server(1, "front", GRAURI_API_KEY=KEY, GRAURI_CELLS=f"127.0.0.1:{PORT}")
    assert send(1, "PUT", "/collections/far", {"vectors": {"size": 2, "distance": "Dot"}, "shard_number": 2}).ok
    assert send(1, "PUT", "/collections/far/points?wait=true", {"points": [{"id": i, "vector": [i, 1]} for i in range(50)]}).ok
    assert send(0, "GET", "/collections").json()["result"]["collections"] == []
    while (r := send(0, "POST", "/backups")).status_code == 409:
        time.sleep(0.5)
    first = r.json()["result"]
    assert [n[:5] for n in first["collections"]] == ["part/"], first
    stop(0)
    old = [aged("cell", b, 9 - i) for i, b in enumerate(stored("cell"))]
    server(0, "cell", data, GRAURI_API_KEY=KEY)
    on_time("cell", old)
    stop(0), stop(1)
    print("cell: parts of collections of another cell count, so backups go on")


def halfway():
    """A restore brings back one collection after the other. Meanwhile no backup is made on time."""
    server(0, "halfway")
    create(0, "docs")
    put(0, "docs", [{"id": i, "vector": [i, 1], "payload": {"big": os.urandom(1 << 19).hex()}} for i in range(12)])
    backup(0)
    stop(0)
    old = [aged("halfway", b, 9 - i) for i, b in enumerate(stored("halfway"))]
    Between.slow = 3
    server(1, "halfway", between=True)
    create(1, "own")
    begin = time.time()
    call(1, "POST", "/backups/restore", {"backup": "latest"})
    took = time.time() - begin
    assert took > 25, f"the restore was over before a backup was due: {took:.1f} s"
    assert stored("halfway") == old, "a backup was made in the middle of a restore"
    Between.slow = 0
    assert set(index("halfway", on_time("halfway", old))["collections"]) == {"docs", "own"}
    # One that needs more room than there is, is refused before the download.
    large = index("halfway", stored("halfway")[-1])
    large["files"][0]["size"] = 1 << 50
    write("restore-test/halfway/backups/20200101T000000Z.json", json.dumps(large).encode())
    code, why = call(1, "POST", "/backups/restore", {"backup": "20200101T000000Z", "replace": True}, fine=False)
    assert code == 502 and "not enough free space for the restore" in why, why
    assert len(rows(1, "docs")) == 12
    stop(1)
    print(f"halfway: no backup on time during a restore of {took:.0f} s, and one after it")


def accounts():
    """Users and API keys come back when the main key asks for them, and only beside none."""
    MAIN, WORD = "the-main-api-key", "the long password of ana"

    def send(n, method, path, body=None, key=MAIN, cookie=None):
        head = {"x-grauri-page": "1", **({"api-key": key} if key else {}), **({"cookie": cookie} if cookie else {})}
        r = requests.request(method, f"http://127.0.0.1:{PORT + 2 * n}{path}", json=body, headers=head)
        try:
            out = r.json()
        except ValueError:
            out = {}
        return r.status_code, out["result"] if "result" in out else out.get("status"), r.headers.get("set-cookie", "").split(";")[0]

    def sign_in(n, password):
        return send(n, "POST", "/auth/login", {"username": "ana", "password": password}, key=None)

    def token(claims):
        b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
        signed = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode()) + "." + b64(json.dumps(claims).encode())
        return signed + "." + b64(hmac.new(MAIN.encode(), signed.encode(), hashlib.sha256).digest())

    server(0, "accounts", GRAURI_API_KEY=MAIN)
    assert send(0, "PUT", "/collections/docs", {"vectors": {"size": 2, "distance": "Dot"}})[0] == 200
    assert send(0, "PUT", "/collections/docs/points?wait=true", {"points": [{"id": 1, "vector": [1, 2]}]})[0] == 200
    first = send(0, "POST", "/users", {"action": "create", "username": "ana", "role": "admin"})[1]["password"]
    code, _, session = send(0, "POST", "/auth/password", {"password": first, "new": WORD}, key=None, cookie=sign_in(0, first)[2])
    assert code == 200 and send(0, "GET", "/users", key=None, cookie=session)[0] == 200
    key = send(0, "POST", "/keys", {"name": "app", "role": "reader"})[1]["key"]
    assert send(0, "GET", "/collections", key=key)[0] == 200
    time.sleep(1.1)
    while (r := send(0, "POST", "/backups"))[0] == 409:
        time.sleep(0.5)
    assert r[0] == 200, r
    stop(0)
    real = [aged("accounts", b, 9 - i) for i, b in enumerate(stored("accounts"))]

    # Without the option, the data comes back and nobody else gets in.
    server(1, "accounts", GRAURI_API_KEY=MAIN, GRAURI_READ_ONLY_API_KEY="read-only", GRAURI_TOKENS="true")
    code, r, _ = send(1, "POST", "/backups/restore", {"backup": "latest"})
    assert code == 200 and r["collections"] == ["docs"] and "accounts" not in r, r
    assert "users: 1, API keys: 1" in r["note"] and "no backup is made on time before" in r["note"], r
    assert send(1, "GET", "/collections", key=key)[0] == 401 and sign_in(1, WORD)[0] == 401
    assert send(1, "GET", "/users")[1] == {"users": []} and send(1, "GET", "/keys")[1] == {"keys": []}
    # A backup on time would have no accounts, and it would be the latest.
    time.sleep(35)
    assert stored("accounts") == real, "a backup without the accounts was made on time"
    # A token that may restore everything is still not the main key.
    all = {"backup": "latest", "replace": True, "accounts": True}
    manage = token({"access": "m"})
    assert send(1, "POST", "/backups/restore/preview", {"backup": "latest"}, key=manage)[0] == 200
    code, r, _ = send(1, "POST", "/backups/restore", all, key=manage)
    assert code == 403 and "main API key" in r["error"], r
    assert send(1, "POST", "/backups/restore", {**all, "collection": "docs"})[0] == 400
    assert send(1, "POST", "/backups/restore", {**all, "accounts": "yes"})[0] == 400
    assert send(1, "GET", "/users")[1] == {"users": []} and send(1, "GET", "/keys")[1] == {"keys": []}
    code, r, _ = send(1, "POST", "/backups/restore", all)
    assert code == 200 and r["accounts"] == {"users": 1, "keys": 1} and r["collections"] == ["docs"], r
    assert send(1, "GET", "/collections", key=key)[0] == 200, "the old key"
    code, _, cookie = sign_in(1, WORD)
    assert code == 200 and send(1, "GET", "/users", key=None, cookie=cookie)[0] == 200, "the old password"
    assert send(1, "GET", "/users", key=None, cookie=session)[0] == 401, "a session of the old installation"
    # An administrator may restore everything, but not accounts. Limited keys may restore nothing.
    code, r, _ = send(1, "POST", "/backups/restore", all, key=None, cookie=cookie)
    assert code == 403 and "main API key" in r["error"], r
    editor = send(1, "POST", "/keys", {"name": "writes", "role": "editor"})[1]["key"]
    assert [send(1, "POST", "/backups/restore", all, key=k)[0] for k in (key, editor, "read-only", "wrong", None)] == [403, 403, 403, 401, 401]
    # Beside users or keys of its own, nothing of it is restored.
    code, r, _ = send(1, "POST", "/backups/restore", all)
    assert code == 409 and "of its own" in r["error"], r
    stop(1)
    for n, path, body in ((2, "/users", {"action": "create", "username": "bob", "role": "reader"}), (3, "/keys", {"name": "own", "role": "reader"})):
        server(n, "accounts", GRAURI_API_KEY=MAIN)
        assert send(n, "POST", path, body)[0] == 200
        code, r, _ = send(n, "POST", "/backups/restore", {"backup": "latest", "accounts": True})
        assert code == 409 and "of its own" in r["error"], r
        assert send(n, "GET", "/collections")[1]["collections"] == [] and len(send(n, "GET", "/users")[1]["users"]) + len(send(n, "GET", "/keys")[1]["keys"]) == 1
        stop(n)
    # If a collection cannot be restored, the accounts are already there.
    server(4, "accounts", GRAURI_API_KEY=MAIN)
    assert send(4, "PUT", "/collections/own", {"vectors": {"size": 2, "distance": "Dot"}})[0] == 200
    assert send(4, "POST", "/collections/aliases", {"actions": [{"create_alias": {"alias_name": "docs", "collection_name": "own"}}]})[0] == 200
    code, r, _ = send(4, "POST", "/backups/restore", all)
    assert code == 409 and "Alias" in r["error"], r
    assert send(4, "GET", "/collections", key=key)[0] == 200 and sign_in(4, WORD)[0] == 200
    assert send(4, "POST", "/collections/aliases", {"actions": [{"delete_alias": {"alias_name": "docs"}}]})[0] == 200
    code, r, _ = send(4, "POST", "/backups/restore", {"backup": all["backup"], "replace": True})
    assert code == 200 and r["collections"] == ["docs"], r
    stop(4)
    print("accounts: users and keys come back for the main key, into an installation without any")


for k in folder(""):
    s3.delete_object(Bucket=bucket, Key=k)
parts = {f.__name__: f for f in (proof, versions, times, leaders, watch, fork, outage, disk, cleaning, busy, schedule, newcomer, early, piece, cell, halfway, accounts)}
only = os.environ.get("ONLY", ",".join(parts)).split(",")
assert set(only) <= parts.keys(), f"ONLY names parts that do not exist: {set(only) - parts.keys()}"
for name, part in parts.items():
    if name in only:
        part()
print("restore ok")
