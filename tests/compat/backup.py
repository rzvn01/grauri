#!/usr/bin/env python3
"""Backups to an S3 server and restores from it.

usage: backup.py <grauri binary> <https://server/bucket> <access key> <secret key> <CA file>
The bucket must exist and be empty; it is used and changed."""
import atexit, json, os, random, subprocess, sys, tempfile, threading, time
from datetime import datetime, timezone
from urllib.parse import urlparse
import boto3, requests
from botocore.config import Config
from qdrant_client import QdrantClient, models as m

BIN, URL, ACCESS, SECRET, CA = sys.argv[1:6]
at = urlparse(URL)
bucket = at.path.strip("/")
s3 = boto3.client("s3", endpoint_url=f"{at.scheme}://{at.netloc}", aws_access_key_id=ACCESS, aws_secret_access_key=SECRET, region_name="us-east-1", verify=CA, config=Config(s3={"addressing_style": "path"}))
running = []
atexit.register(lambda: [p.kill() for p in running])


def server(port, **env):
    base = {"GRAURI_DATA": tempfile.mkdtemp(dir=os.environ.get("BACKUP_TEST_DIR")), "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}", "GRAURI_BACKUP_URL": URL + "/folder/grauri",
            "GRAURI_BACKUP_ACCESS_KEY": ACCESS, "GRAURI_BACKUP_SECRET_KEY": SECRET, "GRAURI_BACKUP_CA": CA}
    p = subprocess.Popen([BIN], env={k: v for k, v in {**base, **env}.items() if v}, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE if env.get("QUIET") else None)
    running.append(p)
    return p


def wait(port):
    for _ in range(200):
        try:
            if requests.get(f"http://127.0.0.1:{port}/readyz").ok:
                return QdrantClient(url=f"http://127.0.0.1:{port}", prefer_grpc=False, timeout=60, check_compatibility=False)
        except requests.ConnectionError:
            time.sleep(0.05)
    raise SystemExit("server is not ready")


def ask(port, path="", **body):
    r = requests.post(f"http://127.0.0.1:{port}/backups{path}", json=body)
    return r.status_code, r.json().get("result") or r.json()["status"]["error"]


def metric(port, name):
    text = requests.get(f"http://127.0.0.1:{port}/metrics").text
    return next((int(l.split()[1]) for l in text.splitlines() if l.startswith(f"grauri_backup_{name} ")), None)


def keys(prefix=""):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return {o["Key"]: o["Size"] for p in pages for o in p.get("Contents", [])}


def everything(c, name):
    rows, offset = [], None
    while True:
        page, offset = c.scroll(name, limit=5000, offset=offset, with_vectors=True)
        rows += page
        if offset is None:
            return {r.id: (r.payload, r.vector) for r in rows}


for wrong in ({"GRAURI_BACKUP_URL": URL}, {"GRAURI_BACKUP_SECRET_KEY": ""}, {"GRAURI_BACKUP_HOURS": "0"}, {"GRAURI_BACKUP_CA": "/none"}, {"GRAURI_BACKUP_URL": "ftp://x/y/z"}):
    assert server(7801, QUIET="1", **wrong).wait(10) == 2, wrong
foreign = {"postgres/base.tar": b"p" * 1000, "folder/other/files/x": b"o", "folder/grauri2/files/y": b"g", "top": b"t"}
for k, v in foreign.items():
    s3.put_object(Bucket=bucket, Key=k, Body=v)

server(7800)
c = wait(7800)
D = m.Distance.DOT
c.create_collection("many", vectors_config={"d": m.VectorParams(size=8, distance=D), "l": m.VectorParams(size=2, distance=D, multivector_config=m.MultiVectorConfig(comparator="max_sim"))},
                    sparse_vectors_config={"s": m.SparseVectorParams(modifier="idf")})
c.create_payload_index("many", "t", m.TextIndexParams(type="text", scoring=True))
R = random.Random(1)
c.upsert("many", [m.PointStruct(id=i, vector={"d": [R.random() for _ in range(8)], "l": [[i, 1], [2, i]], "s": m.SparseVector(indices=[i, 9000], values=[1, 2])}, payload={"t": f"word{i % 9}", "n": i}) for i in range(1500)], wait=True)
c.create_collection("empty", vectors_config=m.VectorParams(size=2, distance=D))
for n in "ab":
    c.create_collection(n, vectors_config=m.VectorParams(size=1, distance=D))
c.create_collection("big", vectors_config=m.VectorParams(size=768, distance=D))
for i in range(0, 14000, 1000):
    c.upsert("big", m.Batch(ids=list(range(i, i + 1000)), vectors=[[float(i + k)] + [0.5] * 767 for k in range(1000)]), wait=True)
c.update_collection_aliases([m.CreateAliasOperation(create_alias=m.CreateAlias(collection_name="many", alias_name="live"))])

# On a slow computer, the backup after the start may still be running.
while (r := ask(7800))[1] == "a backup is running":
    time.sleep(0.5)
code, first = r
assert code == 200 and first["uploaded"] == first["size"] > 40_000_000, first
assert first["collections"] == {"many": 1500, "empty": 0, "a": 0, "b": 0, "big": 14000}
assert time.time() - metric(7800, "last_success_timestamp_seconds") < 60 and metric(7800, "failures_total") == 0
assert max(keys("folder/grauri/files/").values()) > 16 << 20, "no upload in parts was tested"
time.sleep(1.1)
code, second = ask(7800)
assert code == 200 and second["uploaded"] == 0, second
c.set_payload("many", {"n": -1}, [3], wait=True)
time.sleep(1.1)
code, third = ask(7800)
assert 0 < third["uploaded"] < 20_000, third
print("backup: unchanged data is not uploaded again")

# b follows a, so every moment has b <= a <= b + 1.
stop = threading.Event()
count, broken = [0], []


def write():
    w = QdrantClient(url="http://127.0.0.1:7800", prefer_grpc=False, check_compatibility=False)
    try:
        while not stop.is_set():
            count[0] += 1
            for n in "ab":
                w.upsert(n, [m.PointStruct(id=1, vector=[1.0], payload={"n": count[0]})], wait=True)
    except Exception as e:
        broken.append(e)


t = threading.Thread(target=write)
t.start()
moments = []
for _ in range(6):
    time.sleep(1.1)
    low = count[0]
    code, b = ask(7800)
    assert code == 200, b
    moments.append((b["name"], low - 1, count[0]))
stop.set()
t.join()
assert not broken, f"a write failed during a backup: {broken}"
server(7810)
n = wait(7810)
for name, low, high in moments:
    for x in "ab":
        assert ask(7810, "/restore", backup=name, collection=x, replace=True)[0] == 200
    a, b = (n.retrieve(x, [1])[0].payload["n"] for x in "ab")
    assert b <= a <= b + 1 and low <= b and a <= high + 1, (a, b, low, high)
print("backup: each one shows a single moment, also while data changes")
# A new server does not name the time until it has asked the bucket for the last backup. That one is young enough, so it makes none of its own.
newest, end = datetime.strptime(moments[-1][0], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).timestamp(), time.time() + 60
while metric(7810, "last_success_timestamp_seconds") is None:
    assert time.time() < end, "a new server does not know the last backup"
    time.sleep(0.5)
# It would begin one of its own right after that, or in the next round of its schedule 20 s later.
time.sleep(25)
last, stored = metric(7810, "last_success_timestamp_seconds"), max(keys("folder/grauri/backups/"))
assert last == newest and stored.endswith(f"/{moments[-1][0]}.json"), f"a new server made a backup of its own: {last}, {stored}, the last one was {newest:.0f}, {moments[-1][0]}"
print("backup: a new server knows the last one and makes none of its own")

full = {x: everything(c, x) for x in ("many", "big", "empty", "a", "b")}
time.sleep(1.1)
assert ask(7800)[0] == 200
code, r = ask(7810, "/restore", backup="latest")
assert code == 409, "existing collections must not be replaced silently"
server(7820)
f = wait(7820)
code, r = ask(7820, "/restore", backup="latest")
assert code == 200 and sorted(r["collections"]) == sorted(full), r
for x, rows in full.items():
    assert everything(f, x) == rows, x
assert f.count("live").count == 1500 and f.get_collection("many").payload_schema["t"].params is not None
q = m.TextQuery(text="word3")
assert [p.id for p in f.query_points("many", query=q, using="t", limit=5).points] == [p.id for p in c.query_points("many", query=q, using="t", limit=5).points]
code, r = ask(7820, "/restore", backup="latest", collection="many", **{"as": "copy"})
assert code == 200 and everything(f, "copy") == full["many"] and f.count("live").count == 1500
f.delete("many", [1, 2, 3], wait=True)
assert ask(7820, "/restore", backup="latest", collection="many")[0] == 409
assert ask(7820, "/restore", backup="latest", collection="many", replace=True)[0] == 200 and everything(f, "many") == full["many"]
assert ask(7820, "/restore", backup="latest", collection="none")[0] == 404 and ask(7820, "/restore", backup="20200101T000000Z")[0] == 404
running[-1].kill()
print("backup: everything is back on an empty server")

# Damage every stored file: restores refuse them, and later backups repair them.
stored = keys("folder/grauri/files/")
latest = requests.get("http://127.0.0.1:7800/backups").json()["result"][-1]["name"]
used = {f["sha256"] for f in json.loads(s3.get_object(Bucket=bucket, Key=f"folder/grauri/backups/{latest}.json")["Body"].read())["files"]}
hurt = [k for k in stored if k.rsplit("/", 1)[1] in used]
for k in hurt:
    body = bytearray(s3.get_object(Bucket=bucket, Key=k)["Body"].read())
    body[len(body) // 2] ^= 1
    s3.put_object(Bucket=bucket, Key=k, Body=bytes(body))
code, r = ask(7810, "/restore", backup="latest", replace=True)
assert code == 502 and "damaged" in r, r
assert everything(n, "a") and len(n.get_collections().collections) == 2, "a failed restore changed data"
for _ in range(40):
    time.sleep(1.05)
    assert ask(7800)[0] == 200
    if ask(7810, "/restore", backup="latest", collection="big", **{"as": f"t{_}"})[0] == 200:
        break
else:
    raise SystemExit("damaged files were never repaired")
print("backup: damage is noticed and repaired")

# Old backups go, the newest three and everything of others stay.
index = s3.get_object(Bucket=bucket, Key=f"folder/grauri/backups/{latest}.json")["Body"].read()
for old in ("20240101T000000Z", "20250101T000000Z"):
    s3.put_object(Bucket=bucket, Key=f"folder/grauri/backups/{old}.json", Body=index)
s3.put_object(Bucket=bucket, Key="folder/grauri/files/unused", Body=b"fresh")
time.sleep(1.1)
assert ask(7800)[0] == 200
now = keys()
assert not any("2024" in k or "backups/20250101" in k for k in now), "old backups were kept"
assert "folder/grauri/files/unused" in now, "a file without an index may belong to a running backup"
assert all(now.get(k) == len(v) for k, v in foreign.items()), "files of others were touched"
print("backup: old ones are removed, files of others are not")

# Without the server: a clear error, and the database goes on.
server(7830, GRAURI_BACKUP_URL="https://127.0.0.1:1/bucket/grauri")
d = wait(7830)
code, r = ask(7830)
assert code == 502 and metric(7830, "failures_total") == 1, (code, r)
d.create_collection("x", vectors_config=m.VectorParams(size=1, distance=D))
server(7840, GRAURI_BACKUP_SECRET_KEY="wrong")
wait(7840)
code, r = ask(7840)
assert code == 502 and "SignatureDoesNotMatch" in r and "wrong" not in r.replace("wrong key", ""), r
server(7850, GRAURI_BACKUP_CA="")
wait(7850)
assert ask(7850)[0] == 502, "an unknown certificate must be refused"
server(7860, GRAURI_BACKUP_URL="")
wait(7860)
assert ask(7860)[0] == 400
print("backup ok")
