#!/usr/bin/env python3
"""Payloads in cache files (`on_disk_payload`): the same answers as from memory, also after
changes, restarts, snapshots and a change of the setting; room is given back; a broken or
full cache never gives a wrong answer. usage: payloads.py <grauri binary> [points]"""
import os, pathlib, random, shutil, signal, subprocess, sys, tempfile, threading, time, warnings
import requests
from qdrant_client import QdrantClient, models as m

warnings.filterwarnings("ignore")
binary, N = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 20000
data, R, URL = tempfile.mkdtemp(), random.Random(5), "http://127.0.0.1:8590"
F, C = m.Filter, m.FieldCondition
p = None


def start(cache=None):
    global p, c
    env = {"GRAURI_DATA": data, "GRAURI_ADDRESS": "127.0.0.1:8590", "GRAURI_GRPC_ADDRESS": "127.0.0.1:8591"}
    p = subprocess.Popen([binary], env=dict(env, **({"GRAURI_CACHE": cache} if cache else {})), stdout=open("/tmp/payloads.log", "w"), stderr=subprocess.STDOUT)
    c = QdrantClient(url=URL, grpc_port=8591, prefer_grpc=True, timeout=120, check_compatibility=False)
    for _ in range(600):
        try:
            return c.get_collections()
        except Exception:
            time.sleep(0.1)
    sys.exit("the server did not start")


def crash():
    p.send_signal(signal.SIGKILL)
    p.wait()


def cached(where=None):
    files = [f for f in pathlib.Path(where or data + "/cache").glob("*") if f.is_file()]
    return sum(f.stat().st_size for f in files)


def payload(i):
    return {"n": i, "tag": R.choice(["a", "b", "c", "ä"]), "x": R.random() * 100, "list": [R.randrange(9) for _ in range(R.randrange(4))],
            "o": {"k": i % 17, "none": None}, "text": "some words " * R.randrange(40)}


def both(f):
    for name in ("disk", "memory"):
        f(name)


def answers(name):
    """Everything that reads payloads, with and without an index."""
    tests = [F(must=[C(key="tag", match=m.MatchValue(value="ä"))]), F(must=[C(key="x", range=m.Range(lt=30))]), F(must=[C(key="n", range=m.Range(gte=100, lt=900))]),
             F(must=[C(key="n", range=m.Range(gte=100)), C(key="o.k", match=m.MatchAny(any=[3, 5]))]), F(must_not=[m.IsEmptyCondition(is_empty=m.PayloadField(key="list"))]),
             F(must=[m.HasIdCondition(has_id=[1, 5, 77, 78, 79]), C(key="x", range=m.Range(gt=1))]), F(should=[C(key="list", values_count=m.ValuesCount(gte=3)), m.IsNullCondition(is_null=m.PayloadField(key="o.none"))])]
    out = [c.scroll(name, limit=2 * N, with_vectors=False)]
    for f in tests:
        out.append(c.count(name, count_filter=f))
        out.append(c.scroll(name, scroll_filter=f, limit=50, with_payload=["n", "o.k"]))
        out.append([x.id for x in c.query_points(name, query=[0.5, -1.0], query_filter=f, limit=10, search_params=m.SearchParams(exact=True)).points])
        out.append(c.query_points_groups(name, query=[0.5, -1.0], group_by="tag", query_filter=f, limit=3, group_size=2, search_params=m.SearchParams(exact=True)))
        out.append(c.scroll(name, scroll_filter=f, order_by="x", limit=20))
        out.append(sorted((h.value, h.count) for h in c.facet(name, key="tag", facet_filter=f, limit=10).hits))
    return out


def same(what):
    a, b = answers("disk"), answers("memory")
    for i, (x, y) in enumerate(zip(a, b)):
        assert x == y, f"{what}: answer {i} differs: {str(x)[:300]} {str(y)[:300]}"
    print(f"payloads: {what}: {len(a)} answers are the same", flush=True)
    return a


def settle(good, what):
    for _ in range(300):
        if good():
            return
        time.sleep(0.1)
    sys.exit(f"never happened: {what}, cache {cached()}")


def setting(name):
    r = requests.get(f"{URL}/collections/{name}").json()["result"]
    assert c.get_collection(name).config.params.on_disk_payload == r["config"]["params"]["on_disk_payload"]
    return r["config"]["params"]["on_disk_payload"], [w["message"] for w in r["warnings"] if "on_disk_payload" in w["message"]]


def change(name, **params):
    assert requests.patch(f"{URL}/collections/{name}", json={"params": params}).status_code == 200


try:
    start()
    for name in ("disk", "memory"):
        c.create_collection(name, vectors_config=m.VectorParams(size=2, distance="Dot"), on_disk_payload=name == "disk")
        c.create_payload_index(name, "n", "integer")
    c.create_collection("usual", vectors_config={})
    assert (setting("disk"), setting("memory"), setting("usual")) == ((True, []), (False, []), (False, []))
    assert requests.put(f"{URL}/collections/odd", json={"on_disk_payload": "yes"}).status_code == 400
    rows = [m.PointStruct(id=i, vector=[R.gauss(0, 1), R.gauss(0, 1)], payload=payload(i)) for i in range(N)]
    both(lambda name: [c.upsert(name, rows[i:i + 500]) for i in range(0, N, 500)])
    same("after loading")
    full = cached()
    assert full > N * 100, f"the cache has only {full} bytes"

    for turn in range(12):
        ids = R.sample(range(N), N // 3)
        kind = turn % 4
        new = [m.PointStruct(id=i, vector=[R.gauss(0, 1), R.gauss(0, 1)], payload=payload(i)) for i in ids]
        for name in ("disk", "memory"):
            for i in range(0, len(ids), 500):
                part = ids[i:i + 500]
                if kind == 0:
                    c.upsert(name, new[i:i + 500])
                elif kind == 1:
                    c.set_payload(name, {"tag": "new", "x": turn}, points=part)
                elif kind == 2:
                    c.delete_payload(name, ["text", "o.none"], points=part)
                else:
                    c.overwrite_payload(name, new[i].payload, points=part)
    same("after changes")
    settle(lambda: cached() < 2.5 * full + (1 << 20), "the room of replaced payloads is used again")
    crash()
    start()
    kept = same("after a crash")
    assert 0 < cached() < 1.5 * full

    # The setting changes while others read and write.
    stop, wrong = threading.Event(), []

    def reader():
        own = QdrantClient(url=URL, grpc_port=8591, prefer_grpc=True, timeout=120, check_compatibility=False)
        while not stop.is_set():
            try:
                i = R.randrange(N)
                x = own.retrieve("disk", [i])[0]
                assert x.id == i and x.payload
                assert own.count("disk", count_filter=F(must=[C(key="missing", match=m.MatchValue(value=1))])).count == 0
                own.set_payload("extra", {"i": i}, points=[i % 100])
            except Exception as e:
                wrong.append(repr(e))

    c.create_collection("extra", vectors_config={}, on_disk_payload=True)
    c.upsert("extra", [m.PointStruct(id=i, vector={}, payload={}) for i in range(100)])
    ts = [threading.Thread(target=reader) for _ in range(3)]
    [t.start() for t in ts]
    change("disk", on_disk_payload=False)
    settle(lambda: cached() == 0, "all payloads are in memory")
    assert setting("disk") == (False, [])
    change("disk", payload={"memory": "cold"})
    settle(lambda: cached() > full / 3, "payloads are in files")
    assert setting("disk") == (True, [])
    change("memory", on_disk_payload=True)
    settle(lambda: cached() > full / 2, "both are in files")
    change("memory", on_disk_payload=False)
    stop.set()
    [t.join() for t in ts]
    assert not wrong, wrong[:3]
    assert same("after changes of the setting") == kept
    crash()
    start()
    assert setting("disk") == (True, []) and setting("memory") == (False, [])
    assert same("after another crash") == kept

    # Snapshots, other names, deleted collections.
    snap = c.create_snapshot("disk")
    content = requests.get(f"{URL}/collections/disk/snapshots/{snap.name}").content
    before = cached()
    assert requests.post(f"{URL}/collections/copy/snapshots/upload", files={"snapshot": ("x", content)}).status_code == 200
    assert answers("copy") == kept and setting("copy") == (True, []) and cached() > 1.5 * before
    c.update_collection_aliases([m.CreateAliasOperation(create_alias=m.CreateAlias(collection_name="copy", alias_name="nick"))])
    c.set_payload("nick", {"tag": "nick"}, points=[1])
    assert c.retrieve("copy", [1])[0].payload["tag"] == "nick" != c.retrieve("disk", [1])[0].payload.get("tag")
    c.delete_collection("copy")
    settle(lambda: cached() < 1.2 * before, "a deleted collection has no files")
    both(lambda name: c.delete(name, F(must=[C(key="n", range=m.Range(gte=N // 4))])))
    kept = same("after deleting most points")
    settle(lambda: cached() < before, "deleted payloads leave the files")

    # A damaged file: an error or the right answer, and nothing wrong is stored.
    for f in pathlib.Path(data + "/cache").glob("*"):
        raw = bytearray(f.read_bytes())
        for i in range(0, len(raw), 3000):
            raw[i] ^= 4
        f.write_bytes(raw)
    right, errors = {x.id: x.payload for x in kept[0][0]}, 0
    for i in list(right)[:3000]:
        try:
            assert c.retrieve("disk", [i])[0].payload == right[i], "a wrong payload"
            c.set_payload("disk", {"more": 1}, points=[i])
            right[i] = dict(right[i], more=1)
        except AssertionError:
            raise
        except Exception:
            errors += 1
    assert errors > 10, "the damage was not noticed"
    crash()
    start()
    assert {x.id: x.payload for x in c.scroll("disk", limit=N)[0]} == right
    print(f"payloads: {errors} requests failed on a damaged cache, all is right after a restart", flush=True)
    crash()

    # No cache at all, and one that is full.
    blocked = data + "/file"
    open(blocked, "w").close()
    start(blocked)
    assert {x.id: x.payload for x in c.scroll("disk", limit=N)[0]} == right
    assert setting("disk")[0] and len(setting("disk")[1]) == 1, setting("disk")
    print("payloads: without a cache directory they stay in memory", flush=True)
    crash()
    if os.geteuid():
        print("payloads: a full cache is not tested, that needs root", flush=True)
    else:
        small = tempfile.mkdtemp()
        subprocess.run(["mount", "-t", "tmpfs", "-o", "size=2m", "tmpfs", small], check=True)
        try:
            start(small)
            more = [m.PointStruct(id=i, vector=[0, 1], payload=payload(i)) for i in range(N, 2 * N)]
            [c.upsert("disk", more[i:i + 500]) for i in range(0, N, 500)]
            right.update((x.id, x.payload) for x in more)
            assert {x.id: x.payload for x in c.scroll("disk", limit=3 * N)[0]} == right
            assert len(setting("disk")[1]) == 1 and 0 < cached(small) < 2 << 20
            print("payloads: what does not fit in a full cache stays in memory", flush=True)
            crash()
        finally:
            p.poll() is None and crash()
            subprocess.run(["umount", small])
    else:
        print("SKIPPED payloads: a full cache was not tested, because no small file system could be mounted (needs root)", flush=True)
finally:
    p.poll() is None and crash()
    shutil.rmtree(data, ignore_errors=True)
print("payloads ok")
