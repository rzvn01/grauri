#!/usr/bin/env python3
"""Vector names that are added, removed and added again: after a crash, on a
standby, in snapshots. Also reads that ask for the newest state over gRPC.
usage: names.py <grauri binary> <empty directory>"""
import os, signal, subprocess, sys, time, warnings
from qdrant_client import QdrantClient, grpc as g, models as m

warnings.filterwarnings("ignore")
binary, data = sys.argv[1:3]
PORTS = (7710, 7720)


def start(port, shared=True):
    env = {**os.environ, "GRAURI_DATA": data, "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port + 1}",
           "GRAURI_CACHE": f"/tmp/names-cache-{port}", "GRAURI_TAKEOVER_SECONDS": "2"}
    if shared:
        env["GRAURI_ADVERTISE"] = "127.0.0.1"
    p = subprocess.Popen([binary], env=env, stdout=subprocess.DEVNULL, stderr=open(f"/tmp/names-{port}.log", "w"))
    c = QdrantClient(url=f"http://127.0.0.1:{port}", grpc_port=port + 1, timeout=20)
    for _ in range(300):
        try:
            c.get_collections()
            return p, c
        except Exception:
            time.sleep(0.1)
    sys.exit(f"no answer on port {port}: " + open(f"/tmp/names-{port}.log").read()[-500:])


def state(c, strict=False):
    rows = c.scroll("n", limit=5000, with_vectors=True, consistency="all" if strict else None)[0]
    p = c.get_collection("n").config.params
    named = lambda v: v if isinstance(v, dict) else {"": v}
    return sorted(p.vectors), sorted(p.sparse_vectors or {}), {r.id: (r.payload, {k: v if isinstance(v, list) else v.model_dump() for k, v in named(r.vector).items()}) for r in rows}


dense = lambda size=4, **k: m.DenseVectorNameConfig(dense=m.DenseVectorConfig(size=size, distance=m.Distance.DOT, **k))
fill = lambda c, name, ids, size=4: c.update_vectors("n", [m.PointVectors(id=i, vector={name: [float(i + k) for k in range(size)]}) for i in ids], wait=True)
one, c = start(PORTS[0], shared=False)
c.create_collection("n", vectors_config=m.VectorParams(size=4, distance=m.Distance.DOT), sparse_vectors_config={"s": m.SparseVectorParams()},
                    quantization_config=m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8")))
c.upsert("n", [m.PointStruct(id=i, vector={"": [1.0, i, 0, 0], "s": m.SparseVector(indices=[i % 9], values=[1.0])}, payload={"i": i}) for i in range(2500)], wait=True)
c.create_vector_name("n", "x", dense())
fill(c, "x", range(100))
c.delete_vector_name("n", "x")
c.delete_vector_name("n", "s")
c.create_vector_name("n", "x", dense())
fill(c, "x", range(90, 95))
want = state(c)
assert want[0] == ["", "x"] and want[1] == [] and [i for i, r in want[2].items() if "x" in r[1]] == list(range(90, 95)), "before the crash"
one.send_signal(signal.SIGKILL)
one.wait()
one, c = start(PORTS[0], shared=False)
assert state(c) == want, "after a crash"
hits = c.query_points("n", query=[1.0, 1, 1, 1], using="x", limit=9).points
assert [h.id for h in hits] == [94, 93, 92, 91, 90], "search in the new vectors"
print("names: removed vectors stay away after a crash", flush=True)

snapshot = c.create_snapshot("n").name
c.recover_snapshot("copy", location=f"file://{data}/snapshots/n/{snapshot}")
c.delete_vector_name("copy", "x")
c.create_vector_name("copy", "x", dense(2))
rows = c.scroll("copy", limit=5000, with_vectors=True)[0]
assert len(rows) == 2500 and not any("x" in r.vector for r in rows if isinstance(r.vector, dict)), "names in a restored collection"
c.delete_collection("copy")
print("names: snapshots keep them", flush=True)
one.terminate()
one.wait()

pair = [start(p) for p in PORTS]
lead, follow = pair[0][1], pair[1][1]
for step in range(12):
    size = 2 + step % 3
    lead.delete_vector_name("n", "x")
    lead.create_vector_name("n", "x", dense(size))
    fill(lead, "x", range(step * 10, step * 10 + 5), size)
    if step % 3 == 0:
        lead.create_vector_name("n", f"extra{step}", m.SparseVectorNameConfig(sparse=m.SparseVectorConfig()))
    assert state(follow, strict=True) == state(lead), f"standby after step {step}"
time.sleep(1)
assert state(follow) == state(lead), "standby by itself"
# Names that look like the paths of health checks.
for name in ("quiz", "healthz", "metrics"):
    follow.create_collection(name, vectors_config=m.VectorParams(size=2, distance=m.Distance.DOT))
    assert lead.collection_exists(name), name
    follow.delete_collection(name)
print("names: a standby follows every change", flush=True)

# The field `read_consistency` of gRPC sends a read to the leader.
points = follow.grpc_points
everywhere = g.ReadConsistency(type=g.ReadConsistencyType.All)
late = 0
for i in range(300):
    lead.set_payload("n", {"round": i}, points=[1], wait=True)
    r = points.Get(g.GetPoints(collection_name="n", ids=[g.PointId(num=1)], with_payload=g.WithPayloadSelector(enable=True), read_consistency=everywhere))
    late += r.result[0].payload["round"].integer_value != i
assert late == 0, f"{late} of 300 reads were not the newest"
print("names: reads with `read_consistency` see the newest state", flush=True)

want = state(lead)
pair[0][0].send_signal(signal.SIGKILL)
for _ in range(200):
    try:
        fill(follow, "x", [2000], size)
        break
    except Exception:
        time.sleep(0.1)
got = state(follow)
got[2][2000][1].pop("x")
assert got == want, "after a takeover"
print("names ok", flush=True)
for p, _ in pair:
    p.kill()
