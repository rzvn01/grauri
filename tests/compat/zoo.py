#!/usr/bin/env python3
"""Vectors of all kinds of models, computed in the server and by the official libraries.
usage: zoo.py <grauri binary> <directory of models> <reference.json ...>
The references come from zoo-reference.py."""
import json, os, subprocess, sys, tempfile, time, warnings
import numpy as np
from qdrant_client import QdrantClient, models as m
from ready import ready

warnings.filterwarnings("ignore")
binary, directory, files = sys.argv[1], sys.argv[2], sys.argv[3:]
assert files, "no reference files were given"
PORT = int(os.environ.get("PORT", 7830))
log = open(f"/tmp/zoo-{PORT}.log", "w")
p = subprocess.Popen([binary], env={**os.environ, "GRAURI_DATA": tempfile.mkdtemp(), "GRAURI_MODELS": directory, "GRAURI_ADDRESS": f"127.0.0.1:{PORT}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{PORT + 1}"}, stdout=log, stderr=log)
far = lambda a, b: float(np.linalg.norm(np.array(a) - np.array(b)) / np.linalg.norm(b))


def refused(f):
    try:
        f()
    except Exception as e:
        return str(getattr(e, "content", b"") or e.details())
    raise AssertionError("allowed")


try:
    ready(PORT, p)
    for file in files:
        r = json.load(open(file))
        name, size = r["model"], len(r["documents"][0])
        doc, pic = lambda t: m.Document(text=t, model=name), lambda b: m.Image(image=b, model=name)
        for grpc in (False, True):
            c = QdrantClient(url=f"http://127.0.0.1:{PORT}", grpc_port=PORT + 1, prefer_grpc=grpc, timeout=300, check_compatibility=False, cloud_inference=True)
            if not grpc:
                known = {x["name"]: x for x in c.http.client.request(method="GET", url="/info", type_=dict)["result"]["models"]} if hasattr(c.http, "client") else {}
            c.delete_collection("t")
            c.create_collection("t", vectors_config=m.VectorParams(size=size, distance=m.Distance.DOT))
            t = time.time()
            # All at once, so that short and long texts are computed together.
            c.upsert("t", [m.PointStruct(id=i, vector=doc(x)) for i, x in enumerate(r["texts"])], wait=True)
            took = time.time() - t
            got = [x.vector for x in c.retrieve("t", list(range(len(r["texts"]))), with_vectors=True)]
            worst = [far(a, b) for a, b in zip(got, r["documents"])]
            assert max(worst) < 2e-3, (name, worst)
            for q, v in zip(r["asked"], r["queries"]):
                for hit in c.query_points("t", query=doc(q), limit=20).points:
                    want = float(np.dot(v, r["documents"][hit.id]))
                    assert abs(hit.score - want) < 3e-3 * np.linalg.norm(v) * np.linalg.norm(r["documents"][hit.id]), (name, q, hit.score, want)
            line = f"{name} {'gRPC' if grpc else 'REST'}: {size} numbers, largest difference {max(worst):.1e}, {took:.1f} s"
            if "seen" in r:
                n = len(r["seen"])
                c.upsert("t", [m.PointStruct(id=100 + i, vector=pic(b)) for i, (_, b) in enumerate(r["pictures"])], wait=True)
                got = [x.vector for x in c.retrieve("t", list(range(100, 100 + n)), with_vectors=True)]
                seen = [far(a, b) for a, b in zip(got, r["seen"])]
                # Readers of JPEG files round in different ways.
                assert all(d < (0.05 if kind == "JPEG" else 2e-3) for d, (kind, _) in zip(seen, r["pictures"])), (name, seen)
                assert c.query_points("t", query=pic(r["pictures"][2][1]), limit=1).points[0].id is not None
                line += f", pictures {max(d for d, (k, _) in zip(seen, r['pictures']) if k != 'JPEG'):.1e}, JPEG {max(d for d, (k, _) in zip(seen, r['pictures']) if k == 'JPEG'):.1e}"
                assert "does not fetch" in refused(lambda: c.query_points("t", query=pic("http://127.0.0.1/a.png")))
                assert "cannot be read" in refused(lambda: c.query_points("t", query=pic("AAAA")))
            else:
                assert "does not know pictures" in refused(lambda: c.query_points("t", query=pic("AAAA")))
            print(line, flush=True)
    rss = int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 / 1e6
    assert p.poll() is None
    print(f"zoo ok, memory with all of them {rss:.0f} MB")
finally:
    p.kill()
