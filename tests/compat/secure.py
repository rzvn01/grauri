#!/usr/bin/env python3
"""TLS, API keys and certificate renewal. usage: secure.py <binary>   (needs openssl)"""
import os, resource, socket, ssl, subprocess, sys, tempfile, time
from qdrant_client import QdrantClient, models as m

d = tempfile.mkdtemp()
cert, key = f"{d}/tls.crt", f"{d}/tls.key"


def make(name):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "2", "-subj", f"/CN={name}",
                    "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", key + ".new", "-out", cert + ".new"], check=True, capture_output=True)
    os.replace(key + ".new", key)
    os.replace(cert + ".new", cert)


def run(**env):
    base = {"GRAURI_DATA": d + "/data", "GRAURI_ADDRESS": "127.0.0.1:7601", "GRAURI_GRPC_ADDRESS": "127.0.0.1:7602", "GRAURI_API_KEY": "full", "GRAURI_READ_ONLY_API_KEY": "read"}
    return subprocess.Popen([sys.argv[1]], env={k: v for k, v in {**base, **env}.items() if v}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def refused(f):
    try:
        f()
    except Exception as e:
        return getattr(e, "status_code", None) or e.code().name
    return "allowed"


for wrong in ({"GRAURI_API_KEY": ""}, {"GRAURI_READ_ONLY_API_KEY": "full"}, {"GRAURI_TLS_CERT": "/none"}, {"GRAURI_TLS_CERT": "/none", "GRAURI_TLS_KEY": "/none"}, {"GRAURI_MAX_BODY_MB": "x"}, {"GRAURI_TOKENS": "yes"}, {"GRAURI_TOKENS": "true", "GRAURI_API_KEY": "", "GRAURI_READ_ONLY_API_KEY": ""}):
    p = run(**wrong)
    assert p.wait(10) == 2, wrong
make("first")
p = run(GRAURI_TLS_CERT=cert, GRAURI_TLS_KEY=key)
time.sleep(1)
os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = cert
common = dict(url="https://127.0.0.1:7601", grpc_port=7602, verify=cert, check_compatibility=False)
for grpc in (False, True):
    full, read, none = (QdrantClient(**common, prefer_grpc=grpc, api_key=k) for k in ("full", "read", "wrong"))
    full.delete_collection("a")
    full.create_collection("a", vectors_config=m.VectorParams(size=2, distance=m.Distance.DOT))
    point = [m.PointStruct(id=1, vector=[1, 2], payload={"x": 1})]
    full.upsert("a", point, wait=True)
    assert read.query_points("a", query=[1.0, 1.0]).points[0].score == 3 and read.count("a").count == 1
    assert len(read.scroll("a")[0]) == len(read.retrieve("a", [1])) == 1 and read.collection_exists("a")
    no = {403, "PERMISSION_DENIED"}
    for f in (lambda: read.upsert("a", point), lambda: read.delete("a", [1]), lambda: read.delete_collection("a"), lambda: read.set_payload("a", {}, [1]),
              lambda: read.create_payload_index("a", "x", "integer"), lambda: read.create_snapshot("a"), lambda: read.clear_payload("a", [1]),
              lambda: read.create_collection("b", vectors_config={}), lambda: read.batch_update_points("a", [m.DeleteOperation(delete=m.PointIdsList(points=[1]))])):
        assert refused(f) in no, (grpc, refused(f))
    assert refused(lambda: none.count("a")) in {401, "UNAUTHENTICATED"}
    assert full.count("a").count == 1


def served():
    c = ssl.create_default_context(cafile=None)
    c.check_hostname, c.verify_mode = False, ssl.CERT_NONE
    with socket.create_connection(("127.0.0.1", 7602)) as s, c.wrap_socket(s) as t:
        return t.getpeercert(True)


# A silent client must not block others, and neither do many from another address, on either port.
most = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
resource.setrlimit(resource.RLIMIT_NOFILE, (4096 if most < 0 else min(4096, most), most))
idle = [socket.create_connection(("127.0.0.1", 7601)) for _ in range(100)]
idle += [socket.create_connection(("127.0.0.1", port), source_address=("127.0.0.2", 0)) for port in (7601, 7602) for _ in range(400)]
t = time.time()
first = served()
QdrantClient(**common, api_key="full").get_collections()
assert time.time() - t < 2, f"a new client waited {time.time() - t:.1f} s behind silent connections"
open(cert, "w").write("broken")
time.sleep(62)
# The silent ones were disconnected meanwhile.
closed = 0
for s in idle:
    s.settimeout(0.05)
    try:
        closed += s.recv(1) == b""
    except (TimeoutError, OSError) as e:
        closed += isinstance(e, ConnectionResetError)
    s.close()
assert closed == len(idle), f"only {closed} of {len(idle)} silent connections were closed"
assert served() == first, "a broken file must not replace the certificate"
make("second")
time.sleep(62)
assert served() != first, "the new certificate is not used"
p.terminate()
assert p.wait(15) == 0
print("security ok")
