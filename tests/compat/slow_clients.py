#!/usr/bin/env python3
"""Large answers over gRPC: errors stay readable, and clients that read nothing do not fill the memory. usage: slow_clients.py <binary>"""
import os, socket, struct, subprocess, sys, tempfile, time
from qdrant_client import QdrantClient, models as m
from ready import ready
port = 8394; b = sys.argv[1]
p = subprocess.Popen([b], env={**os.environ, "GRAURI_DATA": tempfile.mkdtemp(), "GRAURI_ADDRESS": f"127.0.0.1:{port}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{port+1}"}, stdout=subprocess.DEVNULL)
rss = lambda: int(open(f"/proc/{p.pid}/statm").read().split()[1]) * 4096 >> 20
fr = lambda t, f, s, d=b"": struct.pack(">I", len(d))[1:] + bytes([t, f]) + struct.pack(">I", s) + d
lit = lambda k, v: b"\0" + bytes([len(k)]) + k + bytes([len(v)]) + v
try:
    ready(port, p); c = QdrantClient(url=f"http://127.0.0.1:{port}", grpc_port=port + 1, prefer_grpc=True, timeout=60)
    c.create_collection("t", vectors_config=m.VectorParams(size=8, distance="Dot")); c.upsert("t", [m.PointStruct(id=0, vector=[1] * 8, payload={"t": "x" * 2000})], wait=True)
    from qdrant_client import grpc as g
    msg = g.GetPoints(collection_name="t", ids=[g.PointId(num=0)] * 40000, with_payload=g.WithPayloadSelector(enable=True)).SerializeToString(); msg = b"\0" + struct.pack(">I", len(msg)) + msg
    keep, line = [], [rss()]
    for i in range(12):
        s = socket.create_connection(("127.0.0.1", port + 1)); keep.append(s)
        s.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + fr(4, 0, 0, struct.pack(">HI", 4, 0)) + fr(1, 4, 1, b"\x83\x86" + lit(b":path", b"/qdrant.Points/Get") + lit(b":authority", b"x") + lit(b"content-type", b"application/grpc") + lit(b"te", b"trailers")))
        for k in range(0, len(msg), 16000): s.sendall(fr(0, 0, 1, msg[k:k + 16000])); time.sleep(0.01)
        s.sendall(fr(0, 1, 1)); time.sleep(1); line.append(rss())
    print("MB after each client:", line, flush=True)
    # Twelve answers of 80 MB. All that are kept at the same time may have 256 MB, and one of them more.
    assert max(line) < 700, "answers that nobody reads fill the memory"
    time.sleep(40)
    for n in (10, 1000, 40000):
        assert len(c.retrieve("t", [0] * n)) == n
    try:
        c.retrieve("t", [0] * 90000)
        sys.exit("too large, but answered")
    except Exception as e:
        assert "too large" in e.details(), e
    print("slow clients ok")
finally: p.kill()
