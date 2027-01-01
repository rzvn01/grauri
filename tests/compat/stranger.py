#!/usr/bin/env python3
"""No key reaches a stranger that has the address of a leader that failed, pods without a certificate talk
encrypted, and a request for an earlier leader is not carried out. usage: stranger.py <binary> [<binary of the first leader>]   (the leader has to be 0.16 or later)"""
import atexit, http.client, json, os, socket, subprocess, sys, tempfile, threading, time
from qdrant_client import QdrantClient, grpc as q, models as m

BINS = [sys.argv[-1], sys.argv[1]]
KEY = "key-of-the-client-8361"
PORTS = {0: 7611, 1: 7613}
d = tempfile.mkdtemp()


def run(n):
    env = {"GRAURI_DATA": d + "/data", "GRAURI_CACHE": f"{d}/cache-{n}", "GRAURI_ADVERTISE": "127.0.0.1", "GRAURI_TAKEOVER_SECONDS": "4", "GRAURI_API_KEY": KEY,
           "GRAURI_ADDRESS": f"127.0.0.1:{PORTS[n]}", "GRAURI_GRPC_ADDRESS": f"127.0.0.1:{PORTS[n] + 1}"}
    p = subprocess.Popen([BINS[n]], env=env, stdout=open(f"{d}/{n}.log", "ab"), stderr=subprocess.STDOUT)
    atexit.register(p.kill)
    return p


def call(n, method, path, body=None, **head):
    c = http.client.HTTPConnection("127.0.0.1", PORTS[n], timeout=30)
    try:
        c.request(method, path, json.dumps(body) if body is not None else None, {"api-key": KEY, "content-type": "application/json", **head})
        r = c.getresponse()
        return r.status, json.loads(r.read() or b"{}")
    finally:
        c.close()


def wait(what, seconds=20):
    end = time.time() + seconds
    while time.time() < end:
        try:
            if what():
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError(open(f"{d}/0.log").read()[-900:] + open(f"{d}/1.log").read()[-900:])


class Between(threading.Thread):
    """Has an address, writes down what arrives there, and passes it on if there is somebody."""

    def __init__(self, port):
        super().__init__(daemon=True)
        self.first, self.guests = set(), 0
        self.s = socket.socket()
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(("127.0.0.1", port))
        self.s.listen(64)
        self.start()

    def run(self):
        while True:
            c, _ = self.s.accept()
            self.guests += 1
            threading.Thread(target=self.read, args=(c,), daemon=True).start()

    def read(self, c):
        c.settimeout(3)
        try:
            self.first.add(c.recv(16, socket.MSG_PEEK))
            while part := c.recv(65536):
                if b"\r\n\r\n" in part:
                    c.sendall(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}")
        except OSError:
            pass
        c.close()


first = run(0)
wait(lambda: call(0, "GET", "/collections")[0] == 200)
second = run(1)
wait(lambda: call(1, "GET", "/collections")[0] == 200)
made = call(1, "PUT", "/collections/a", {"vectors": {"size": 2, "distance": "Dot"}})
assert made[0] == 200, made
for i in range(50):
    code, answer = call(1, "PUT", "/collections/a/points?wait=true", {"points": [{"id": i, "vector": [i, 1]}]})
    assert code == 200, answer
assert call(0, "POST", "/collections/a/points/count", {"exact": True})[1]["result"]["count"] == 50
grpc = QdrantClient(url=f"http://127.0.0.1:{PORTS[1]}", grpc_port=PORTS[1] + 1, prefer_grpc=True, api_key=KEY, check_compatibility=False, timeout=30)
grpc.upsert("a", [m.PointStruct(id=50, vector=[1, 2])], wait=True)
assert grpc.count("a").count == 51
print("the standby passes changes on")

first.kill()
first.wait()
stranger, second_port = Between(PORTS[0]), Between(PORTS[0] + 1)
answers = []


def write(i):
    answers.append(call(1, "PUT", "/collections/a/points?wait=true", {"points": [{"id": 100 + i, "vector": [i, 1]}]})[0])


def write_grpc(i):
    done = grpc.upsert("a", [m.PointStruct(id=200 + i, vector=[i, 1])], wait=True)
    answers.append(200 if done.status == m.UpdateStatus.COMPLETED else done)


writers = [threading.Thread(target=w, args=(i,)) for i in range(20) for w in (write, write_grpc)]
[w.start() for w in writers], [w.join() for w in writers]
assert stranger.guests and second_port.guests, "the standby asked nobody, so this shows nothing"
# Nothing but the beginning of TLS, which ends when the stranger cannot prove who it is.
plain = [b for b in stranger.first | second_port.first if b and b[:1] != b"\x16"]
assert not plain, f"the stranger got requests in plain text: {plain}"
assert answers == [200] * 40, answers
wait(lambda: call(1, "POST", "/collections/a/points/count", {"exact": True})[1]["result"]["count"] == 91)
print(f"a stranger was asked {stranger.guests + second_port.guests} times and learned nothing, and all changes were made")

# A copy of a request can wait in the network until long after another leader has carried it out.
if BINS[0] == BINS[1]:
    term = json.load(open(d + "/data/LEADER"))["epoch"]
    for i, (meant, code) in enumerate(((term, 200), (term - 1, 503), (term + 1, 503))):
        head = {"x-grauri-forwarded": "1", "x-grauri-term": str(meant)}
        assert call(1, "PUT", "/collections/a/points?wait=true", {"points": [{"id": 300 + i, "vector": [1, 1]}]}, **head)[0] == code, (term, meant)
        point = q.PointStruct(id=q.PointId(num=310 + i), vectors=q.Vectors(vector=q.Vector(data=[1, 1])))
        try:
            # The client sends headers of its own only with REST.
            grpc.grpc_points.Upsert(q.UpsertPoints(collection_name="a", wait=True, points=[point]), metadata=tuple(head.items()), timeout=30)
            said = None
        except Exception as e:
            said = str(e)
        assert said is None if code == 200 else "does not lead" in str(said), (term, meant, said)
    assert sorted(p.id for p in grpc.retrieve("a", [300, 301, 302, 310, 311, 312])) == [300, 310]
    print("requests for another time of leading are refused")
second.terminate()
assert second.wait(20) == 0
print("stranger ok")
