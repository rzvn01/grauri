"""Asks a reference server and grauri the same and compares the answers."""
import grpc, os, random, sys, uuid, warnings
from qdrant_client import QdrantClient, models as m
from qdrant_client.http.exceptions import UnexpectedResponse

warnings.filterwarnings("ignore")
# With GRPC=1 both are asked over gRPC, on the port after the REST port.
G = bool(os.environ.get("GRPC"))
A, B = (QdrantClient(url=u, prefer_grpc=G, grpc_port=int(u.rsplit(":", 1)[1]) + 1, timeout=60, api_key=k)
        for u, k in ((sys.argv[1], None), (sys.argv[2], os.environ.get("GRAURI_API_KEY"))))
CODES = {"NOT_FOUND": 404, "INVALID_ARGUMENT": 400, "ALREADY_EXISTS": 409}
if os.environ.get("QUANTIZED"):
    # Only the second server saves memory; the answers must not change.
    create = B.create_collection
    B.create_collection = lambda *a, **k: create(*a, **k, quantization_config=m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8")))
if os.environ.get("ON_DISK"):
    # The same for payloads in cache files.
    make = B.create_collection
    B.create_collection = lambda *a, **k: make(*a, **{"on_disk_payload": True, **k})
R = random.Random(7)
DIM = 24
passed, failed, refused, empty = 0, [], [], []


def vec(n=DIM):
    return [R.gauss(0, 1) for _ in range(n)]


def sparse():
    idx = R.sample(range(60), 8)
    return m.SparseVector(indices=idx, values=[round(R.uniform(0.1, 2), 3) for _ in idx])


def plain(x):
    if hasattr(x, "model_dump"):
        x = x.model_dump()
    if isinstance(x, dict):
        return {k: plain(v) for k, v in x.items() if k not in ("version", "operation_id", "shard_key")}
    if isinstance(x, (list, tuple)):
        return [plain(v) for v in x]
    return x


def equal(a, b):
    if isinstance(a, float) or isinstance(b, float):
        return isinstance(a, (int, float)) and isinstance(b, (int, float)) and abs(a - b) <= 2e-4 * max(1, abs(a))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    return a == b


def ties(rows):
    """Points with equal scores may come in any order."""
    if isinstance(rows, dict) and "points" in rows:
        return dict(rows, points=ties(rows["points"]))
    if isinstance(rows, list) and rows and isinstance(rows[0], dict) and {"id", "score"} <= rows[0].keys():
        return sorted(rows, key=lambda r: (-round(r["score"], 3), str(r["id"])))
    return rows


class Refusal(Exception):
    """A server refused a request that was sent without the client."""
    def __init__(self, status_code, text):
        super().__init__(text)
        self.status_code = status_code


def run(c, f):
    try:
        return ties(plain(f(c)))
    except (UnexpectedResponse, grpc.RpcError, Refusal) as e:  # Any other error is one of the test, and no answer of a server.
        code = e.code().name if hasattr(e, "code") else None
        return {"error": CODES.get(code, code) or e.status_code}


def nothing(x):
    """True for an answer that has nothing in it, like [], no points or a count of 0."""
    if isinstance(x, dict):
        x = list(x.values())
    return all(map(nothing, x)) if isinstance(x, list) else x is None or x == 0 and x is not False


def same(name, f):
    global passed
    a, b = run(A, f), run(B, f)
    if equal(a, b):
        passed += 1
        # Both refused it, so no answer was compared.
        if isinstance(a, dict) and a.keys() == {"error"}:
            refused.append(f"{name} ({a['error']})")
        elif nothing(a):
            empty.append(name)
    else:
        failed.append(name)
        print(f"DIFFERENT {name}\n   reference {str(a)[:420]}\n   grauri  {str(b)[:420]}")


F, C = m.Filter, m.FieldCondition


def fc(key, **k):
    return C(key=key, **k)


D = m.Distance


def finish(mistakes, hollow):
    """`mistakes` is the number of requests that both must refuse, and `hollow` of those that
    find nothing. If there are more, too few real answers were compared."""
    print(f"{passed} identical, {len(failed)} different, {len(refused)} refused by both, {len(empty)} empty")
    more = len(refused) > mistakes
    if more:
        print(f"TOO FEW ANSWERS: only {mistakes} requests are wrong on purpose, and these were refused: {', '.join(refused)}")
    if len(empty) > hollow:
        more = True
        print(f"TOO FEW ANSWERS: only {hollow} requests find nothing on purpose, and these found nothing: {', '.join(empty)}")
    sys.exit(bool(failed) or more)
