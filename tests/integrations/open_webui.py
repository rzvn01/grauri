"""The Qdrant connectors of Open WebUI, run inside its container:

docker run --rm --network host -v ./tests/integrations:/t -w /app/backend -e VECTOR_DB=qdrant -e QDRANT_URI=<url> -e QDRANT_API_KEY=<key> \
    --entrypoint python ghcr.io/open-webui/open-webui:main-slim /t/open_webui.py
"""
import hashlib, sys

sys.path.insert(0, "/app/backend")


def embed(text):
    v = [0.0] * 64
    for w in text.lower().split():
        v[hashlib.md5(w.encode()).digest()[0] % 64] += 1
    return v


TEXTS = ["the robot arm moves fast", "a belt carries the parts", "the sensor measures heat"]
ID = [f"00000000-0000-0000-0000-00000000000{i}" for i in range(3)]


def run(client, name):
    if client.has_collection(name):
        client.delete_collection(name)
    items = [{"id": i, "text": t, "vector": embed(t), "metadata": {"file_id": f"f{n}", "name": t[:5]}} for n, (i, t) in enumerate(zip(ID, TEXTS))]
    client.insert(name, items)
    assert client.has_collection(name)
    r = client.search(name, [embed("heat sensor")], limit=2)
    assert r.documents[0][0] == TEXTS[2] and r.metadatas[0][0]["file_id"] == "f2", r
    assert client.query(name, filter={"file_id": "f1"}).documents[0] == [TEXTS[1]]
    client.upsert(name, [dict(items[0], text="changed")])
    assert "changed" in client.get(name).documents[0] and len(client.get(name).ids[0]) == 3
    client.delete(name, filter={"file_id": "f0"})
    client.delete(name, ids=[ID[1]])
    assert client.get(name).ids[0] == [ID[2]] or len(client.get(name).ids[0]) == 1
    client.delete_collection(name)
    assert not client.has_collection(name)


from open_webui.retrieval.vector.dbs.qdrant import QdrantClient
from open_webui.retrieval.vector.dbs.qdrant_multitenancy import QdrantClient as Shared

run(QdrantClient(), "file-one")
run(Shared(), "file-two")
print("open webui ok")
