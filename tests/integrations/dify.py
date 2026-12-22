"""The Qdrant connector of Dify, run inside its container:

docker run --rm --network host -v ./tests/integrations:/t -w /app/api --entrypoint .venv/bin/python langgenius/dify-api /t/dify.py <url> <api key>
"""
import hashlib, sys, uuid
from unittest.mock import MagicMock, patch

sys.path.insert(0, "/app/api")
from core.rag.models.document import Document
from dify_vdb_qdrant import qdrant_vector as q


def embed(text):
    v = [0.0] * 64
    for w in text.lower().split():
        v[hashlib.md5(w.encode()).digest()[0] % 64] += 1
    return v


TEXTS = ["the robot arm moves fast", "a belt carries the parts", "the sensor measures heat"]
ids = [str(uuid.uuid4()) for _ in TEXTS]
docs = [Document(page_content=t, metadata={"doc_id": i, "doc_hash": i, "document_id": f"d{n}", "dataset_id": "s"}) for n, (t, i) in enumerate(zip(TEXTS, ids))]
config = q.QdrantConfig(endpoint=sys.argv[1], api_key=sys.argv[2], timeout=20, root_path="/tmp", grpc_port=int(sys.argv[1].rsplit(":", 1)[1]) + 1, prefer_grpc=len(sys.argv) > 3, replication_factor=1, write_consistency_factor=1)
with patch.object(q, "redis_client", MagicMock(get=lambda *_: None)):
    v = q.QdrantVector("dify", "group", config)
    v._client.delete_collection("dify")
    v.create(docs, [embed(t) for t in TEXTS])
    assert v.text_exists(ids[0])
    found = v.search_by_vector(embed("heat sensor"), top_k=1, score_threshold=0.1)
    assert found[0].page_content == TEXTS[2] and found[0].metadata["score"] > 0.1
    found = v.search_by_vector(embed("robot"), top_k=3, document_ids_filter=["d1"])
    assert [d.metadata["document_id"] for d in found] == ["d1"]
    assert v.search_by_full_text("belt", top_k=2)[0].page_content == TEXTS[1]
    v.delete_by_ids([ids[0]])
    assert not v.text_exists(ids[0])
    v.delete_by_metadata_field("document_id", "d1")
    assert not v.text_exists(ids[1]) and v.text_exists(ids[2])
print("dify ok")
