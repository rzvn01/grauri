#!/usr/bin/env python3
"""Runs popular frameworks unchanged against a server. usage: frameworks.py <url>"""
import hashlib, sys, traceback, uuid
import numpy as np

URL, DIM = sys.argv[1], 64
TEXTS = ["the robot arm moves fast", "a belt carries the parts", "the sensor measures heat",
         "motors need regular service", "the robot stopped at the belt"]


def embed(text):
    v = np.zeros(DIM)
    for w in text.lower().split():
        v[int(hashlib.md5(w.encode()).hexdigest(), 16) % DIM] += 1
    return (v / (np.linalg.norm(v) or 1)).tolist()


def langchain():
    from langchain_core.documents import Document
    from langchain_core.embeddings import Embeddings
    from langchain_qdrant import FastEmbedSparse, QdrantVectorStore, RetrievalMode, SparseEmbeddings, SparseVector
    from qdrant_client import models as m

    class E(Embeddings):
        def embed_documents(self, texts): return [embed(t) for t in texts]
        def embed_query(self, text): return embed(text)

    class S(SparseEmbeddings):
        def embed_query(self, t):
            words = sorted({int(hashlib.md5(w.encode()).hexdigest(), 16) % 10**6 for w in t.split()})
            return SparseVector(indices=words, values=[1.0] * len(words))
        def embed_documents(self, texts): return [self.embed_query(t) for t in texts]

    docs = [Document(page_content=t, metadata={"n": i}) for i, t in enumerate(TEXTS)]
    for mode in (RetrievalMode.DENSE, RetrievalMode.SPARSE, RetrievalMode.HYBRID):
        s = QdrantVectorStore.from_documents(docs, E(), sparse_embedding=S(), url=URL, prefer_grpc=False,
                                             collection_name="lc", force_recreate=True, retrieval_mode=mode)
        assert s.similarity_search("robot arm", k=1)[0].metadata["n"] == 0, mode
        f = m.Filter(must=[m.FieldCondition(key="metadata.n", range=m.Range(gte=3))])
        assert s.similarity_search("robot belt", k=1, filter=f)[0].metadata["n"] == 4, mode
        if mode != RetrievalMode.SPARSE:
            assert len(s.max_marginal_relevance_search("robot", k=2, fetch_k=4)) == 2
    ids = s.add_texts(["extra text"])
    assert s.delete(ids) and s.get_by_ids(ids) == []


def llama_index():
    from llama_index.core.schema import TextNode
    from llama_index.core.vector_stores import ExactMatchFilter, MetadataFilters, VectorStoreQuery
    from llama_index.vector_stores.qdrant import QdrantVectorStore
    from qdrant_client import QdrantClient
    c = QdrantClient(url=URL, prefer_grpc=False)
    c.delete_collection("li")
    s = QdrantVectorStore("li", client=c)
    s.add([TextNode(text=t, id_=str(uuid.uuid4()), embedding=embed(t), metadata={"n": i}) for i, t in enumerate(TEXTS)])
    r = s.query(VectorStoreQuery(query_embedding=embed("sensor heat"), similarity_top_k=2))
    assert r.nodes[0].metadata["n"] == 2
    f = MetadataFilters(filters=[ExactMatchFilter(key="n", value=1)])
    r = s.query(VectorStoreQuery(query_embedding=embed("sensor heat"), similarity_top_k=2, filters=f))
    assert [n.metadata["n"] for n in r.nodes] == [1]
    s.delete_nodes([r.nodes[0].node_id])
    assert len(s.get_nodes(filters=None, node_ids=[r.nodes[0].node_id])) == 0


def haystack():
    from haystack import Document
    from haystack_integrations.document_stores.qdrant import QdrantDocumentStore
    from haystack_integrations.components.retrievers.qdrant import QdrantEmbeddingRetriever
    s = QdrantDocumentStore(url=URL, index="hs", embedding_dim=DIM, recreate_index=True, return_embedding=True)
    s.write_documents([Document(content=t, embedding=embed(t), meta={"n": i}) for i, t in enumerate(TEXTS)])
    assert s.count_documents() == 5
    r = QdrantEmbeddingRetriever(document_store=s, top_k=1).run(query_embedding=embed("motors service"))
    assert r["documents"][0].meta["n"] == 3
    f = {"field": "meta.n", "operator": ">=", "value": 3}
    found = s.filter_documents(filters=f)
    assert sorted(d.meta["n"] for d in found) == [3, 4]
    s.delete_documents([found[0].id])
    assert s.count_documents() == 4


def mem0():
    from mem0.vector_stores.qdrant import Qdrant
    from qdrant_client import QdrantClient
    c = QdrantClient(url=URL, prefer_grpc=False)
    c.delete_collection("m0")
    s = Qdrant(collection_name="m0", embedding_model_dims=DIM, client=c)
    ids = [str(uuid.uuid4()) for _ in TEXTS]
    s.insert(vectors=[embed(t) for t in TEXTS], payloads=[{"data": t, "user_id": "a" if i < 3 else "b"} for i, t in enumerate(TEXTS)], ids=ids)
    r = s.search(query="belt", vectors=embed("belt parts"), top_k=2, filters={"user_id": "a"})
    assert str(r[0].id) == ids[1] and len(r) == 2
    s.update(ids[0], vector=embed("new"), payload={"data": "new", "user_id": "a"})
    assert s.get(ids[0]).payload["data"] == "new"
    s.delete(ids[0])
    assert s.get(ids[0]) is None


bad = 0
for f in (langchain, llama_index, haystack, mem0):
    try:
        f()
        print("ok    ", f.__name__)
    except Exception:
        bad += 1
        print("FAILED", f.__name__, "\n  " + "\n  ".join(traceback.format_exc().strip().splitlines()[-7:]))
sys.exit(bool(bad))
