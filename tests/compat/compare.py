#!/usr/bin/env python3
"""Sends the same requests to a reference server and to grauri and compares
the answers. usage: compare.py <reference url> <grauri url>
GRAURI_API_KEY is sent to the second one."""
import uuid
import requests
from common import *

N = 1500
for name in ("docs", "eu", "man", "dot", "scale"):
    for c in (A, B):
        c.delete_collection(name)
same("create", lambda c: c.create_collection("docs", vectors_config={
    "dense": m.VectorParams(size=DIM, distance=D.COSINE), "small": m.VectorParams(size=4, distance=D.DOT)},
    sparse_vectors_config={"bm25": m.SparseVectorParams(modifier=m.Modifier.IDF), "raw": m.SparseVectorParams()}))
same("create twice", lambda c: c.create_collection("docs", vectors_config=m.VectorParams(size=4, distance=D.DOT)))
for name, d in (("eu", D.EUCLID), ("man", D.MANHATTAN), ("dot", D.DOT)):
    same("create " + name, lambda c: c.create_collection(name, vectors_config=m.VectorParams(size=DIM, distance=d)))
for f, t in (("city", "keyword"), ("price", "float"), ("n", "integer"), ("when", "datetime"), ("text", "text"),
             ("where", "geo"), ("ok", "bool"), ("tags", "keyword"), ("items[].size", "integer")):
    same("index " + f, lambda c: c.create_payload_index("docs", f, field_schema=t, wait=True))

WORDS = "red green blue fast slow robot arm sensor motor belt".split()
points = []
for i in range(N):
    p = {"city": R.choice(["Cluj", "Iasi", "Bonn", "Ulm"]), "price": round(R.uniform(0, 100), 2), "n": i,
         "when": f"2026-{R.randint(1, 12):02}-{R.randint(1, 28):02}T10:00:00Z", "ok": R.random() < 0.5,
         "text": " ".join(R.choices(WORDS, k=5)), "tags": R.sample(WORDS, R.randint(0, 3)),
         "where": {"lat": R.uniform(45, 55), "lon": R.uniform(5, 28)},
         "items": [{"size": R.randint(1, 9), "color": R.choice(WORDS[:3])} for _ in range(R.randint(0, 3))],
         "deep": {"a": {"b": R.randint(0, 5)}}}
    if i % 7 == 0:
        p["note"] = None
    if i % 11 == 0:
        p["extra"] = "yes"
    v = {"dense": vec(), "bm25": sparse(), "raw": sparse()}
    if i % 3:
        v["small"] = vec(4)
    pid = i if i % 5 else str(uuid.UUID(int=i * 7919 + 1))
    points.append(m.PointStruct(id=pid, vector=v, payload=p))
for i in range(0, N, 250):
    same(f"upsert {i}", lambda c: c.upsert("docs", points[i:i + 250], wait=True))
single = [m.PointStruct(id=i, vector=vec(), payload={"n": i}) for i in range(400)]
for name in ("eu", "man", "dot"):
    same("upsert " + name, lambda c: c.upsert(name, single, wait=True))
    for k in range(5):
        q = vec()
        same(f"search {name} {k}", lambda c: c.query_points(name, query=q, limit=12, with_vectors=True))
        limit = A.query_points(name, query=q, limit=12).points[6].score * (1.0001 if name != "dot" else 0.9999)
        same(f"threshold {name} {k}", lambda c: c.query_points(name, query=q, limit=12, score_threshold=limit))

filters = {
    "keyword": F(must=[fc("city", match=m.MatchValue(value="Cluj"))]),
    "integer": F(must=[fc("n", match=m.MatchValue(value=77))]),
    "bool": F(must=[fc("ok", match=m.MatchValue(value=True))]),
    "any": F(must=[fc("city", match=m.MatchAny(any=["Bonn", "Ulm"]))]),
    "except": F(must=[fc("city", **{"match": m.MatchExcept(**{"except": ["Bonn", "Ulm"]})})]),
    "tags": F(must=[fc("tags", match=m.MatchValue(value="robot"))]),
    "range": F(must=[fc("price", range=m.Range(gte=20, lt=40))]),
    "dates": F(must=[fc("when", range=m.DatetimeRange(gte="2026-03-01T00:00:00Z", lt="2026-06-01T00:00:00Z"))]),
    "text": F(must=[fc("text", match=m.MatchText(text="ROBOT arm"))]),
    "text any": F(must=[fc("text", match=m.MatchTextAny(text_any="belt motor"))]),
    "count": F(must=[fc("tags", values_count=m.ValuesCount(gte=2))]),
    "count zero": F(must=[fc("missing", values_count=m.ValuesCount(lt=1))]),
    "empty": F(must=[m.IsEmptyCondition(is_empty=m.PayloadField(key="note"))]),
    "empty tags": F(must=[m.IsEmptyCondition(is_empty=m.PayloadField(key="tags"))]),
    "null": F(must=[m.IsNullCondition(is_null=m.PayloadField(key="note"))]),
    "empty as true": F(must=[fc("tags", is_empty=True)]), "empty as false": F(must=[fc("tags", is_empty=False)]),
    "null as true": F(must=[fc("note", is_null=True)]), "null as false": F(must=[fc("note", is_null=False)]),
    "ids": F(must=[m.HasIdCondition(has_id=[1, 2, 3, 99999])]),
    "has vector": F(must=[m.HasVectorCondition(has_vector="small")]),
    "box": F(must=[fc("where", geo_bounding_box=m.GeoBoundingBox(top_left=m.GeoPoint(lat=52, lon=8), bottom_right=m.GeoPoint(lat=47, lon=20)))]),
    "radius": F(must=[fc("where", geo_radius=m.GeoRadius(center=m.GeoPoint(lat=50, lon=15), radius=300000))]),
    "nested": F(must=[m.NestedCondition(nested=m.Nested(key="items", filter=F(must=[fc("size", range=m.Range(gt=6)), fc("color", match=m.MatchValue(value="red"))])))]),
    "array path": F(must=[fc("items[].size", match=m.MatchValue(value=9))]),
    "prefix": F(must=[fc("text", match=m.MatchPrefix(prefix="ro"))]),
    "polygon": F(must=[fc("where", geo_polygon=m.GeoPolygon(
        exterior=m.GeoLineString(points=[m.GeoPoint(lat=a, lon=o) for a, o in ((46, 8), (54, 10), (52, 25), (47, 22), (46, 8))]),
        interiors=[m.GeoLineString(points=[m.GeoPoint(lat=a, lon=o) for a, o in ((49, 13), (51, 14), (50, 18), (49, 13))])]))]),
    "deep": F(must=[fc("deep.a.b", match=m.MatchValue(value=3))]),
    "not": F(must_not=[fc("city", match=m.MatchValue(value="Cluj")), fc("ok", match=m.MatchValue(value=True))]),
    "should": F(should=[fc("city", match=m.MatchValue(value="Ulm")), fc("price", range=m.Range(gt=90))]),
    "min should": F(min_should=m.MinShould(min_count=2, conditions=[fc("ok", match=m.MatchValue(value=True)), fc("city", match=m.MatchValue(value="Iasi")), fc("price", range=m.Range(lt=50))])),
    "mixed": F(must=[F(should=[fc("n", range=m.Range(lt=100)), fc("n", range=m.Range(gt=1400))])], must_not=[fc("tags", match=m.MatchValue(value="red"))]),
}


def reads(tag):
    for name, f in filters.items():
        same(f"{tag} count {name}", lambda c: c.count("docs", count_filter=f, exact=True))
        same(f"{tag} scroll {name}", lambda c: c.scroll("docs", scroll_filter=f, limit=30))
        q = vec()
        same(f"{tag} search {name}", lambda c: c.query_points("docs", query=q, using="dense", query_filter=f, limit=10, with_payload=["n", "deep.a"], search_params=m.SearchParams(exact=True)))
    same(tag + " count", lambda c: c.count("docs"))
    P = m.Prefetch
    for k in range(6):
        q, s, s2 = vec(), sparse(), vec(4)
        same(f"{tag} dense {k}", lambda c: c.query_points("docs", query=q, using="dense", limit=15, offset=3, with_payload=True))
        same(f"{tag} sparse {k}", lambda c: c.query_points("docs", query=s, using="raw", limit=15, with_vectors=["raw"]))
        # The reference keeps deleted points in its term statistics until it
        # rebuilds a segment, so these are compared on a fresh copy.
        where = "docs" if tag == "fresh" else "copy"
        same(f"{tag} idf {k}", lambda c: c.query_points(where, query=s, using="bm25", limit=15))
        same(f"{tag} idf filter {k}", lambda c: c.query_points(where, query=s, using="bm25", limit=15, query_filter=filters["keyword"]))
        pre = [P(query=q, using="dense", limit=20), P(query=s, using="raw", limit=20)]
        same(f"{tag} rrf {k}", lambda c: c.query_points("docs", prefetch=pre, query=m.FusionQuery(fusion=m.Fusion.RRF), limit=40))
        same(f"{tag} rrf k {k}", lambda c: c.query_points("docs", prefetch=pre, query=m.RrfQuery(rrf=m.Rrf(k=60)), limit=40))
        same(f"{tag} rrf weights {k}", lambda c: c.query_points("docs", prefetch=pre, query=m.RrfQuery(rrf=m.Rrf(weights=[3.0, 1.0])), limit=40))
        same(f"{tag} dbsf {k}", lambda c: c.query_points("docs", prefetch=pre, query=m.FusionQuery(fusion=m.Fusion.DBSF), limit=40))
        same(f"{tag} rrf filter {k}", lambda c: c.query_points("docs", prefetch=pre, query=m.FusionQuery(fusion=m.Fusion.RRF), query_filter=filters["any"], limit=40))
        same(f"{tag} rescore {k}", lambda c: c.query_points("docs", prefetch=P(query=s, using="raw", limit=30), query=q, using="dense", limit=10))
        same(f"{tag} by id {k}", lambda c: c.query_points("docs", query=(1, 2, 3, 4, 6, 7)[k], using="dense", limit=10))
        same(f"{tag} recommend {k}", lambda c: c.query_points("docs", query=m.RecommendQuery(recommend=m.RecommendInput(positive=[1, 2, q], negative=[3])), using="dense", limit=10))
        same(f"{tag} groups {k}", lambda c: [(g.id, [h.id for h in g.hits]) for g in c.query_points_groups("docs", group_by="city", query=q, using="dense", limit=3, group_size=4, search_params=m.SearchParams(exact=True)).groups])
    same(tag + " batch", lambda c: [r.points for r in c.query_batch_points("docs", [m.QueryRequest(query=q, using="dense", limit=3), m.QueryRequest(query=s, using="raw", limit=3)])])
    same(tag + " facet", lambda c: sorted((h.value, h.count) for h in c.facet("docs", "city", exact=True).hits))
    same(tag + " facet filter", lambda c: sorted((h.value, h.count) for h in c.facet("docs", "tags", facet_filter=filters["range"], limit=20, exact=True).hits))
    same(tag + " order", lambda c: c.scroll("docs", limit=20, order_by=m.OrderBy(key="n", direction="desc")))
    same(tag + " order from", lambda c: c.scroll("docs", limit=20, order_by=m.OrderBy(key="n", start_from=500), scroll_filter=filters["bool"]))
    same(tag + " order query", lambda c: [p.id for p in c.query_points("docs", query=m.OrderByQuery(order_by="n"), limit=9).points])
    same(tag + " retrieve", lambda c: c.retrieve("docs", [5000, 3, 2, points[5].id], with_vectors=True))
    same(tag + " exclude", lambda c: c.retrieve("docs", [3, 4], with_payload=m.PayloadSelectorExclude(exclude=["deep.a", "text"])))
    ids, page = {0: [], 1: []}, None
    for i, c in enumerate((A, B)):
        page = None
        while True:
            rows, page = c.scroll("docs", limit=170, offset=page, with_payload=False)
            ids[i] += [r.id for r in rows]
            if page is None:
                break
    same(tag + " pages", lambda c: ids[0 if c is A else 1])


reads("fresh")
P1 = [1, 2, 3, points[5].id]
same("set payload", lambda c: c.set_payload("docs", {"city": "Rome", "new": [1, 2]}, points=P1, wait=True))
same("set payload at key", lambda c: c.set_payload("docs", {"x": 1}, points=P1, key="deep.a", wait=True))
same("set payload by filter", lambda c: c.set_payload("docs", {"cheap": True}, points=F(must=[fc("price", range=m.Range(lt=5))]), wait=True))
same("overwrite payload", lambda c: c.overwrite_payload("docs", {"only": "this"}, points=[4], wait=True))
same("delete payload", lambda c: c.delete_payload("docs", ["text", "deep.a.b"], points=[6, 7], wait=True))
same("clear payload", lambda c: c.clear_payload("docs", points_selector=[8, 9], wait=True))
v1, v2 = vec(), vec(4)
same("update vectors", lambda c: c.update_vectors("docs", [m.PointVectors(id=11, vector={"dense": v1}), m.PointVectors(id=12, vector={"small": v2})], wait=True))
same("delete vectors", lambda c: c.delete_vectors("docs", ["raw"], [13, 14], wait=True))
same("delete ids", lambda c: c.delete("docs", [16, 17, 70000], wait=True))
same("delete by filter", lambda c: c.delete("docs", F(must=[fc("n", range=m.Range(gte=1000, lt=1100))]), wait=True))
v3 = {"dense": vec(), "bm25": sparse()}
same("replace point", lambda c: c.upsert("docs", [m.PointStruct(id=18, vector=v3, payload={"city": "Ulm"})], wait=True))
same("batch update", lambda c: [r.status for r in c.batch_update_points("docs", [
    m.DeleteOperation(delete=m.PointIdsList(points=[19])),
    m.SetPayloadOperation(set_payload=m.SetPayload(payload={"b": 1}, points=[21])),
    m.UpsertOperation(upsert=m.PointsList(points=[m.PointStruct(id=19, vector={"dense": v1[::-1]}, payload={"back": 1})]))], wait=True)])
VS = [vec() for _ in range(7)]
new = [m.PointStruct(id=i, vector={"dense": VS[k]}, payload={"mode": k}) for k, i in enumerate((20, 90001))]
same("insert only", lambda c: c.upsert("docs", new, wait=True, update_mode=m.UpdateMode.INSERT_ONLY))
new2 = [m.PointStruct(id=i, vector={"dense": VS[k + 2]}, payload={"mode": k + 5}) for k, i in enumerate((22, 90002))]
same("update only", lambda c: c.upsert("docs", new2, wait=True, update_mode=m.UpdateMode.UPDATE_ONLY))
same("update filter", lambda c: c.upsert("docs", [m.PointStruct(id=i, vector={"dense": VS[k + 4]}, payload={"f": 1}) for k, i in enumerate((23, 24, 26))], wait=True, update_filter=F(must=[fc("ok", match=m.MatchValue(value=True))])))
same("after modes", lambda c: c.retrieve("docs", [20, 90001, 22, 90002, 23, 24, 26], with_vectors=True))
same("after changes", lambda c: c.retrieve("docs", list(range(1, 22)) + [points[5].id], with_vectors=True))
for c in (A, B):
    c.delete_collection("copy")
    c.create_collection("copy", vectors_config={}, sparse_vectors_config={"bm25": m.SparseVectorParams(modifier=m.Modifier.IDF)})
    rows, _ = c.scroll("docs", limit=N, with_vectors=["bm25"])
    c.upsert("copy", [m.PointStruct(id=r.id, vector={"bm25": r.vector["bm25"]} if r.vector.get("bm25") else {}, payload=r.payload) for r in rows], wait=True)
reads("changed")
c = A, B
for x in c:
    x.delete_collection("copy")

LINES = ["The quick brown foxes are jumping over the lazy dogs", "Robots don't sleep, robots work", "A robot's arm: fast & precise!",
         "Der schnelle Roboter arbeitet", "running runs runner ran", "e-mail user@example.com now", "", "the and of", "Belt belt BELT motor",
         "Sensors measure heat; sensor reading 42.5 degrees", "naïve café déjà vu", "robot arm motor belt sensor " * 5]
BM = "qdrant/bm25"
for c in (A, B):
    c.delete_collection("texts")
same("create texts", lambda c: c.create_collection("texts", vectors_config={"d": m.VectorParams(size=4, distance=D.DOT)}, sparse_vectors_config={
    "s": m.SparseVectorParams(modifier=m.Modifier.IDF), "de": m.SparseVectorParams(), "own": m.SparseVectorParams()}))
for f, k in (("t", {"scoring": True}), ("stem", {"scoring": m.TextScoringParams(type="bm25") if hasattr(m, "TextScoringParams") else True, "stemmer": m.SnowballParams(type="snowball", language="english"), "stopwords": "english"}),
             ("pre", {"tokenizer": "prefix", "min_token_len": 2, "max_token_len": 5}), ("ws", {"tokenizer": "whitespace", "lowercase": False})):
    same("text index " + f, lambda c: c.create_payload_index("texts", f, field_schema=m.TextIndexParams(type="text", **k), wait=True))
tv = [vec(4) for _ in range(60)]
trows = lambda: [m.PointStruct(id=i, payload={**{f: LINES[i % 12] + (" extra" * (i // 12)) for f in ("t", "stem", "pre", "ws")}, "n": i, "at": f"2026-01-{1 + i % 28:02}T00:00:00Z", "where": {"lat": 40 + i / 10, "lon": 20}, "opt": {} if i % 2 else {"x": i}},
    vector={"d": tv[i], "s": m.Document(text=LINES[i % 12] + " extra" * (i // 12), model=BM), "de": m.Document(text=LINES[i % 12], model=BM, options={"language": "german"}),
            "own": m.Document(text=LINES[i % 12], model=BM, options={"k": 2.0, "b": 0.3, "avg_len": 10, "stemmer": {"type": "none"}, "stopwords": {"custom": ["robot"]}})}) for i in range(60)]
same("upsert texts", lambda c: c.upsert("texts", trows(), wait=True))
same("bm25 vectors", lambda c: c.retrieve("texts", list(range(24)), with_vectors=True))
E = lambda **k: k
for q in ("robot arm", "sensors measuring", "the lazy dog", "belt", "extra robots", "schnelle Roboter", "nothing here", "42 degrees", "café"):
    for v, o in (("s", None), ("de", {"language": "german"})):
        same(f"bm25 {v} {q}", lambda c: c.query_points("texts", query=m.Document(text=q, model=BM, options=o), using=v, limit=60))
    for f in ("t", "stem"):
        same(f"text {f} {q}", lambda c: c.query_points("texts", query=m.TextQuery(text=q), using=f, limit=60))
        same(f"text {f} filter {q}", lambda c: c.query_points("texts", query=m.TextQuery(text=q), using=f, limit=60, query_filter=F(must=[fc("n", range=m.Range(lt=30))])))
    for f in ("t", "stem", "pre", "ws"):
        same(f"match {f} {q}", lambda c: c.count("texts", count_filter=F(must=[fc(f, match=m.MatchText(text=q))])))
for q in ("rob", "Robot", "sens", "bel mot"):
    for f in ("pre", "ws"):
        same(f"match {f} {q}", lambda c: c.count("texts", count_filter=F(must=[fc(f, match=m.MatchText(text=q))])))
same("text without scoring", lambda c: c.query_points("texts", query=m.TextQuery(text="robot"), using="pre"))
# Without this, the client refuses the name and asks no server.
A.cloud_inference = B.cloud_inference = True
# Qdrant answers 500 there, because it has no service for models.
unknown = run(B, lambda c: c.query_points("texts", query=m.Document(text="x", model="nope/nope"), using="s"))
assert unknown == {"error": 400}, unknown
A.cloud_inference = B.cloud_inference = False
q1, q2 = vec(4), vec(4)
pre2 = [m.Prefetch(query=q1, using="d", limit=20), m.Prefetch(query=q2, using="d", limit=20)]
geo = m.GeoDistance(geo_distance=m.GeoDistanceParams(origin=m.GeoPoint(lat=44, lon=21), to="where"))
formulas = {
    "score": m.SumExpression(sum=["$score", m.MultExpression(mult=[0.5, "$score[1]"])]),
    "condition": m.SumExpression(sum=["$score", m.MultExpression(mult=[2.0, fc("n", range=m.Range(gte=20))])]),
    "math": m.DivExpression(div=m.DivParams(left=m.LnExpression(ln=m.SumExpression(sum=[1.0, "n"])), right=m.SqrtExpression(sqrt=m.SumExpression(sum=["n", 4.0])))),
    "pow": m.PowExpression(pow=m.PowParams(base=m.AbsExpression(abs="$score"), exponent=0.5)),
    "neg exp": m.NegExpression(neg=m.ExpExpression(exp=m.MultExpression(mult=["$score", 0.1]))),
    "geo": m.NegExpression(neg=geo), "geo decay": m.GaussDecayExpression(gauss_decay=m.DecayParamsExpression(x=geo, scale=100000)),
    "date decay": m.ExpDecayExpression(exp_decay=m.DecayParamsExpression(x=m.DatetimeKeyExpression(datetime_key="at"), target=m.DatetimeExpression(datetime="2026-01-10T00:00:00Z"), scale=86400, midpoint=0.7)),
    "lin decay": m.LinDecayExpression(lin_decay=m.DecayParamsExpression(x="n", target=30, scale=20, midpoint=0.2)),
    "missing": m.SumExpression(sum=["$score", "opt.x"]), "bad": m.LnExpression(ln=m.NegExpression(neg=1.0)),
    "by zero": m.DivExpression(div=m.DivParams(left=1.0, right=m.MultExpression(mult=["n", 0.0]), by_zero_default=7.0)),
}
for n, f in formulas.items():
    same("formula " + n, lambda c: c.query_points("texts", prefetch=pre2, query=m.FormulaQuery(formula=f), limit=40))
same("formula defaults", lambda c: c.query_points("texts", prefetch=pre2, query=m.FormulaQuery(formula=formulas["missing"], defaults={"opt.x": 5}), limit=40))
same("dbsf weights", lambda c: c.query_points("texts", prefetch=pre2, query=m.DbsfQuery(dbsf=m.Dbsf(weights=[2.0, 0.5])), limit=40))
same("text index info", lambda c: sorted((k, v.data_type) for k, v in c.get_collection("texts").payload_schema.items()))
for c in (A, B):
    c.delete_collection("texts")
for c in (A, B):
    c.delete_collection("late")
same("create without index", lambda c: c.create_collection("late", vectors_config=m.VectorParams(size=16, distance=D.COSINE), hnsw_config=m.HnswConfigDiff(m=0, payload_m=0)))
lv = [vec(16) for _ in range(3000)]
same("upsert without index", lambda c: c.upsert("late", m.Batch(ids=list(range(3000)), vectors=lv, payloads=[{"t": i % 30} for i in range(3000)]), wait=True))
for step in ("off", "on"):
    for k in range(4):
        q = vec(16)
        same(f"index {step} {k}", lambda c: c.query_points("late", query=q, limit=10, search_params=m.SearchParams(exact=True)))
        same(f"index {step} filter {k}", lambda c: c.query_points("late", query=q, limit=10, query_filter=F(must=[fc("t", match=m.MatchValue(value=k))])))
    # In several cells, each part is too small for an index.
    if not __import__("os").environ.get("CELLS"):
        assert (B.get_collection("late").indexed_vectors_count > 0) == (step == "on"), "index is " + step
    if step == "off":
        same("turn index on", lambda c: c.update_collection("late", hnsw_config=m.HnswConfigDiff(m=16)))
        same("index setting", lambda c: c.get_collection("late").config.hnsw_config.m)
        __import__("time").sleep(3)
for c in (A, B):
    c.delete_collection("late")
MV = m.VectorParams(size=8, distance=D.COSINE, multivector_config=m.MultiVectorConfig(comparator=m.MultiVectorComparator.MAX_SIM))
same("create multi", lambda c: (c.delete_collection("multi"), c.create_collection("multi", vectors_config={"late": MV, "dense": m.VectorParams(size=DIM, distance=D.COSINE)}))[1])
rows = [m.PointStruct(id=i, vector={"late": [vec(8) for _ in range(R.randint(1, 6))], "dense": vec()}, payload={"n": i}) for i in range(300)]
same("upsert multi", lambda c: c.upsert("multi", rows, wait=True))
same("retrieve multi", lambda c: c.retrieve("multi", [1, 2], with_vectors=True))
for k in range(5):
    q, qs = vec(), [vec(8) for _ in range(4)]
    same(f"multi {k}", lambda c: c.query_points("multi", query=qs, using="late", limit=12))
    same(f"multi one row {k}", lambda c: c.query_points("multi", query=qs[0], using="late", limit=12))
    same(f"multi rerank {k}", lambda c: c.query_points("multi", prefetch=m.Prefetch(query=q, using="dense", limit=40), query=qs, using="late", limit=12))
    same(f"multi by id {k}", lambda c: c.query_points("multi", query=k, using="late", limit=12))
    for name, kind in (("docs", "cosine"), ("dot", "dot"), ("man", "manhattan"), ("eu", "euclid")):
        u = "dense" if name == "docs" else ""
        for d in (0.0, 0.3, 0.8):
            same(f"mmr {kind} {d} {k}", lambda c: [p.id for p in c.query_points(name, query=m.NearestQuery(nearest=q, mmr=m.Mmr(diversity=d, candidates_limit=50)), using=u or None, limit=10).points])
        ex = dict(positive=[1, 2, q], negative=[3, 7])
        for st in ("best_score", "sum_scores"):
            same(f"recommend {st} {kind} {k}", lambda c: c.query_points(name, query=m.RecommendQuery(recommend=m.RecommendInput(strategy=st, **ex)), using=u or None, limit=10))
            same(f"recommend {st} negative {kind} {k}", lambda c: c.query_points(name, query=m.RecommendQuery(recommend=m.RecommendInput(strategy=st, negative=[3, q])), using=u or None, limit=10))
        pairs = [m.ContextPair(positive=1, negative=2), m.ContextPair(positive=12, negative=q), m.ContextPair(positive=22, negative=6)]
        same(f"discover {kind} {k}", lambda c: c.query_points(name, query=m.DiscoverQuery(discover=m.DiscoverInput(target=q, context=pairs)), using=u or None, limit=10))
        same(f"context {kind} {k}", lambda c: [round(p.score, 3) for p in c.query_points(name, query=m.ContextQuery(context=pairs), using=u or None, limit=10).points])
    same(f"recommend sparse {k}", lambda c: c.query_points("docs", query=m.RecommendQuery(recommend=m.RecommendInput(strategy="sum_scores", positive=[1, 2])), using="raw", limit=10))
for c in (A, B):
    c.delete_collection("multi")


def rest(c, method, path, body=None):
    """For requests that the client does not have, so always over REST."""
    url, key = (sys.argv[1], None) if c is A else (sys.argv[2], os.environ.get("GRAURI_API_KEY"))
    r = requests.request(method, url + path, json=body, headers={"api-key": key} if key else {}, timeout=60)
    if not r.ok:
        raise Refusal(r.status_code, r.text)
    return r.json()["result"]


hits = lambda groups: [(g["id"], [h["id"] for h in g["hits"]]) for g in groups["groups"]]
for name, u in (("docs", "dense"), ("dot", None), ("man", None), ("eu", None)):
    at = f"/collections/{name}/points"
    near = {"positive": [1, 2], "negative": [3], "using": u, "limit": 8, "with_payload": True}
    best = {**near, "strategy": "best_score", "filter": {"must": [{"key": "n", "range": {"lt": 300}}]}, "offset": 2}
    pairs = [{"positive": 1, "negative": 2}, {"positive": 12, "negative": 22}]
    target = {"target": 11, "context": pairs, "using": u, "limit": 8, "with_payload": True}
    same(f"older recommend {name}", lambda c: rest(c, "POST", at + "/recommend", near))
    same(f"older recommend batch {name}", lambda c: [ties(x) for x in rest(c, "POST", at + "/recommend/batch", {"searches": [near, best]})])
    same(f"older recommend groups {name}", lambda c: hits(rest(c, "POST", at + "/recommend/groups", {**near, "group_by": "city" if u else "n", "limit": 3, "group_size": 2})))
    same(f"older discover {name}", lambda c: rest(c, "POST", at + "/discover", target))
    same(f"older discover batch {name}", lambda c: [ties(x) for x in rest(c, "POST", at + "/discover/batch", {"searches": [target, {**target, "limit": 3}]})])
    same(f"older context {name}", lambda c: [round(p["score"], 3) for p in rest(c, "POST", at + "/discover", {"context": pairs, "using": u, "limit": 8})])
for what, body in (("batch without searches", {}), ("batch of no objects", {"searches": [7]})):
    same("error: recommend " + what, lambda c: rest(c, "POST", "/collections/docs/points/recommend/batch", body))
    same("error: discover " + what, lambda c: rest(c, "POST", "/collections/docs/points/discover/batch", body))
same("cluster", lambda c: rest(c, "GET", "/cluster"))
# What Qdrant finds there depends on what was asked before.
same("issues", lambda c: list(rest(c, "GET", "/issues")))
telemetry = lambda t: (sorted({"name", "version", "startup"} & set(t["app"])), t["collections"]["number_of_collections"], (t.get("cluster") or {}).get("enabled", False))
same("telemetry", lambda c: telemetry(rest(c, "GET", "/telemetry")))
same("timeout", lambda c: rest(c, "POST", "/collections/docs/points/count?timeout=5", {}))
same("error: timeout of zero", lambda c: rest(c, "POST", "/collections/docs/points/count?timeout=0", {}))
off = m.StrictModeConfig(enabled=False)
same("strict mode off", lambda c: (c.delete_collection("strict"), c.create_collection("strict", vectors_config=m.VectorParams(size=4, distance=D.DOT), strict_mode_config=off))[1])
same("strict mode still off", lambda c: c.update_collection("strict", strict_mode_config=off))
for c in (A, B):
    c.delete_collection("strict")
same("alias", lambda c: c.update_collection_aliases([m.CreateAliasOperation(create_alias=m.CreateAlias(collection_name="docs", alias_name="live"))]))
same("search alias", lambda c: c.query_points("live", query=v1, using="dense", limit=5))
same("aliases", lambda c: c.get_aliases())
same("exists", lambda c: (c.collection_exists("docs"), c.collection_exists("live"), c.collection_exists("nope")))
same("collections", lambda c: sorted(x.name for x in c.get_collections().collections))
same("info", lambda c: (lambda i: (i.points_count, i.config.params.vectors, i.config.params.sparse_vectors, sorted(i.payload_schema)))(c.get_collection("docs")))
same("error: no collection", lambda c: c.query_points("nope", query=v1))
same("error: wrong size", lambda c: c.query_points("docs", query=[1.0, 2.0], using="dense"))
same("error: wrong name", lambda c: c.query_points("docs", query=v1, using="other"))
same("error: upsert size", lambda c: c.upsert("dot", [m.PointStruct(id=1, vector=[1.0])], wait=True))
same("error: missing id", lambda c: c.query_points("docs", query=123456, using="dense"))
same("error: bad id", lambda c: c.retrieve("docs", ["not-a-uuid"]))
same("delete collection", lambda c: c.delete_collection("eu"))
same("delete collection again", lambda c: c.delete_collection("eu"))
same("collections left", lambda c: sorted(x.name for x in c.get_collections().collections))
finish(mistakes=15, hollow=33)
