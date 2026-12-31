#!/usr/bin/env python3
"""Like compare.py, for the less common features.
usage: features.py <reference url> <grauri url>"""
import json, os, urllib.error, urllib.request, uuid
from common import *

T = "g" if G else "r"  # Both interfaces can be tested at the same time.
DOCS, SIDE, ONE, CODE, MULTI, TYPES = (T + x for x in ("-docs", "-side", "-one", "-code", "-multi", "-types"))
for c in (A, B):
    for n in (DOCS, SIDE, ONE, CODE, MULTI, TYPES):
        c.delete_collection(n)
N = 400
UID = [str(uuid.UUID(int=i * 7919 + 1)) for i in range(N)]
for c in (A, B):
    c.create_collection(DOCS, vectors_config={"d": m.VectorParams(size=DIM, distance=D.COSINE), "e": m.VectorParams(size=DIM, distance=D.EUCLID),
        "man": m.VectorParams(size=DIM, distance=D.MANHATTAN)},
        sparse_vectors_config={"s": m.SparseVectorParams(modifier=m.Modifier.IDF), "raw": m.SparseVectorParams()})
    c.create_collection(SIDE, vectors_config={"d": m.VectorParams(size=DIM, distance=D.DOT), "": m.VectorParams(size=DIM, distance=D.DOT)}, sparse_vectors_config={"s": m.SparseVectorParams()})
    c.create_payload_index(DOCS, "text", field_schema=m.TextIndexParams(type="text", scoring=m.TextScoringParams(type="bm25") if hasattr(m, "TextScoringParams") else True), wait=True)
WORDS = "red green blue fast slow robot arm sensor motor belt".split()
rows = []
for i in range(N):
    v = {"d": vec(), "e": vec(), "man": vec(), "s": sparse(), "raw": sparse()}
    if i % 13 == 0:
        del v["e"]
    link = [i % 40, UID[i % 40], UID[i % 40].upper(), str(i % 40), -i][i % 5]
    rows.append(m.PointStruct(id=i if i % 4 else UID[i], vector=v, payload={"n": i, "part": i % 3, "link": link, "text": " ".join(R.choices(WORDS, k=R.randint(1, 9)))}))
side = [m.PointStruct(id=i if i % 2 else UID[i], vector={"d": vec(), "": vec(), "s": sparse()} if i % 7 else {"d": vec()}, payload={"title": f"t{i}", "x": {"y": i}}) for i in range(40)]
same("upsert", lambda c: (c.upsert(DOCS, rows, wait=True), c.upsert(SIDE, side, wait=True)))


def fcount(name, f):
    same("count " + name, lambda c: c.count(DOCS, count_filter=f, exact=True))
    same("scroll " + name, lambda c: c.scroll(DOCS, scroll_filter=f, limit=N, with_payload=False))


for total in (1, 2, 3, 7, 64):
    for index in range(min(total, 7)):
        fcount(f"slice {total} {index}", F(must=[m.SliceCondition(slice=m.Slice(total=total, index=index))]))
fcount("slice not", F(must_not=[m.SliceCondition(slice=m.Slice(total=4, index=1))], must=[fc("part", match=m.MatchValue(value=1))]))

part = F(must=[fc("part", match=m.MatchValue(value=1))])
Corpus = lambda f: m.SearchParams(idf=m.IdfCorpusParams(corpus=f))
for k in range(8):
    q = sparse()
    f = F(must=[fc("n", range=m.Range(lt=40 * k + 5))])
    same(f"idf corpus {k}", lambda c: c.query_points(DOCS, query=q, using="s", limit=20, search_params=Corpus(f)))
    same(f"idf corpus and filter {k}", lambda c: c.query_points(DOCS, query=q, using="s", limit=20, search_params=Corpus(f), query_filter=part))
    t = " ".join(R.choices(WORDS, k=2))
    # All that match: which of equally good ones are the last of a shorter list is not defined.
    same(f"text corpus {k}", lambda c: c.query_points(DOCS, query=m.TextQuery(text=t), using="text", limit=1000, search_params=Corpus(f)))
same("idf without modifier", lambda c: c.query_points(DOCS, query=sparse(), using="raw", search_params=Corpus(part)))
same("idf on dense", lambda c: c.query_points(DOCS, query=vec(), using="d", search_params=Corpus(part)))

look = lambda c, v=None: m.LookupLocation(collection=c, vector=v)
reco = lambda s=None, **k: m.RecommendQuery(recommend=m.RecommendInput(strategy=s, **k))
pairs = [m.ContextPair(positive=1, negative=3), m.ContextPair(positive=5, negative=vec())]
queries = {"id": 3, "uuid": UID[2], "average": reco(positive=[1, 3], negative=[5]), "best": reco("best_score", positive=[1, 3], negative=[5, vec()]), "sum": reco("sum_scores", positive=[1], negative=[UID[4]]),
           "discover": m.DiscoverQuery(discover=m.DiscoverInput(target=9, context=pairs)), "mmr": m.NearestQuery(nearest=3, mmr=m.Mmr(diversity=0.4, candidates_limit=40)), "no point": 9999, "no vector": 7}
for name, q in queries.items():
    for where, v in ((SIDE, "d"), (SIDE, ""), (SIDE, None), (DOCS, "d"), (DOCS, "e"), (DOCS, None), (SIDE, "zz"), ("nope", None)):
        same(f"lookup_from {name} {where} {v}", lambda c: c.query_points(DOCS, query=q, using="d", limit=12, lookup_from=look(where, v)))
same("lookup_from in prefetch", lambda c: c.query_points(DOCS, prefetch=m.Prefetch(query=3, using="d", limit=30, lookup_from=look(SIDE, "d")), query=5, using="e", limit=10))
same("lookup_from sparse", lambda c: c.query_points(DOCS, query=3, using="raw", limit=10, lookup_from=look(SIDE, "s")))
P = m.Prefetch
for k in range(6):
    q, i, j = vec(), 1 + 4 * k, 2 + 4 * k
    two = [P(query=i, using="d", limit=30), P(query=vec(), using="man", limit=60)]
    for n, r in (("rrf", m.FusionQuery(fusion=m.Fusion.RRF)), ("dbsf", m.FusionQuery(fusion=m.Fusion.DBSF)), ("formula", m.FormulaQuery(formula="$score"))):
        same(f"ids of prefetch {n} {k}", lambda c: c.query_points(DOCS, prefetch=two, query=r, limit=90))
    same(f"ids of prefetch dense {k}", lambda c: c.query_points(DOCS, prefetch=two, query=q, using="d", limit=90))
    same(f"ids of prefetch by id {k}", lambda c: c.query_points(DOCS, prefetch=two, query=j, using="d", limit=90))
    deep = P(prefetch=two, query=q, using="d", limit=80)
    same(f"ids of deep prefetch {k}", lambda c: c.query_points(DOCS, prefetch=[deep, P(query=j, using="man", limit=50)], query=m.FusionQuery(fusion=m.Fusion.RRF), limit=120))
    same(f"nested fusion {k}", lambda c: c.query_points(DOCS, prefetch=[P(prefetch=two, query=m.RrfQuery(rrf=m.Rrf(weights=[1.0, 0.83])), limit=25)], query=q, using="d", limit=25))
same("prefetch without query", lambda c: c.query_points(DOCS, prefetch=P(query=vec(), using="d", limit=5)))
wide = [P(query=1, using="d", limit=300), P(query=vec(), using="man", limit=300)]
same("order with prefetched ids", lambda c: [p.id for p in c.query_points(DOCS, prefetch=wide, query=m.FormulaQuery(formula="n"), limit=20).points])

for name, w in (("name", SIDE), ("all", m.WithLookup(collection=SIDE, with_payload=True, with_vectors=True)), ("some", m.WithLookup(collection=SIDE, with_payload=["x.y"], with_vectors=["d"])),
                ("nothing", m.WithLookup(collection=SIDE, with_payload=False, with_vectors=False)), ("default", m.WithLookup(collection=SIDE)), ("missing", "nope")):
    q = vec()
    same(f"with_lookup {name}", lambda c: c.query_points_groups(DOCS, group_by="link", query=q, using="d", limit=60, group_size=2, with_lookup=w))
same("groups by example elsewhere", lambda c: c.query_points_groups(DOCS, group_by="part", query=3, using="d", limit=5, group_size=3, lookup_from=look(SIDE, "d"), with_lookup=SIDE))


def batch(c, bad):
    good = m.QueryRequest(query=[0.5] * DIM, using="d", limit=2)
    if G:
        from qdrant_client import grpc as g
        from qdrant_client.conversions.conversion import RestToGrpc as conv
        r = c.grpc_points.QueryBatch(g.QueryBatchPoints(collection_name=DOCS, on_error=g.BatchErrorMode.FailQuery,
            query_points=[conv.convert_query_request(x, DOCS) for x in (good, bad, good)]))
        return [([p.id.num or p.id.uuid for p in x.result], x.error.code if x.HasField("error") else None, x.error.point_id.num) for x in r.result]
    url = sys.argv[1 if c is A else 2]
    body = {"on_error": "fail_query", "searches": [json.loads(x.model_dump_json(exclude_none=True, by_alias=True)) for x in (good, bad, good)]}
    r = urllib.request.Request(f"{url}/collections/{DOCS}/points/query/batch", method="POST", data=json.dumps(body).encode(), headers={"content-type": "application/json", **({} if c is A else {"api-key": os.environ.get("GRAURI_API_KEY", "")})})
    try:
        answer = json.loads(urllib.request.urlopen(r).read())["result"]
    except urllib.error.HTTPError as e:
        return {"error": e.code}
    return [([p["id"] for p in x["points"]], *((x["error"]["code"], x["error"].get("point_id")) if "error" in x else ())) for x in answer]


for name, q in {"fine": dict(query=vec(), using="d"), "point": dict(query=9999, using="d"), "vector": dict(query=13, using="e"), "size": dict(query=[1.0], using="d"), "name": dict(query=vec(), using="zz"),
                "negative only": dict(query=reco(negative=[1]), using="d"), "text": dict(query=m.TextQuery(text="x"), using="part"), "lookup": dict(query=1, using="d", lookup_from=look("nope")),
                "lookup point": dict(query=9999, using="d", lookup_from=look(SIDE)), "deep": dict(prefetch=P(query=9999, using="d"), query=vec(), using="d"), "kind": dict(query=vec(), using="s"),
                "formula": dict(prefetch=P(query=vec(), using="d"), query=m.FormulaQuery(formula=m.LnExpression(ln=-1.0)))}.items():
    same("batch error " + name, lambda c: batch(c, m.QueryRequest(**q)))

for u in ("d", "e", "man", "s", "raw"):
    f = F(must=[fc("n", range=m.Range(lt=35))])
    key = lambda p: (str(p.a), -round(p.score, 3), str(p.b))
    same(f"matrix pairs {u}", lambda c: [plain(p) for p in sorted(c.search_matrix_pairs(DOCS, query_filter=f, limit=4, sample=60, using=u).pairs, key=key)])
    same(f"matrix offsets {u}", lambda c: (lambda o: (o.ids, o.offsets_row, [round(x, 2) for x in o.scores]))(c.search_matrix_offsets(DOCS, query_filter=f, limit=4, sample=60, using=u)))
    if u in ("d", "e", "man"):
        for k in range(3):
            fb = m.RelevanceFeedbackQuery(relevance_feedback=m.RelevanceFeedbackInput(target=vec() if k else 2 + 1, strategy=m.NaiveFeedbackStrategy(naive=m.NaiveFeedbackStrategyParams(a=0.7, b=0.5 * k, c=0.3)),
                feedback=[m.FeedbackItem(example=1, score=0.9), m.FeedbackItem(example=vec(), score=0.2), m.FeedbackItem(example=6, score=0.5), m.FeedbackItem(example=9, score=0.5)][:4 - k]))
            same(f"feedback {u} {k}", lambda c: c.query_points(DOCS, query=fb, using=u, limit=15))
one = F(must=[m.HasIdCondition(has_id=[1])])
same("matrix of one", lambda c: (c.search_matrix_pairs(DOCS, query_filter=one, using="d"), c.search_matrix_offsets(DOCS, query_filter=one, using="d")))
same("matrix unknown name", lambda c: c.search_matrix_pairs(DOCS, using="zz"))
got = B.search_matrix_pairs(DOCS, sample=20, limit=3, using="d").pairs
assert len({p.a for p in got}) == 20 and len(got) == 60 and all(p.a != p.b for p in got), "sampled matrix"

NAMES = """getUserName GetUserName get_user_name MAX_BUFFER_SIZE __init__ _private HTTPServer XMLHttpRequest getHTTPResponseCode IOError ASet iOS getURLs parseURLsFrom URLs TCPsocket
Int32Array UTF8String base64Encode utf8 x86_64 k8s 1_000_000 0xFF00 3DPoint ÜberCafé значениеПоУмолчанию 数据Model _ a_3DPoint foo_12_bar fooBar_bazQux test_getUserName HashMap::new
self.value->next arr[i] user@example.com C++ vec3f PDFs IDsAndURLs getX aB A Ab AbC ABC aBC x1Y2 éCole""".split()
for c in (A, B):
    c.create_collection(CODE, vectors_config={"x": m.VectorParams(size=2, distance=D.DOT)})
    for f, k in (("code", {}), ("case", {"lowercase": False}), ("phrase", {"phrase_matching": True}), ("short", {"min_token_len": 3, "max_token_len": 8})):
        c.create_payload_index(CODE, f, field_schema=m.TextIndexParams(type="text", tokenizer="code", scoring=m.TextScoringParams(type="bm25") if hasattr(m, "TextScoringParams") else True, **k), wait=True)
    for f, k in (("fold", {}), ("foldstem", {"stemmer": m.SnowballParams(type="snowball", language="romanian"), "stopwords": "romanian"}), ("foldcase", {"lowercase": False}), ("plain", {"ascii_folding": False})):
        c.create_payload_index(CODE, f, field_schema=m.TextIndexParams(type="text", tokenizer="word", scoring=m.TextScoringParams(type="bm25") if hasattr(m, "TextScoringParams") else True, **{"ascii_folding": True, **k}), wait=True)
LINES = ["mașină roșie", "Mașina este în parcare și merge", "STRASSE straße", "Œuvre complète", "ţară țară", "naïve café", "Übergröße", "ﬁle №5 ②", "și în să", "机器人 Łódź", "e\u0301cole"]
codes = [m.PointStruct(id=i, vector={}, payload={**{f: " ".join([n, NAMES[(i * 7 + 3) % len(NAMES)]]) for f in ("code", "case", "phrase", "short")}, **{f: LINES[i % len(LINES)] for f in ("fold", "foldstem", "foldcase", "plain")}}) for i, n in enumerate(NAMES)]
same("upsert code", lambda c: c.upsert(CODE, codes, wait=True))
for q in NAMES + ["user name", "getusername", "username", "get user", "Buffer size", "http", "server", "urls", "URL s", "testget", "x8664", "8664", "Name get"]:
    for f in ("code", "case", "short"):
        same(f"code {f} match {q}", lambda c: [r.id for r in c.scroll(CODE, scroll_filter=F(must=[fc(f, match=m.MatchText(text=q))]), limit=99)[0]])
        same(f"code {f} score {q}", lambda c: c.query_points(CODE, query=m.TextQuery(text=q), using=f, limit=99, with_payload=False))
    same(f"code phrase {q}", lambda c: [r.id for r in c.scroll(CODE, scroll_filter=F(must=[fc("phrase", match=m.MatchPhrase(phrase=q))]), limit=99)[0]])
for q in ("masina", "mașină", "MAȘINĂ", "strasse", "Straße", "oeuvre", "tara", "țara", "cafe", "ubergrosse", "file", "no5", "2", "si", "și", "lodz", "Lodz", "école", "ecole", "masini", "parcari"):
    for f in ("fold", "foldstem", "foldcase", "plain"):
        same(f"accents {f} {q}", lambda c: [r.id for r in c.scroll(CODE, scroll_filter=F(must=[fc(f, match=m.MatchText(text=q))]), limit=99)[0]])
        same(f"accents score {f} {q}", lambda c: c.query_points(CODE, query=m.TextQuery(text=q), using=f, limit=99, with_payload=False))

ms = lambda d: m.VectorParams(size=6, distance=d, multivector_config=m.MultiVectorConfig(comparator=m.MultiVectorComparator.MAX_SIM))
same("create multi", lambda c: c.create_collection(MULTI, vectors_config={"euclid": ms(D.EUCLID), "manhattan": ms(D.MANHATTAN), "cosine": ms(D.COSINE)}))
many = [m.PointStruct(id=i, vector={n: [vec(6) for _ in range(R.randint(1, 5))] for n in ("euclid", "manhattan", "cosine")}) for i in range(150)]
same("upsert multi", lambda c: c.upsert(MULTI, many, wait=True))
for u in ("euclid", "manhattan", "cosine"):
    for k in range(3):
        q = [vec(6) for _ in range(3)]
        same(f"multi {u} {k}", lambda c: c.query_points(MULTI, query=q, using=u, limit=15))
        limit = A.query_points(MULTI, query=q, using=u, limit=9).points[6].score * (0.9999 if u == "cosine" else 1.0001)
        same(f"multi threshold {u} {k}", lambda c: c.query_points(MULTI, query=q, using=u, limit=15, score_threshold=limit))
        for s in ("best_score", "sum_scores"):
            same(f"multi {s} {u} {k}", lambda c: c.query_points(MULTI, query=reco(s, positive=[1, q], negative=[2]), using=u, limit=15))
        same(f"multi context {u} {k}", lambda c: [round(p.score, 3) for p in c.query_points(MULTI, query=m.ContextQuery(context=[m.ContextPair(positive=3, negative=q)]), using=u, limit=15).points])
    same(f"multi matrix {u}", lambda c: [round(p.score, 2) for p in sorted(c.search_matrix_pairs(MULTI, query_filter=F(must=[m.HasIdCondition(has_id=list(range(9)))]), limit=3, sample=50, using=u).pairs, key=lambda p: (p.a, -round(p.score, 3)))])

Dn, Sp = m.DenseVectorNameConfig, m.SparseVectorNameConfig
dense = lambda **k: Dn(dense=m.DenseVectorConfig(**{"size": 4, "distance": D.COSINE, **k}))
state = lambda c: (lambda p: (p.vectors, p.sparse_vectors))(c.get_collection(ONE).config.params)
add = lambda n, v: lambda c: c.create_vector_name(ONE, vector_name=n, vector_name_config=v, wait=True)
drop = lambda n: lambda c: c.delete_vector_name(ONE, vector_name=n, wait=True)
same("create one", lambda c: c.create_collection(ONE, vectors_config=m.VectorParams(size=4, distance=D.DOT)))
firsts = [m.PointStruct(id=i, vector=vec(4), payload={"n": i}) for i in range(60)]
same("upsert one", lambda c: c.upsert(ONE, firsts, wait=True))
SP = Sp(sparse=m.SparseVectorConfig(modifier=m.Modifier.IDF)) if "modifier" in getattr(m.SparseVectorConfig, "model_fields", {}) else None
for name, f in (("add new", add("new", dense())), ("add again", add("new", dense())), ("other size", add("new", dense(size=5))), ("other type", add("new", dense(datatype="float32"))),
                ("multi", add("many", dense(distance=D.EUCLID, multivector_config=m.MultiVectorConfig(comparator=m.MultiVectorComparator.MAX_SIM)))), ("remove unknown", drop("never"))):
    same("vector name: " + name, f)
    same("vector names after " + name, state)
if SP:
    same("add sparse", add("sp", SP)); same("add sparse again", add("sp", SP)); same("sparse as dense", add("sp", dense())); same("state sparse", state)
same("nothing there yet", lambda c: (c.query_points(ONE, query=[1.0, 0, 0, 0], using="new"), c.count(ONE, count_filter=F(must=[m.HasVectorCondition(has_vector="new")]))))
later = [m.PointVectors(id=i, vector={"new": vec(4), "many": [vec(4), vec(4)]}) for i in range(0, 60, 2)]
same("fill", lambda c: c.update_vectors(ONE, later, wait=True))
qn = vec(4)
for step, f in (("filled", None), ("removed", drop("new")), ("added again", add("new", dense(distance=D.EUCLID, size=3))), ("filled again", lambda c: c.update_vectors(ONE, [m.PointVectors(id=5, vector={"new": [1.0, 2, 3]})], wait=True))):
    if f:
        same(step, f)
    same(f"points when {step}", lambda c: c.scroll(ONE, limit=99, with_vectors=True))
    same(f"search old when {step}", lambda c: c.query_points(ONE, query=qn, using="", limit=9))
    same(f"search new when {step}", lambda c: c.query_points(ONE, query=qn[:4 if step == "filled" else 3], using="new", limit=9))
    same(f"names when {step}", state)
same("no such collection", lambda c: c.create_vector_name("nope", vector_name="x", vector_name_config=dense()))
# Data types: rounding, what is returned, and the scores.
for kind in ("uint8", "float16"):
    for d in (D.COSINE, D.EUCLID, D.DOT, D.MANHATTAN):
        what = f"{kind} {d.value}"
        same("create " + what, lambda c: (c.delete_collection(TYPES), c.create_collection(TYPES, vectors_config={"v": m.VectorParams(size=8, distance=d, datatype=kind),
            "m": m.VectorParams(size=4, distance=d, datatype=kind, multivector_config=m.MultiVectorConfig(comparator=m.MultiVectorComparator.MAX_SIM))}))[1])
        number = (lambda: R.choice([R.randint(0, 255), R.uniform(0, 255), R.uniform(-40, 300)])) if kind == "uint8" else (lambda: R.gauss(0, 3))
        row = lambda n: [number() for _ in range(n)]
        some = [m.PointStruct(id=i, vector={"v": row(8), "m": [row(4) for _ in range(1 + i % 3)]}) for i in range(120)] + [m.PointStruct(id=500, vector={"v": [0.0] * 8, "m": [[1.0, 0, 0, 0]]})]
        same("upsert " + what, lambda c: c.upsert(TYPES, some, wait=True))
        same("stored " + what, lambda c: c.retrieve(TYPES, list(range(12)) + [500], with_vectors=True))
        for k in range(4):
            q, qs = row(8), [row(4) for _ in range(2)]
            same(f"search {what} {k}", lambda c: c.query_points(TYPES, query=q, using="v", limit=20))
            same(f"search multi {what} {k}", lambda c: c.query_points(TYPES, query=qs, using="m", limit=20))
            same(f"search by id {what} {k}", lambda c: c.query_points(TYPES, query=k, using="v", limit=20))
        same("recommend " + what, lambda c: c.query_points(TYPES, query=reco(positive=[1, 2], negative=[3]), using="v", limit=12))
        same("best " + what, lambda c: c.query_points(TYPES, query=reco("best_score", positive=[1, 2], negative=[3]), using="v", limit=12))
    same("setting " + kind, lambda c: c.get_collection(TYPES).config.params.vectors)
same("turbo sizes", lambda c: (c.delete_collection(TYPES), c.create_collection(TYPES, vectors_config=m.VectorParams(size=8, distance=D.DOT)))[1])
same("fill", lambda c: c.upsert(TYPES, [m.PointStruct(id=i, vector=[float(i % 7 - 3 + k + i * 0.03) for k in range(8)]) for i in range(50)], wait=True))
exact = m.SearchParams(exact=True)
for name, q in (("binary", m.BinaryQuantization(binary=m.BinaryQuantizationConfig())), ("product", m.ProductQuantization(product=m.ProductQuantizationConfig(compression="x16"))), ("scalar", m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(type="int8"))), ("off", m.Disabled.DISABLED)):
    same("change to " + name, lambda c: c.update_collection(TYPES, quantization_config=q))
    same("search after " + name, lambda c: c.query_points(TYPES, query=[1.0, 2, 3, 4, 5, 6, 7, 8], limit=5, search_params=exact))
same("change one vector", lambda c: c.update_collection(TYPES, vectors_config={"": m.VectorParamsDiff(hnsw_config=m.HnswConfigDiff(m=24), quantization_config=m.BinaryQuantization(binary=m.BinaryQuantizationConfig()))}))
same("setting of one vector", lambda c: (lambda v: (v.size, v.hnsw_config.m))(c.get_collection(TYPES).config.params.vectors))
same("change unknown vector", lambda c: c.update_collection(TYPES, vectors_config={"nope": m.VectorParamsDiff(on_disk=True)}))
for c in (A, B):
    for n in (DOCS, SIDE, ONE, CODE, MULTI, TYPES):
        c.delete_collection(n)
finish(mistakes=44, hollow=145)
