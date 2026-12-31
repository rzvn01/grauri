//! Read requests: search, hybrid queries, scrolling, groups and facets.
use crate::collection::{average, prepare, Inner, SearchParams, Total};
use crate::db::{Collection, Db};
use crate::explain::Mode;
use crate::filter::{parse_date, Filter};
use crate::formula::Expr;
use crate::limits::{at_most, borrow, spend, weight, Held, HIT, POINT};
use crate::packed::View;
pub use crate::parts::Scored;
use crate::parts::{Blend, Candidates, Key, Order, Parts, Pending, Scope, Search, What, SCORED, TOGETHER};
use crate::text;
use crate::types::{ApiError, ApiResult, Fault, PointId, Vector};
use crate::wire::Wire;
use serde_json::{json, Map, Value};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

/// A whole number in a request, or `default` if it is not there.
pub fn count_of(v: &Value, key: &str, default: usize) -> ApiResult<usize> {
    match &v[key] {
        Value::Null => Ok(default),
        x => {
            x.as_u64().map(|x| x as usize).ok_or_else(|| bad(format!("`{key}` must be an unsigned integer")))
        }
    }
}

fn no(v: &Value, keys: &[&str]) -> ApiResult<()> {
    match keys.iter().find(|k| v.get(**k).is_some_and(|x| !x.is_null())) {
        Some(k) => Err(bad(format!("`{k}` is not supported"))),
        None => Ok(()),
    }
}

/// Decides which payload keys and vectors a response contains.
pub struct Shape {
    payload: Value,
    vector: Value,
}

impl Wire for Shape {
    fn put(&self, out: &mut Vec<u8>) {
        self.payload.put(out);
        self.vector.put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Shape> {
        Some(Shape { payload: Wire::read(b)?, vector: Wire::read(b)? })
    }
}

impl Shape {
    /// Reads what a request wants to see of each point.
    pub fn new(v: &Value, payload_default: bool) -> Shape {
        let pick = |a: &str, b: &str| v.get(a).or(v.get(b)).cloned().unwrap_or(Value::Null);
        let mut payload = match pick("with_payload", "with_payload") {
            Value::Null => json!(payload_default),
            p => p,
        };
        let mut vector = pick("with_vector", "with_vectors");
        // The lists are gone through for every point.
        let once = |v: &mut Value| {
            let mut seen = HashSet::new();
            if let Some(a) = v.as_array_mut() {
                a.retain(|x| x.as_str().is_some_and(|s| seen.insert(s.to_string())));
            }
        };
        once(&mut vector);
        once(&mut payload);
        payload.as_object_mut().into_iter().flatten().for_each(|(_, v)| once(v));
        Shape { payload, vector }
    }

    /// To be called before the points are put together, so that payloads in files are fetched
    /// side by side.
    pub fn expect(&self, inner: &Inner, slots: impl Iterator<Item = u32>) {
        if self.payload != json!(false) {
            inner.expect(slots);
        }
    }

    /// A point as the request wants to see it.
    pub fn point(&self, inner: &Inner, slot: u32) -> Map<String, Value> {
        let mut out = Map::new();
        out.insert("id".into(), inner.id(slot).json());
        let raw = std::cell::LazyCell::new(|| inner.raw(slot));
        let keys = |v: &Value| -> Vec<String> {
            crate::limits::tick(v.as_array().map_or(0, Vec::len));
            v.as_array().into_iter().flatten().filter_map(|x| Some(x.as_str()?.to_string())).collect()
        };
        let include = |keys: Vec<String>| {
            let mut out = Map::new();
            for k in keys {
                let found: Vec<Value> = raw.view().at(&k).into_iter().map(View::value).collect();
                if let Some(v) = found.first() {
                    // Many spellings can mean the same value.
                    spend(found.iter().map(weight).sum());
                    let v = if k.contains("[]") { json!(found) } else { (*v).clone() };
                    let parts: Vec<&str> = k.split('.').map(|x| x.trim_end_matches("[]")).collect();
                    let mut now = &mut out;
                    for part in &parts[..parts.len() - 1] {
                        let next = now.entry(*part).or_insert_with(|| json!({}));
                        if !next.is_object() {
                            // An earlier key took the whole list or value.
                            *next = json!({});
                        }
                        now = next.as_object_mut().expect("just made an object");
                    }
                    now.insert(parts[parts.len() - 1].to_string(), v);
                }
            }
            out
        };
        let payload = match &self.payload {
            Value::Bool(false) => None,
            Value::Array(_) => Some(include(keys(&self.payload))),
            Value::Object(o) if o.contains_key("include") => Some(include(keys(&o["include"]))),
            Value::Object(o) if o.contains_key("exclude") => {
                let mut left = raw.view().map();
                keys(&o["exclude"]).iter().for_each(|k| crate::db::remove_at(&mut left, k));
                Some(left)
            }
            _ => Some(raw.view().map()),
        };
        spend(POINT);
        if let Some(p) = payload {
            spend(p.iter().map(|(k, v)| 64 + k.len() + weight(v)).sum());
            out.insert("payload".into(), Value::Object(p));
        }
        let mut vectors = match &self.vector {
            Value::Bool(true) => inner.vectors(slot),
            Value::Array(_) => keys(&self.vector)
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .filter_map(|n| Some((n.clone(), inner.vector(slot, &n)?)))
                .collect(),
            Value::String(n) => inner.vector(slot, n).map(|v| (n.clone(), v)).into_iter().collect(),
            _ => return out,
        };
        // Every number takes 32 bytes as JSON.
        vectors.iter().for_each(|(_, v)| spend(8 * v.weight()));
        let v = if vectors.len() == 1 && vectors[0].0.is_empty() {
            vectors.remove(0).1.json()
        } else {
            Value::Object(vectors.into_iter().map(|(n, v)| (n, v.json())).collect())
        };
        out.insert("vector".into(), v);
        out
    }

    /// None for points that are gone.
    fn scored(&self, parts: &Parts, hits: &[(Key, f32)]) -> Vec<Option<Value>> {
        let one = |(p, (_, score)): (Option<Map<String, Value>>, &(Key, f32))| {
            let mut p = p?;
            p.insert("version".into(), json!(0));
            p.insert("score".into(), json!(score));
            Some(Value::Object(p))
        };
        let mut out = Vec::new();
        for some in hits.chunks(TOGETHER) {
            let keys: Vec<Key> = some.iter().map(|h| h.0).collect();
            out.extend(parts.points(&keys, self).into_iter().zip(some).map(one));
        }
        out
    }
}

/// Calls `f` for every vector or point id in a query.
fn each_example(query: &mut Value, f: &mut dyn FnMut(&mut Value) -> ApiResult<()>) -> ApiResult<()> {
    if query.is_u64() || query.is_string() {
        return f(query);
    }
    fn sides<'a>(v: &'a mut Value, all: &mut Vec<&'a mut Value>) {
        let pairs = match v {
            Value::Array(list) => list.iter_mut().collect(),
            one => vec![one],
        };
        let sides = pairs.into_iter().filter_map(Value::as_object_mut).flatten();
        all.extend(sides.filter(|(k, _)| matches!(k.as_str(), "positive" | "negative")).map(|(_, v)| v));
    }
    let Some(o) = query.as_object_mut() else { return Ok(()) };
    let mut all: Vec<&mut Value> = Vec::new();
    for (kind, v) in o {
        match kind.as_str() {
            "nearest" => all.push(v),
            "context" => sides(v, &mut all),
            "recommend" => {
                let lists = v.as_object_mut().into_iter().flatten().filter_map(|(_, v)| v.as_array_mut());
                all.extend(lists.flatten());
            }
            "discover" | "relevance_feedback" => {
                for (k, v) in v.as_object_mut().into_iter().flatten() {
                    match k.as_str() {
                        "target" => all.push(v),
                        "context" => sides(v, &mut all),
                        "feedback" => {
                            let list = v.as_array_mut().into_iter().flatten();
                            all.extend(list.filter_map(|x| x.get_mut("example")));
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    all.into_iter().filter(|v| v.is_u64() || v.is_string()).try_for_each(f)
}

fn is_id(v: &Value) -> bool {
    v.is_u64() || v.is_string()
}

/// The points that serve as examples anywhere in a request. No level returns them.
pub struct Named {
    pub ids: HashSet<PointId>,
    _held: Option<Held>,
}

impl Named {
    /// Reads the points that a query names, everywhere in it.
    pub fn new(body: &Value) -> ApiResult<Named> {
        fn find(body: &Value, out: &mut HashSet<PointId>) -> ApiResult<()> {
            let q = &body["query"];
            // Plain vectors, the usual case, name no points.
            if !q.is_array() && !q["nearest"].is_array() {
                each_example(&mut q.clone(), &mut |v| {
                    out.extend(PointId::parse(v).ok());
                    Ok(())
                })?;
            }
            parts_of(body).into_iter().try_for_each(|p| find(p, out))
        }
        let mut ids = HashSet::new();
        find(body, &mut ids)?;
        let _held = borrow(ids.capacity() * std::mem::size_of::<PointId>());
        Ok(Named { ids, _held })
    }
}

/// Replaces the ids of points in other collections by their vectors. This comes
/// first, so that a request never holds two collections at once.
pub fn look_up<'a>(db: &Db, own: &str, body: &'a Value) -> ApiResult<Cow<'a, Value>> {
    fn wanted(body: &Value) -> bool {
        let parts = &body["prefetch"];
        !body["lookup_from"].is_null()
            || parts.as_array().map_or_else(|| parts.is_object() && wanted(parts), |a| a.iter().any(wanted))
    }
    fn fetch(db: &Db, own: &str, body: &mut Value) -> ApiResult<()> {
        match body.get_mut("prefetch") {
            Some(Value::Array(parts)) => parts.iter_mut().try_for_each(|p| fetch(db, own, p))?,
            Some(part @ Value::Object(_)) => fetch(db, own, part)?,
            _ => {}
        }
        let from = body["lookup_from"].clone();
        if from.is_null() {
            return Ok(());
        }
        no(&from, &["shard_key"])?;
        let name = from["collection"].as_str().ok_or_else(|| bad("`lookup_from` needs a `collection`"))?;
        if name == own {
            return Ok(());
        }
        let using = from["vector"].as_str().or(body["using"].as_str()).unwrap_or("").to_string();
        let other = db.get(name)?;
        body["lookup_from"] = Value::Null;
        let mut ids = Vec::new();
        // The mistakes of the points before this one come first.
        let mut wrong = each_example(&mut body["query"], &mut |v| {
            ids.push(PointId::parse(v)?);
            Ok(())
        })
        .err();
        let parts = other.read();
        let mut left = ids.chunks(parts.piece(&using));
        let mut now = Vec::new().into_iter();
        each_example(&mut body["query"], &mut |v| {
            if now.len() == 0 {
                let Some(some) = left.next() else {
                    return Err(wrong.take().expect("only a mistake ends the list early"));
                };
                let found = parts.examples(some, &using);
                now = some.iter().zip(found).collect::<Vec<_>>().into_iter();
            }
            let (id, found) = now.next().expect("a piece is never empty");
            let found = parts.example(*id, &using, found)?;
            spend(8 * found.weight());
            *v = found.json();
            Ok(())
        })
    }
    if !wanted(body) {
        return Ok(Cow::Borrowed(body));
    }
    let mut out = body.clone();
    fetch(db, own, &mut out)?;
    Ok(Cow::Owned(out))
}

pub struct Request<'a> {
    pub parts: &'a Parts<'a>,
    pub body: &'a Value,
    pub using: String,
    /// Filters of this level and all levels above.
    pub filters: Vec<&'a Filter>,
    /// Points named as examples at any level.
    pub named: &'a Named,
    pub mode: Mode<'a>,
    /// So many of the first results are not needed. Only for queries that compare nothing, see
    /// `compares`.
    pub skip: usize,
}

/// The searches in `prefetch`.
pub fn parts_of(body: &Value) -> Vec<&Value> {
    match body.get("prefetch") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => a.iter().collect(),
        Some(one) => vec![one],
    }
}

fn order_of(spec: &Value) -> ApiResult<Order<'_>> {
    let key = spec.as_str().or(spec["key"].as_str()).ok_or_else(|| bad("order_by needs a key"))?;
    let from = match &spec["start_from"] {
        Value::Null => None,
        v => Some(v.as_f64().or_else(|| parse_date(v.as_str()?)).ok_or_else(|| bad("invalid `start_from`"))?),
    };
    Ok(Order { key, desc: spec["direction"].as_str() == Some("desc"), from })
}

fn fuse_rrf(lists: &[Scored], k: f32, weights: &[f32]) -> Scored {
    let mut sum: HashMap<Key, f32> = HashMap::new();
    for (i, l) in lists.iter().enumerate() {
        let w = weights.get(i).copied().unwrap_or(1.0);
        for (rank, (s, _)) in l.iter().enumerate() {
            *sum.entry(*s).or_default() += 1.0 / ((rank as f32 + 1.0) / w + k - 1.0);
        }
    }
    sum.into_iter().collect()
}

fn fuse_dbsf(lists: &[Scored], weights: &[f32]) -> Scored {
    let mut sum: HashMap<Key, f32> = HashMap::new();
    for (i, l) in lists.iter().enumerate() {
        let w = weights.get(i).copied().unwrap_or(1.0);
        let n = l.len() as f64;
        let mean = l.iter().map(|x| x.1 as f64).sum::<f64>() / n;
        let var = l.iter().map(|x| (x.1 as f64 - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let (low, high) = (mean - 3.0 * var.sqrt(), mean + 3.0 * var.sqrt());
        for (s, x) in l {
            let v = if l.len() < 2 || high == low { 0.5 } else { (*x as f64 - low) / (high - low) };
            *sum.entry(*s).or_default() += v as f32 * w;
        }
    }
    sum.into_iter().collect()
}

/// Reads the settings of a search.
pub fn search_params(v: &Value) -> ApiResult<SearchParams> {
    let p = &v["params"];
    Ok(SearchParams {
        idf: !p["idf"].is_null(),
        slots: 0,
        complete: false,
        exact: p["exact"].as_bool().unwrap_or(false),
        ef: match count_of(p, "hnsw_ef", 0)? {
            0 => None,
            n => Some(n.min(10_000)),
        },
        raw_codes: p["quantization"]["rescore"] == json!(false),
        oversampling: p["quantization"]["oversampling"].as_f64(),
    })
}

/// How many points `mmr` chooses from.
pub fn pool_of(mmr: &Value, take: usize) -> ApiResult<usize> {
    Ok(count_of(mmr, "candidates_limit", take)?.clamp(take, take.max(16_384)))
}

/// Puts the results of several searches together, by their places or by their scores.
fn fuse(o: &Map<String, Value>, lists: &[Scored]) -> ApiResult<Scored> {
    if lists.is_empty() {
        return Err(bad("fusion needs at least one prefetch"));
    }
    let kind = if o.contains_key("dbsf") { Some("dbsf") } else { o.get("fusion").and_then(Value::as_str) };
    Ok(match kind {
        Some("dbsf") => {
            let w = o.get("dbsf").map(|r| &r["weights"]).and_then(Value::as_array);
            let w: Vec<f32> = w.into_iter().flatten().filter_map(|x| Some(x.as_f64()? as f32)).collect();
            fuse_dbsf(lists, &w)
        }
        Some("rrf") | None => {
            let k = o.get("rrf").and_then(|r| r["k"].as_f64()).unwrap_or(2.0) as f32;
            let w = o.get("rrf").map(|r| &r["weights"]).and_then(Value::as_array);
            let w: Vec<f32> = w.into_iter().flatten().filter_map(|x| Some(x.as_f64()? as f32)).collect();
            fuse_rrf(lists, k, &w)
        }
        Some(f) => return Err(bad(format!("fusion `{f}` is not supported"))),
    })
}

/// What a recommendation comes to.
enum Recommended {
    Found(Scored),
    /// The average of the examples, to search for.
    Near(Vector),
}

impl<'a> Request<'a> {
    /// Calls `f` with the vectors of examples: given ones, or those of points. Only a few are
    /// fetched at a time, and the first mistake ends it.
    fn each_vector(&self, all: &[&Value], mut f: impl FnMut(Vector) -> ApiResult<()>) -> ApiResult<()> {
        let (parts, using) = (self.parts, &self.using);
        let from = self.body["lookup_from"]["vector"].as_str().unwrap_or(using);
        for some in all.chunks(parts.piece(from)) {
            let (mut ids, mut wrong) = (Vec::new(), None);
            for v in some.iter().filter(|v| is_id(v)) {
                match PointId::parse(v) {
                    Ok(id) => ids.push(id),
                    Err(e) => {
                        wrong = Some(e);
                        break;
                    }
                }
            }
            let mut found = ids.iter().zip(parts.examples(&ids, from));
            for v in some {
                let q = if is_id(v) {
                    let Some((id, v)) = found.next() else {
                        return Err(wrong.take().expect("only a mistake ends the list early"));
                    };
                    parts.example(*id, from, v)?
                } else if text::is_document(v) {
                    text::embed(v, true)?
                } else {
                    Vector::parse(v)?
                };
                f(parts.settings().fit(using, q)?)?;
            }
        }
        Ok(())
    }

    fn resolve(&self, v: &Value) -> ApiResult<Vector> {
        let mut out = None;
        self.each_vector(&[v], |v| {
            out = Some(v);
            Ok(())
        })?;
        Ok(out.expect("one example has one vector"))
    }

    fn examples(&self, all: &[&Value]) -> ApiResult<Vec<Vector>> {
        let mut out = Vec::new();
        self.each_vector(all, |v| {
            let mut v = [(self.using.clone(), v)];
            spend(v[0].1.weight());
            self.parts.settings().prepare(&mut v)?;
            let [(_, v)] = v;
            out.push(v);
            Ok(())
        })?;
        Ok(out)
    }

    fn search(&self, what: What, corpus: Option<&Filter>, scope: &Scope, take: usize) -> ApiResult<Scored> {
        let s = Search { using: &self.using, what };
        match self.mode {
            Mode::Watch(w) => w.look(self.parts, &s, corpus, scope).map(|()| Vec::new()),
            _ => self.parts.best(&s, corpus, scope, take),
        }
    }

    fn ranked(&self, examples: Vec<Vector>, take: usize, scope: &Scope, blend: Blend) -> ApiResult<Scored> {
        let mut hits = self.search(What::Examples(&examples, &blend), None, scope, take)?;
        if let Some(t) = self.body["score_threshold"].as_f64() {
            hits.retain(|h| h.1 >= t as f32);
        }
        Ok(hits)
    }

    /// Maximal marginal relevance: close to the query, far from earlier picks.
    fn diverse(&self, found: Scored, take: usize, diversity: f32) -> ApiResult<Scored> {
        let metric = self.parts.settings().distance(&self.using);
        let near_query = |score: f32| metric.map_or(score, |m| m.unscore(score));
        let group = self.parts.group(found.iter().map(|h| h.0).collect(), &self.using)?;
        let mut rest: Vec<(usize, f32)> = (0..found.len()).map(|i| (i, f32::NEG_INFINITY)).collect();
        let mut out: Scored = Vec::new();
        while out.len() < take && !rest.is_empty() {
            let value = |r: &(usize, f32)| {
                let near = if out.is_empty() { 0.0 } else { r.1 };
                (1.0 - diversity) * near_query(found[r.0].1) - diversity * near
            };
            let best = (0..rest.len()).reduce(|a, b| if value(&rest[b]) > value(&rest[a]) { b } else { a });
            let (hit, _) = rest.remove(best.expect("rest is not empty"));
            out.push(found[hit]);
            crate::limits::tick(rest.len());
            for r in &mut rest {
                r.1 = r.1.max(group.between(r.0, hit));
            }
        }
        Ok(out)
    }

    /// New scores for what the searches before have found.
    fn by_formula(
        &self,
        o: &Map<String, Value>,
        among: Option<&Candidates>,
        scope: &Scope,
    ) -> ApiResult<Scored> {
        let expr = Expr::parse(&o["formula"])?;
        let defaults =
            o.get("defaults").filter(|d| d.is_object()).cloned().unwrap_or_else(crate::formula::no_defaults);
        let Some(of) = among else { return Err(bad("a formula needs at least one prefetch")) };
        self.parts.formula((&expr, &o["formula"]), &defaults, scope, of)
    }

    /// Texts that contain the words, by BM25.
    fn by_words(&self, t: &Value, corpus: Option<&Filter>, scope: &Scope, take: usize) -> ApiResult<Scored> {
        let words = t.as_str().or(t["query"].as_str()).ok_or_else(|| bad("`text` needs a query"))?;
        let given = &t["scoring"]["bm25"];
        let number = |k: &str, default: f64| given[k].as_f64().unwrap_or(default) as f32;
        let (k, b) = (number("k", 1.2), number("b", 0.75));
        if !(k >= 0.0 && (0.0..=1.0).contains(&b)) {
            return Err(bad("`k` must not be negative and `b` must be between 0 and 1"));
        }
        self.search(What::Text { words, k, b }, corpus, scope, take)
    }

    /// Points like the good examples and unlike the bad ones.
    fn recommend(&self, r: &Value, scope: &Scope, take: usize) -> ApiResult<Recommended> {
        if let Some(kind @ ("best_score" | "sum_scores")) = r["strategy"].as_str() {
            let list = |k: &str| r[k].as_array().into_iter().flatten().collect::<Vec<_>>();
            let mut examples = self.examples(&list("positive"))?;
            let n = examples.len();
            examples.extend(self.examples(&list("negative"))?);
            if examples.is_empty() {
                return Err(bad("recommend needs at least one example"));
            }
            let blend = if kind == "best_score" { Blend::Best(n) } else { Blend::Sum(n) };
            return self.ranked(examples, take, scope, blend).map(Recommended::Found);
        }
        if !matches!(r["strategy"].as_str(), None | Some("average_vector")) {
            return Err(bad("unknown recommend strategy"));
        }
        let read = |k: &str| -> ApiResult<Total> {
            let mut sum = Total::default();
            let list: Vec<&Value> = r[k].as_array().into_iter().flatten().collect();
            self.each_vector(&list, |v| match v {
                // Example vectors are averaged as given, without normalising.
                Vector::Dense(v) => {
                    self.parts.settings().check_size(&self.using, &v)?;
                    sum.add(&v);
                    Ok(())
                }
                _ => Err(bad("this vector needs the recommend strategy `best_score` or `sum_scores`")),
            })?;
            Ok(sum)
        };
        let (positive, negative) = (read("positive")?, read("negative")?);
        if positive.is_empty() {
            return Err(Fault::unfit("recommend needs at least one positive example".into()));
        }
        Ok(Recommended::Near(Vector::Dense(average(positive, negative))))
    }

    /// Points on the right side of pairs of examples, near a target if there is one.
    fn discover(&self, o: &Map<String, Value>, scope: &Scope, take: usize) -> ApiResult<Scored> {
        let (target, pairs) = match o.get("discover") {
            Some(d) => (Some(&d["target"]), &d["context"]),
            None => (None, &o["context"]),
        };
        let pairs = pairs.as_array().map_or_else(|| vec![pairs], |a| a.iter().collect());
        let sides = pairs.into_iter().filter(|p| !p.is_null());
        let sides = sides.flat_map(|p| [&p["positive"], &p["negative"]]);
        let examples = self.examples(&target.into_iter().chain(sides).collect::<Vec<_>>())?;
        let blend = if target.is_none() { Blend::Context } else { Blend::Discover };
        self.ranked(examples, take, scope, blend)
    }

    /// Points near a target, moved by how good earlier results were.
    fn with_feedback(&self, f: &Value, scope: &Scope, take: usize) -> ApiResult<Scored> {
        let naive = &f["strategy"]["naive"];
        let number = |v: &Value| v.as_f64().map(|x| x as f32);
        let (Some(a), Some(b), Some(c)) = (number(&naive["a"]), number(&naive["b"]), number(&naive["c"]))
        else {
            return Err(bad("`strategy` needs `naive` with the numbers `a`, `b` and `c`"));
        };
        let given = f["feedback"].as_array().filter(|l| !l.is_empty());
        let given = given.ok_or_else(|| bad("`feedback` must not be empty"))?;
        if b < 0.0 {
            return Err(bad("`b` must not be negative"));
        }
        let mut examples = self.examples(&[&f["target"]])?;
        let mut scores = Vec::new();
        for x in given {
            examples.extend(self.examples(&[&x["example"]])?);
            scores.push(number(&x["score"]).ok_or_else(|| bad("every feedback needs a `score`"))?);
        }
        let mut pairs = Vec::new();
        for (i, better) in scores.iter().enumerate() {
            spend(24 * scores.len());
            let worse = scores.iter().enumerate().filter(|(_, x)| *x < better);
            pairs.extend(worse.map(|(j, x)| (i + 1, j + 1, (better - x).powf(b) * c)));
        }
        self.ranked(examples, take, scope, Blend::Feedback(a, pairs))
    }

    /// `take` results starting from the best one.
    pub fn run(&self, take: usize) -> ApiResult<Scored> {
        no(self.body, &["shard_key"])?;
        let (parts, named) = (self.parts, self.named);
        let own = Filter::parse(self.body.get("filter"))?;
        let mut filters = self.filters.clone();
        filters.extend(own.as_ref());
        let branches = parts_of(self.body);
        let mut lists = Vec::new();
        for body in &branches {
            let using = body["using"].as_str().unwrap_or("").to_string();
            let (limit, mode) = most(count_of(body, "limit", 10)?, HIT);
            let filters = filters.clone();
            let found = Request { parts, body, using, filters, named, mode, skip: 0 }.run(limit)?;
            // Kept until all of them are done, here and in the tables that are made of them.
            spend(300 + HIT * found.len());
            lists.push(found);
        }
        let mut mmr = None;
        let query = match &self.body["query"] {
            Value::Object(o) if o.contains_key("nearest") => {
                mmr = o.get("mmr").filter(|m| !m.is_null());
                &o["nearest"]
            }
            q => q,
        };
        // Fusion takes the lists as they are.
        let fuses = ["fusion", "rrf", "dbsf"].iter().any(|k| query.get(k).is_some());
        let with_scores = query.get("formula").is_some();
        let among = (!branches.is_empty() && !fuses).then(|| Candidates::new(&lists, with_scores));
        let all = (!filters.is_empty()).then_some(filters.as_slice());
        let scope = Scope { filters: all, without: &named.ids, among: among.as_ref().map(|c| &c.keys[..]) };
        let corpus = Filter::parse(self.body["params"]["idf"].get("corpus"))?;
        let corpus = corpus.as_ref();
        let mut params = search_params(self.body)?;
        params.complete = matches!(self.mode, Mode::Complete);
        let nearest = |q: &Vector| self.search(What::Nearest(q, params), corpus, &scope, take);
        let mut hits = match query {
            Value::Null => match lists.len() {
                0 => {
                    let found = parts.scan(None, all, self.skip, take);
                    let _held = borrow(found.len() * (std::mem::size_of::<Key>() + SCORED));
                    found.into_iter().map(|k| (k, 0.0)).collect()
                }
                _ => return Err(bad("a query is required to combine the results of `prefetch`")),
            },
            Value::Object(o) if fuses => fuse(o, &lists)?,
            Value::Object(o) if o.contains_key("order_by") => {
                let rows = parts.ordered(&order_of(&o["order_by"])?, &scope, true, take);
                return Ok(rows.into_iter().map(|r| (r.0, 0.0)).collect());
            }
            Value::Object(o) if o.contains_key("formula") => self.by_formula(o, among.as_ref(), &scope)?,
            Value::Object(o) if o.contains_key("text") && !text::is_document(query) => {
                self.by_words(&o["text"], corpus, &scope, take)?
            }
            Value::Object(o) if o.contains_key("sample") => {
                return Ok(parts.sample(all, self.skip, take).into_iter().map(|k| (k, 0.0)).collect());
            }
            Value::Object(o) if o.contains_key("recommend") => {
                match self.recommend(&o["recommend"], &scope, take)? {
                    Recommended::Found(hits) => return Ok(hits),
                    Recommended::Near(v) => nearest(&v)?,
                }
            }
            Value::Object(o) if o.contains_key("discover") || o.contains_key("context") => {
                return self.discover(o, &scope, take);
            }
            Value::Object(o) if o.contains_key("relevance_feedback") => {
                return self.with_feedback(&o["relevance_feedback"], &scope, take);
            }
            Value::Object(o) if !o.contains_key("indices") && !text::is_document(query) => {
                let kind = o.keys().next().cloned().unwrap_or_default();
                return Err(bad(format!("query type `{kind}` is not supported")));
            }
            q => {
                let q = self.resolve(q)?;
                match mmr {
                    None => nearest(&q)?,
                    Some(m) => {
                        let pool = pool_of(m, take)?;
                        let found = self.search(What::Nearest(&q, params), corpus, &scope, pool)?;
                        let diversity = m["diversity"].as_f64().unwrap_or(0.5) as f32;
                        if !(0.0..=1.0).contains(&diversity) {
                            return Err(bad("`diversity` must be between 0 and 1"));
                        }
                        self.diverse(found, take, diversity)?
                    }
                }
            }
        };
        let fused = ["fusion", "rrf", "dbsf", "formula", "text"].iter().any(|k| query.get(k).is_some())
            && !text::is_document(query);
        if fused {
            hits.sort_by(|a, b| parts.by_score(a, b));
        }
        // An explanation compares with it later.
        let threshold = self.body["score_threshold"].as_f64();
        if let Some(t) = threshold.filter(|_| !matches!(self.mode, Mode::Watch(_))) {
            let t = t as f32;
            let small =
                !fused && parts.settings().distance(&self.using).is_some_and(|d| d.smaller_is_better());
            hits.retain(|h| if small { h.1 <= t } else { h.1 >= t });
        }
        hits.truncate(take);
        Ok(hits)
    }
}

/// A limit that is cut to what can be answered. What it asked for still counts: a search for a
/// large part of all points compares all of them, so it misses none.
fn most<'a>(limit: usize, bytes: usize) -> (usize, Mode<'a>) {
    let cut = at_most(limit, bytes);
    (cut, if cut < limit { Mode::Complete } else { Mode::Normal })
}

/// Without a comparison, the points before the first result need not be collected.
fn compares(body: &Value) -> bool {
    match &body["query"] {
        Value::Null => !parts_of(body).is_empty(),
        Value::Object(o) => o.len() != 1 || !o.contains_key("sample"),
        _ => true,
    }
}

fn hits(parts: &Parts, body: &Value, (take, mode): (usize, Mode), skip: usize) -> ApiResult<Scored> {
    let named = &Named::new(body)?;
    let using = body["using"].as_str().unwrap_or("").to_string();
    Request { parts, body, using, filters: Vec::new(), named, mode, skip }.run(take)
}

/// Answers a query.
pub fn query(db: &Db, name: &str, body: &Value) -> ApiResult<Vec<Value>> {
    let c = db.get(name)?;
    let body = &*look_up(db, name, body)?;
    let _prepared = prepare(&c.parts, body, false)?;
    let parts = &c.read();
    let (limit, offset) = (count_of(body, "limit", 10)?, count_of(body, "offset", 0)?);
    let (most, mode) = most(limit, POINT);
    let (skip, first) = if compares(body) { (0, offset) } else { (offset, 0) };
    let found = hits(parts, body, (most.saturating_add(first), mode), skip)?;
    let _held = borrow(found.len() * SCORED);
    crate::recall::offer(&c, parts, body, limit.saturating_add(offset));
    let points = Shape::new(body, false).scored(parts, found.get(first..).unwrap_or(&[]));
    Ok(points.into_iter().flatten().collect())
}

/// Several queries. With `on_error` set to `fail_query`, one that refers to
/// something missing does not stop the others.
pub fn batch(db: &Db, name: &str, body: &Value) -> ApiResult<Value> {
    db.get(name)?;
    let alone = match body["on_error"].as_str() {
        None | Some("fail_batch") => false,
        Some("fail_query") => true,
        Some(x) => return Err(bad(format!("unknown value `{x}` for `on_error`"))),
    };
    let one = |b: &Value| match query(db, name, b) {
        Err(ApiError::Query(f)) if alone => {
            let mut error = json!({"code": f.code, "message": f.message});
            if let Some(id) = f.point {
                error["point_id"] = id.json();
            }
            Ok(json!({"points": [], "error": error}))
        }
        found => Ok(json!({"points": found?})),
    };
    let list = body["searches"].as_array().ok_or_else(|| bad("`searches` is required"))?;
    Ok(Value::Array(list.iter().map(one).collect::<ApiResult<_>>()?))
}

/// The nearest neighbours of a random sample within that sample.
pub fn matrix(db: &Db, name: &str, body: &Value, offsets: bool) -> ApiResult<Value> {
    no(body, &["shard_key"])?;
    let (sample, limit) = (count_of(body, "sample", 10)?, count_of(body, "limit", 3)?);
    // The work grows with the square of the sample.
    if !(2..=2000).contains(&sample) || limit < 1 {
        return Err(bad("`sample` must be from 2 to 2000, and `limit` at least 1"));
    }
    let using = body["using"].as_str().unwrap_or("");
    Filter::parse(body.get("filter"))?;
    let has = Filter::parse_condition(&json!({"has_vector": using}))?;
    let c = db.get(name)?;
    let _prepared = prepare(&c.parts, body, true)?;
    let filter = Filter::parse(body.get("filter"))?;
    let parts = c.read();
    if !parts.settings().has_vector_name(using) {
        return Err(bad(format!("Wrong input: Not existing vector name error: {using}")));
    }
    let filters: Vec<&Filter> = filter.iter().chain([&has]).collect();
    let mut points = parts.sample(Some(&filters), 0, sample);
    points.sort_unstable_by_key(|k| parts.id(*k));
    let group = parts.group(points.clone(), using)?;
    let mut rows = Vec::new();
    for i in 0..points.len() {
        let found = group.nearest(i, limit)?;
        // As JSON, with two ids and their names.
        spend(found.len() * if offsets { 120 } else { 400 });
        rows.extend(found.into_iter().map(|(other, score)| (i, other, score)));
    }
    let id = |i: usize| parts.id(points[i]).json();
    if !offsets {
        let pair = |(a, b, score): &(usize, usize, f32)| json!({"a": id(*a), "b": id(*b), "score": score});
        return Ok(json!({"pairs": rows.iter().map(pair).collect::<Vec<_>>()}));
    }
    // A single point has no neighbours, so it is not listed either.
    let ids: Vec<Value> = (0..points.len()).filter(|_| !rows.is_empty()).map(id).collect();
    Ok(json!({
        "offsets_row": rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        "offsets_col": rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        "scores": rows.iter().map(|r| r.2).collect::<Vec<_>>(), "ids": ids}))
}

/// Rewrites the older search request into a query.
pub fn from_search(body: &Value) -> ApiResult<Value> {
    let mut out = body.clone();
    let v = out["vector"].take();
    if v.is_null() {
        return Err(bad("`vector` is required"));
    }
    if v.get("name").is_some() {
        out["using"] = v["name"].clone();
        out["query"] = v["vector"].clone();
    } else {
        out["query"] = v;
    }
    Ok(out)
}

/// An older request for recommendations as a query.
pub fn from_recommend(body: &Value) -> Value {
    let mut out = body.clone();
    out["query"] = json!({"recommend": {
        "positive": body["positive"], "negative": body["negative"], "strategy": body["strategy"]}});
    if out["lookup_from"].is_object() && out["lookup_from"]["vector"].is_null() {
        out["lookup_from"]["vector"] = json!("");
    }
    out
}

/// Rewrites the older discover request into a query: with a `target` it looks near the target,
/// without one only the pairs of the context count.
pub fn from_discover(body: &Value) -> Value {
    let mut out = body.clone();
    out["query"] = match &body["target"] {
        Value::Null => json!({"context": body["context"]}),
        target => json!({"discover": {"target": target, "context": body["context"]}}),
    };
    if out["lookup_from"].is_object() && out["lookup_from"]["vector"].is_null() {
        out["lookup_from"]["vector"] = json!("");
    }
    out
}

/// Answers a query whose results are grouped by a payload field.
pub fn groups(db: &Db, name: &str, body: &Value) -> ApiResult<Value> {
    let c = db.get(name)?;
    let body = &*look_up(db, name, body)?;
    let lookup = &body["with_lookup"];
    let other = match lookup.as_str().or(lookup["collection"].as_str()) {
        Some(other) => Some(db.get(other)?),
        None if lookup.is_null() => None,
        None => return Err(bad("`with_lookup` needs a `collection`")),
    };
    let prepared = prepare(&c.parts, body, false)?;
    let mut out = grouped(&c.read(), body)?;
    drop(prepared);
    let Some(other) = other else { return Ok(out) };
    let shape = Shape::new(lookup, true);
    // Only the usual spelling of a UUID counts.
    let id = |g: &Value| PointId::parse(&g["id"]).ok().filter(|id| id.json() == g["id"]);
    let groups = out["groups"].as_array_mut().into_iter().flatten();
    let (ids, groups): (Vec<PointId>, Vec<&mut Value>) = groups.filter_map(|g| Some((id(g)?, g))).unzip();
    let parts = other.read();
    let (keys, groups): (Vec<Key>, Vec<&mut Value>) =
        parts.find(&ids).into_iter().zip(groups).filter_map(|(k, g)| Some((k?, g))).unzip();
    for (g, found) in groups.into_iter().zip(parts.points(&keys, &shape)) {
        if let Some(p) = found {
            g["lookup"] = Value::Object(p);
        }
    }
    Ok(out)
}

fn grouped(parts: &Parts, body: &Value) -> ApiResult<Value> {
    let key = body["group_by"].as_str().ok_or_else(|| bad("`group_by` is required"))?;
    let (limit, size) = (count_of(body, "limit", 10)?, count_of(body, "group_size", 3)?);
    let mut take = (limit * size * 4).clamp(64, 1 << 20);
    loop {
        let found = hits(parts, body, (take, Mode::Normal), 0)?;
        let _held = borrow(found.len() * SCORED);
        // Of the hits, the groups keep only their own.
        let mut size_of_groups = Pending::default();
        let mut order: Vec<Value> = Vec::new();
        let mut members: HashMap<String, Scored> = HashMap::new();
        parts.values(&found, key, |h, values| {
            for v in values {
                let id = v.to_string();
                if !members.contains_key(&id) {
                    if order.len() == limit {
                        continue;
                    }
                    order.push(v);
                }
                crate::limits::tick(1);
                let list = members.entry(id).or_default();
                // A point with the same value twice comes right after itself.
                if list.len() < size && list.last() != Some(h) {
                    list.push(*h);
                    size_of_groups.add(SCORED);
                }
            }
        });
        let full = order.len() == limit && members.values().all(|m| m.len() == size);
        if full || found.len() < take || take >= parts.count(None) {
            let shape = Shape::new(body, false);
            // All points in one go, then each group gets its own.
            let all: Scored = order.iter().flat_map(|v| &members[&v.to_string()]).copied().collect();
            let mut points = shape.scored(parts, &all).into_iter();
            let one = |v: &Value| {
                let own: Vec<_> = points.by_ref().take(members[&v.to_string()].len()).flatten().collect();
                json!({"id": v, "hits": own})
            };
            return Ok(json!({"groups": order.iter().map(one).collect::<Vec<_>>()}));
        }
        take = take.saturating_mul(4);
    }
}

/// Points page by page.
pub fn scroll(c: &Collection, body: &Value) -> ApiResult<Value> {
    let limit = count_of(body, "limit", 10)?;
    if limit == 0 {
        return Err(bad("limit must be at least 1"));
    }
    let limit = at_most(limit, POINT);
    let ordered = body.get("order_by").is_some_and(|o| !o.is_null());
    // Without an order, only as many payloads are read as needed.
    let _prepared = if ordered { Some(prepare(&c.parts, body, true)?) } else { None };
    let parts = c.read();
    let filter = Filter::parse(body.get("filter"))?;
    let shape = Shape::new(body, true);
    let one = filter.as_ref().map(|f| vec![f]);
    if ordered {
        let scope = Scope { filters: one.as_deref(), without: &HashSet::new(), among: None };
        let rows = parts.ordered(&order_of(&body["order_by"])?, &scope, false, limit);
        let (keys, values): (Vec<Key>, Vec<Value>) = rows.into_iter().unzip();
        let one = |(p, v): (Option<Map<String, Value>>, Value)| {
            let mut p = p?;
            p.insert("order_value".into(), v);
            Some(Value::Object(p))
        };
        let points: Vec<Value> =
            parts.points(&keys, &shape).into_iter().zip(values).filter_map(one).collect();
        return Ok(json!({"points": points, "next_page_offset": null}));
    }
    let from = match &body["offset"] {
        Value::Null => None,
        v => Some(PointId::parse(v)?),
    };
    let mut keys = parts.scan(from, one.as_deref(), 0, limit.saturating_add(1));
    let _held = borrow(keys.len() * std::mem::size_of::<Key>());
    let next = if keys.len() > limit { keys.pop() } else { None };
    let points: Vec<Value> = parts.points(&keys, &shape).into_iter().flatten().map(Value::Object).collect();
    Ok(json!({"points": points, "next_page_offset": next.map(|k| parts.id(k).json())}))
}

/// How many points pass a filter.
pub fn count(c: &Collection, body: &Value) -> ApiResult<Value> {
    let _prepared = prepare(&c.parts, body, true)?;
    let parts = c.read();
    let f = Filter::parse(body.get("filter"))?;
    Ok(json!({"count": parts.count(f.as_ref())}))
}

/// The values of a payload field with how many points have each.
pub fn facet(c: &Collection, body: &Value) -> ApiResult<Value> {
    let key = body["key"].as_str().ok_or_else(|| bad("`key` is required"))?;
    let _prepared = prepare(&c.parts, body, true)?;
    let f = Filter::parse(body.get("filter"))?;
    let mut rows: Vec<_> = c.read().facet(key, f.as_ref()).into_values().collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.1));
    rows.truncate(count_of(body, "limit", 10)?);
    let rows: Vec<_> = rows.into_iter().map(|(v, n)| json!({"value": v, "count": n})).collect();
    Ok(json!({"hits": rows}))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A search for so many points compared all of them before its limit was cut.
    #[test]
    fn a_cut_limit_means_a_complete_search() {
        let ask = |limit: usize| {
            let run = || {
                let (cut, mode) = most(limit, POINT);
                Ok((cut, matches!(mode, Mode::Complete)))
            };
            crate::limits::run(true, run).0.unwrap()
        };
        assert_eq!(ask(1000), (1000, false));
        let (cut, complete) = ask(1_000_000_000);
        assert!(complete && cut < 1_000_000);
        // Whoever is not limited gets what was asked for.
        assert_eq!(most(1_000_000_000, POINT).0, 1_000_000_000);
    }
}
