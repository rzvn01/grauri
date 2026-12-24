//! Read requests: search, hybrid queries, scrolling, groups and facets.
use crate::collection::{average, each_passing, prepare, Allowed, Inner, SearchParams};
use crate::db::Db;
use crate::explain::Mode;
use crate::filter::{parse_date, Filter};
use crate::formula::{Expr, Row};
use crate::limits::{spend, weight};
use crate::packed::View;
use crate::text;
use crate::types::{ApiError, ApiResult, Fault, PointId, Vector};
use parking_lot::RwLock;
use serde_json::{json, Map, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

pub type Scored = Vec<(u32, f32)>;

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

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

/// So many payloads are fetched at the same time.
const TOGETHER: usize = 256;

/// Decides which payload keys and vectors a response contains.
pub struct Shape {
    payload: Value,
    vector: Value,
}

impl Shape {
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
    /// side by side. Only for the first ones, as the system keeps only so much.
    pub fn expect(&self, inner: &Inner, slots: impl Iterator<Item = u32>) {
        if self.payload != json!(false) {
            inner.expect(slots.take(TOGETHER));
        }
    }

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
        spend(300);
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

    fn scored(&self, inner: &Inner, hits: &[(u32, f32)]) -> Vec<Value> {
        let one = |(i, (slot, score)): (usize, &(u32, f32))| {
            if i.is_multiple_of(TOGETHER) {
                self.expect(inner, hits[i..].iter().map(|h| h.0));
            }
            let mut p = self.point(inner, *slot);
            p.insert("version".into(), json!(0));
            p.insert("score".into(), json!(score));
            Value::Object(p)
        };
        hits.iter().enumerate().map(one).collect()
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

/// Finds the points that serve as examples anywhere in a request.
pub fn named(inner: &Inner, body: &Value, out: &mut HashSet<u32>) -> ApiResult<()> {
    let q = &body["query"];
    // Plain vectors, the usual case, name no points.
    if !q.is_array() && !q["nearest"].is_array() {
        each_example(&mut q.clone(), &mut |v| {
            out.extend(PointId::parse(v).ok().and_then(|id| inner.slot(id)));
            Ok(())
        })?;
    }
    match &body["prefetch"] {
        Value::Array(parts) => parts.iter().try_for_each(|p| named(inner, p, out)),
        Value::Object(_) => named(inner, &body["prefetch"], out),
        _ => Ok(()),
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
        let inner = other.inner.read();
        body["lookup_from"] = Value::Null;
        each_example(&mut body["query"], &mut |v| {
            let found = stored(&inner, PointId::parse(v)?, &using)?;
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

/// The vector of a point that serves as an example.
fn stored(inner: &Inner, id: PointId, name: &str) -> ApiResult<Vector> {
    let slot = inner.slot(id).ok_or_else(|| Fault::no_point(id))?;
    if !inner.has_vector_name(name) {
        return Err(bad(format!("Wrong input: Not existing vector name error: {name}")));
    }
    let v = inner.vector(slot, name);
    v.ok_or_else(|| Fault::missing(format!("Vector with name \"{name}\" for point not found")))
}

pub struct Request<'a> {
    pub inner: &'a Inner,
    pub body: &'a Value,
    pub using: String,
    /// Filters of this level and all levels above.
    pub filters: Vec<&'a Filter>,
    /// Points named as examples at any level. No level returns them.
    pub without: &'a HashSet<u32>,
    pub mode: Mode<'a>,
}

pub fn parts_of(body: &Value) -> Vec<&Value> {
    match body.get("prefetch") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => a.iter().collect(),
        Some(one) => vec![one],
    }
}

fn order_by(
    inner: &Inner,
    spec: &Value,
    filter: Option<&[&Filter]>,
    limit: usize,
) -> ApiResult<Vec<(u32, Value)>> {
    let key = spec.as_str().or(spec["key"].as_str()).ok_or_else(|| bad("order_by needs a key"))?;
    let desc = spec["direction"].as_str() == Some("desc");
    let from = match &spec["start_from"] {
        Value::Null => None,
        v => Some(v.as_f64().or_else(|| parse_date(v.as_str()?)).ok_or_else(|| bad("invalid `start_from`"))?),
    };
    let mut rows: Vec<(f64, u32, Value)> = Vec::new();
    inner.each_payload(inner.scan(None, filter), |slot, p| {
        for v in p.at(key).into_iter().flat_map(View::each) {
            let Some(x) = v.as_f64().or_else(|| parse_date(v.as_str()?)) else { continue };
            if from.is_none_or(|f| if desc { x <= f } else { x >= f }) {
                let shown = if v.as_str().is_some() { json!((x * 1e6) as i64) } else { v.value() };
                spend(56);
                rows.push((x, slot, shown));
            }
        }
    });
    rows.sort_by(|a, b| {
        let by = a.0.total_cmp(&b.0).then_with(|| inner.id(a.1).cmp(&inner.id(b.1)));
        if desc {
            by.reverse()
        } else {
            by
        }
    });
    rows.truncate(limit);
    Ok(rows.into_iter().map(|(_, s, v)| (s, v)).collect())
}

fn fuse_rrf(lists: &[Scored], k: f32, weights: &[f32]) -> Scored {
    let mut sum: HashMap<u32, f32> = HashMap::new();
    for (i, l) in lists.iter().enumerate() {
        let w = weights.get(i).copied().unwrap_or(1.0);
        for (rank, (s, _)) in l.iter().enumerate() {
            *sum.entry(*s).or_default() += 1.0 / ((rank as f32 + 1.0) / w + k - 1.0);
        }
    }
    sum.into_iter().collect()
}

fn fuse_dbsf(lists: &[Scored], weights: &[f32]) -> Scored {
    let mut sum: HashMap<u32, f32> = HashMap::new();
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

pub fn search_params<'a>(v: &Value, corpus: Option<&'a HashSet<u32>>) -> ApiResult<SearchParams<'a>> {
    let p = &v["params"];
    Ok(SearchParams {
        idf: !p["idf"].is_null(),
        corpus,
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

/// Maps any similarity into 0..1 without changing the order.
fn squash(x: f32) -> f32 {
    0.5 * (x / (1.0 + x.abs()) + 1.0)
}

impl<'a> Request<'a> {
    /// Accepts a vector, or the id of a point whose vector is used.
    fn resolve(&self, v: &Value) -> ApiResult<Vector> {
        let q = if v.is_u64() || v.is_string() {
            let from = self.body["lookup_from"]["vector"].as_str().unwrap_or(&self.using);
            stored(self.inner, PointId::parse(v)?, from)?
        } else if text::is_document(v) {
            text::embed(v, true)?
        } else {
            Vector::parse(v)?
        };
        self.inner.fit(&self.using, q)
    }

    fn examples(&self, list: &Value) -> ApiResult<Vec<Vector>> {
        let one = |v| {
            let mut v = [(self.using.clone(), self.resolve(v)?)];
            spend(v[0].1.weight());
            self.inner.prepare(&mut v)?;
            let [(_, v)] = v;
            Ok(v)
        };
        list.as_array().into_iter().flatten().map(one).collect()
    }

    fn ranked(
        &self,
        examples: Vec<Vector>,
        take: usize,
        filters: Option<&[&Filter]>,
        without: &HashSet<u32>,
        among: Option<&HashSet<u32>>,
        score: impl Fn(&[f32]) -> f32,
    ) -> ApiResult<Scored> {
        let allowed = self.inner.allowed(filters, without, among);
        if let Mode::Watch(w) = self.mode {
            return w.rank(self.inner, &self.using, &examples, &allowed, score);
        }
        let mut hits = self.inner.rank(&self.using, &examples, take, &allowed, score)?;
        if let Some(t) = self.body["score_threshold"].as_f64() {
            hits.retain(|h| h.1 >= t as f32);
        }
        Ok(hits)
    }

    /// Maximal marginal relevance: close to the query, far from earlier picks.
    fn diverse(&self, found: Scored, take: usize, diversity: f32) -> Scored {
        let metric = self.inner.distance(&self.using);
        let near_query = |score: f32| metric.map_or(score, |m| m.unscore(score));
        let mut rest: Vec<((u32, f32), f32)> = found.into_iter().map(|h| (h, f32::NEG_INFINITY)).collect();
        let mut out: Scored = Vec::new();
        while out.len() < take && !rest.is_empty() {
            let value = |r: &((u32, f32), f32)| {
                let near = if out.is_empty() { 0.0 } else { r.1 };
                (1.0 - diversity) * near_query(r.0 .1) - diversity * near
            };
            let best = (0..rest.len()).reduce(|a, b| if value(&rest[b]) > value(&rest[a]) { b } else { a });
            let (hit, _) = rest.remove(best.expect("rest is not empty"));
            out.push(hit);
            crate::limits::tick(rest.len());
            for r in &mut rest {
                r.1 = r.1.max(self.inner.between(&self.using, r.0 .0, hit.0));
            }
        }
        out
    }

    /// `take` results starting from the best one.
    pub fn run(&self, take: usize) -> ApiResult<Scored> {
        no(self.body, &["shard_key"])?;
        let (inner, without) = (self.inner, self.without);
        let own = Filter::parse(self.body.get("filter"))?;
        let mut filters = self.filters.clone();
        filters.extend(own.as_ref());
        let parts = parts_of(self.body);
        let mut lists = Vec::new();
        for body in &parts {
            let using = body["using"].as_str().unwrap_or("").to_string();
            let limit = count_of(body, "limit", 10)?;
            let part = Request { inner, body, using, filters: filters.clone(), without, mode: Mode::Normal };
            let found = part.run(limit)?;
            // Kept until all of them are done, here and in two tables.
            spend(300 + 60 * found.len());
            lists.push(found);
        }
        let among: Option<HashSet<u32>> =
            (!parts.is_empty()).then(|| lists.iter().flatten().map(|x| x.0).collect());
        let all = (!filters.is_empty()).then_some(filters.as_slice());
        let mut mmr = None;
        let query = match &self.body["query"] {
            Value::Object(o) if o.contains_key("nearest") => {
                mmr = o.get("mmr").filter(|m| !m.is_null());
                &o["nearest"]
            }
            q => q,
        };
        let corpus = Filter::parse(self.body["params"]["idf"].get("corpus"))?;
        let corpus: Option<HashSet<u32>> = corpus.map(|f| inner.scan(None, Some(&[&f])).collect());
        let mut params = search_params(self.body, corpus.as_ref())?;
        params.complete = matches!(self.mode, Mode::Complete);
        let nearest = |q: &Vector| {
            let allowed = inner.allowed(all, without, among.as_ref());
            if let Mode::Watch(w) = self.mode {
                return w.nearest(inner, &self.using, q, &allowed, params);
            }
            inner.search(&self.using, q, take, &allowed, params)
        };
        let mut hits = match query {
            Value::Null => match lists.len() {
                0 => inner.scan(None, all).take(take).map(|s| (s, 0.0)).collect(),
                _ => return Err(bad("a query is required to combine the results of `prefetch`")),
            },
            Value::Object(o) if ["fusion", "rrf", "dbsf"].iter().any(|k| o.contains_key(*k)) => {
                if parts.is_empty() {
                    return Err(bad("fusion needs at least one prefetch"));
                }
                let kind = if o.contains_key("dbsf") {
                    Some("dbsf")
                } else {
                    o.get("fusion").and_then(Value::as_str)
                };
                match kind {
                    Some("dbsf") => {
                        let w = o.get("dbsf").map(|r| &r["weights"]).and_then(Value::as_array);
                        let w: Vec<f32> =
                            w.into_iter().flatten().filter_map(|x| Some(x.as_f64()? as f32)).collect();
                        fuse_dbsf(&lists, &w)
                    }
                    Some("rrf") | None => {
                        let k = o.get("rrf").and_then(|r| r["k"].as_f64()).unwrap_or(2.0) as f32;
                        let w = o.get("rrf").map(|r| &r["weights"]).and_then(Value::as_array);
                        let w: Vec<f32> =
                            w.into_iter().flatten().filter_map(|x| Some(x.as_f64()? as f32)).collect();
                        fuse_rrf(&lists, k, &w)
                    }
                    Some(f) => return Err(bad(format!("fusion `{f}` is not supported"))),
                }
            }
            Value::Object(o) if o.contains_key("order_by") => {
                let rows = order_by(inner, &o["order_by"], all, usize::MAX)?;
                let rows =
                    rows.into_iter().map(|r| r.0).filter(|s| among.as_ref().is_none_or(|a| a.contains(s)));
                let mut seen = HashSet::new();
                return Ok(rows.filter(|s| seen.insert(*s)).take(take).map(|s| (s, 0.0)).collect());
            }
            Value::Object(o) if o.contains_key("formula") => {
                let expr = Expr::parse(&o["formula"])?;
                let defaults = o
                    .get("defaults")
                    .filter(|d| d.is_object())
                    .cloned()
                    .unwrap_or_else(crate::formula::no_defaults);
                let Some(among) = &among else { return Err(bad("a formula needs at least one prefetch")) };
                let by_slot: Vec<HashMap<u32, f32>> =
                    lists.iter().map(|l| l.iter().copied().collect()).collect();
                let mut out = Vec::new();
                for &s in among.iter().filter(|s| !without.contains(s) && inner.matches(**s, all)) {
                    let raw = inner.raw(s);
                    let row = Row {
                        payload: raw.view(),
                        scores: &|i| by_slot.get(i)?.get(&s).copied(),
                        matches: &|f| inner.matches(s, Some(&[f])),
                        defaults: &defaults,
                    };
                    out.push((s, expr.score(&row)?));
                }
                out
            }
            Value::Object(o) if o.contains_key("text") && !text::is_document(query) => {
                let t = &o["text"];
                let words = t.as_str().or(t["query"].as_str()).ok_or_else(|| bad("`text` needs a query"))?;
                let given = &t["scoring"]["bm25"];
                let number = |k: &str, default: f64| given[k].as_f64().unwrap_or(default) as f32;
                let (k, b) = (number("k", 1.2), number("b", 0.75));
                if !(k >= 0.0 && (0.0..=1.0).contains(&b)) {
                    return Err(bad("`k` must not be negative and `b` must be between 0 and 1"));
                }
                let allowed = inner.allowed(all, without, among.as_ref());
                let find =
                    |a: &Allowed, n| inner.text_scores(&self.using, words, (k, b), n, corpus.as_ref(), a);
                match self.mode {
                    Mode::Watch(w) => w.list(inner, &allowed, find)?,
                    _ => find(&allowed, take)?,
                }
            }
            Value::Object(o) if o.contains_key("sample") => {
                let slots = pick(inner.scan(None, all).collect(), take);
                return Ok(slots.into_iter().map(|s| (s, 0.0)).collect());
            }
            Value::Object(o) if o.contains_key("recommend") => {
                let r = &o["recommend"];
                if let Some(kind @ ("best_score" | "sum_scores")) = r["strategy"].as_str() {
                    let positive = self.examples(&r["positive"])?;
                    let negative = self.examples(&r["negative"])?;
                    if positive.is_empty() && negative.is_empty() {
                        return Err(bad("recommend needs at least one example"));
                    }
                    let n = positive.len();
                    let max = |s: &[f32]| s.iter().copied().fold(f32::NEG_INFINITY, f32::max);
                    let best = kind == "best_score";
                    return self.ranked(
                        [positive, negative].concat(),
                        take,
                        all,
                        without,
                        among.as_ref(),
                        |s| {
                            if !best {
                                return s[..n].iter().sum::<f32>() - s[n..].iter().sum::<f32>();
                            }
                            let (p, q) = (max(&s[..n]), max(&s[n..]));
                            if p > q {
                                squash(p)
                            } else {
                                -squash(q)
                            }
                        },
                    );
                }
                if !matches!(r["strategy"].as_str(), None | Some("average_vector")) {
                    return Err(bad("unknown recommend strategy"));
                }
                let read = |k: &str| -> ApiResult<Vec<Vec<f32>>> {
                    let one = |v| match self.resolve(v)? {
                        // Example vectors are averaged as given, without normalising.
                        Vector::Dense(v) => inner.check_size(&self.using, &v).map(|()| v),
                        _ => {
                            Err(bad("this vector needs the recommend strategy `best_score` or `sum_scores`"))
                        }
                    };
                    r[k].as_array().into_iter().flatten().map(one).collect()
                };
                let (positive, negative) = (read("positive")?, read("negative")?);
                if positive.is_empty() {
                    return Err(Fault::unfit("recommend needs at least one positive example".into()));
                }
                nearest(&Vector::Dense(average(&positive, &negative)))?
            }
            Value::Object(o) if o.contains_key("discover") || o.contains_key("context") => {
                let (target, pairs) = match o.get("discover") {
                    Some(d) => (self.examples(&json!([d["target"]]))?, &d["context"]),
                    None => (Vec::new(), &o["context"]),
                };
                let pairs = pairs.as_array().map_or_else(|| vec![pairs], |a| a.iter().collect());
                let mut examples = target.clone();
                for p in pairs.into_iter().filter(|p| !p.is_null()) {
                    examples.extend(self.examples(&json!([p["positive"], p["negative"]]))?);
                }
                let aim = !target.is_empty();
                return self.ranked(examples, take, all, without, among.as_ref(), |s| {
                    if aim {
                        let rank: f32 = s[1..]
                            .chunks(2)
                            .map(|p| {
                                if p[0] > p[1] {
                                    1.0
                                } else if p[0] < p[1] {
                                    -1.0
                                } else {
                                    0.0
                                }
                            })
                            .sum();
                        rank + squash(s[0])
                    } else {
                        let loss = |p: &[f32]| (p[0] - p[1] - f32::EPSILON).min(0.0);
                        s.chunks(2).map(|p| loss(p) / (1.0 + loss(p).abs())).sum()
                    }
                });
            }
            Value::Object(o) if o.contains_key("relevance_feedback") => {
                let f = &o["relevance_feedback"];
                let naive = &f["strategy"]["naive"];
                let number = |v: &Value| v.as_f64().map(|x| x as f32);
                let (Some(a), Some(b), Some(c)) =
                    (number(&naive["a"]), number(&naive["b"]), number(&naive["c"]))
                else {
                    return Err(bad("`strategy` needs `naive` with the numbers `a`, `b` and `c`"));
                };
                let given = f["feedback"].as_array().filter(|l| !l.is_empty());
                let given = given.ok_or_else(|| bad("`feedback` must not be empty"))?;
                if b < 0.0 {
                    return Err(bad("`b` must not be negative"));
                }
                let mut examples = self.examples(&json!([f["target"]]))?;
                let mut scores = Vec::new();
                for x in given {
                    examples.extend(self.examples(&json!([x["example"]]))?);
                    scores.push(number(&x["score"]).ok_or_else(|| bad("every feedback needs a `score`"))?);
                }
                let mut pairs = Vec::new();
                for (i, better) in scores.iter().enumerate() {
                    spend(24 * scores.len());
                    let worse = scores.iter().enumerate().filter(|(_, x)| *x < better);
                    pairs.extend(worse.map(|(j, x)| (i + 1, j + 1, (better - x).powf(b) * c)));
                }
                return self.ranked(examples, take, all, without, among.as_ref(), |s| {
                    crate::limits::tick(1 + pairs.len() / 50);
                    a * s[0] + pairs.iter().map(|(p, n, w)| w * (s[*p] - s[*n])).sum::<f32>()
                });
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
                        let allowed = inner.allowed(all, without, among.as_ref());
                        let found = inner.search(&self.using, &q, pool, &allowed, params)?;
                        let diversity = m["diversity"].as_f64().unwrap_or(0.5) as f32;
                        if !(0.0..=1.0).contains(&diversity) {
                            return Err(bad("`diversity` must be between 0 and 1"));
                        }
                        self.diverse(found, take, diversity)
                    }
                }
            }
        };
        let fused = ["fusion", "rrf", "dbsf", "formula", "text"].iter().any(|k| query.get(k).is_some())
            && !text::is_document(query);
        if fused {
            hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| inner.id(a.0).cmp(&inner.id(b.0))));
        }
        // An explanation compares with it later.
        let threshold = self.body["score_threshold"].as_f64();
        if let Some(t) = threshold.filter(|_| !matches!(self.mode, Mode::Watch(_))) {
            let t = t as f32;
            let small = !fused && inner.distance(&self.using).is_some_and(|d| d.smaller_is_better());
            hits.retain(|h| if small { h.1 <= t } else { h.1 >= t });
        }
        hits.truncate(take);
        Ok(hits)
    }
}

fn hits(inner: &Inner, body: &Value, using: &str, take: usize) -> ApiResult<Scored> {
    let mut without = HashSet::new();
    named(inner, body, &mut without)?;
    let using = using.to_string();
    Request { inner, body, using, filters: Vec::new(), without: &without, mode: Mode::Normal }.run(take)
}

pub fn query(db: &Db, name: &str, body: &Value) -> ApiResult<Vec<Value>> {
    let c = db.get(name)?;
    let body = &*look_up(db, name, body)?;
    let _prepared = prepare(&c.inner, body, false)?;
    let inner = &*c.inner.read();
    let (limit, offset) = (count_of(body, "limit", 10)?, count_of(body, "offset", 0)?);
    let using = body["using"].as_str().unwrap_or("");
    let found = hits(inner, body, using, limit.saturating_add(offset))?;
    crate::recall::offer(&c, inner, body, limit.saturating_add(offset));
    Ok(Shape::new(body, false).scored(inner, found.get(offset..).unwrap_or(&[])))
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
    let _prepared = prepare(&c.inner, body, true)?;
    let filter = Filter::parse(body.get("filter"))?;
    let inner = &*c.inner.read();
    if !inner.has_vector_name(using) {
        return Err(bad(format!("Wrong input: Not existing vector name error: {using}")));
    }
    let filters: Vec<&Filter> = filter.iter().chain([&has]).collect();
    let mut points = pick(inner.scan(None, Some(&filters)).collect(), sample);
    points.sort_unstable_by_key(|s| inner.id(*s));
    let place: HashMap<u32, usize> = points.iter().enumerate().map(|(i, s)| (*s, i)).collect();
    let mut slots = points.clone();
    slots.sort_unstable();
    let mut rows = Vec::new();
    for (i, s) in points.iter().enumerate() {
        let others = slots.iter().copied().filter(|x| x != s).collect();
        let own = inner.vector(*s, using).expect("the sample has this vector");
        let params = SearchParams { exact: true, ..SearchParams::default() };
        let found = inner.search(using, &own, limit, &Allowed::Few(others), params)?;
        // As JSON, with two ids and their names.
        spend(found.len() * if offsets { 120 } else { 400 });
        rows.extend(found.into_iter().map(|(x, score)| (i, place[&x], score)));
    }
    let id = |i: usize| inner.id(points[i]).json();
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

/// Up to `n` random elements.
fn pick(mut slots: Vec<u32>, n: usize) -> Vec<u32> {
    let mut x = uuid::Uuid::new_v4().as_u64_pair().0;
    let n = n.min(slots.len());
    for i in 0..n {
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        let j = i + (x >> 33) as usize % (slots.len() - i);
        slots.swap(i, j);
    }
    slots.truncate(n);
    slots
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

pub fn from_recommend(body: &Value) -> Value {
    let mut out = body.clone();
    out["query"] = json!({"recommend": {
        "positive": body["positive"], "negative": body["negative"], "strategy": body["strategy"]}});
    if out["lookup_from"].is_object() && out["lookup_from"]["vector"].is_null() {
        out["lookup_from"]["vector"] = json!("");
    }
    out
}

pub fn groups(db: &Db, name: &str, body: &Value) -> ApiResult<Value> {
    let c = db.get(name)?;
    let body = &*look_up(db, name, body)?;
    let lookup = &body["with_lookup"];
    let other = match lookup.as_str().or(lookup["collection"].as_str()) {
        Some(other) => Some(db.get(other)?),
        None if lookup.is_null() => None,
        None => return Err(bad("`with_lookup` needs a `collection`")),
    };
    let prepared = prepare(&c.inner, body, false)?;
    let mut out = grouped(&c.inner.read(), body)?;
    drop(prepared);
    let Some(other) = other else { return Ok(out) };
    let shape = Shape::new(lookup, true);
    let inner = other.inner.read();
    for g in out["groups"].as_array_mut().into_iter().flatten() {
        // Only the usual spelling of a UUID counts.
        let id = PointId::parse(&g["id"]).ok().filter(|id| id.json() == g["id"]);
        if let Some(slot) = id.and_then(|id| inner.slot(id)) {
            g["lookup"] = Value::Object(shape.point(&inner, slot));
        }
    }
    Ok(out)
}

fn grouped(inner: &Inner, body: &Value) -> ApiResult<Value> {
    let key = body["group_by"].as_str().ok_or_else(|| bad("`group_by` is required"))?;
    let (limit, size) = (count_of(body, "limit", 10)?, count_of(body, "group_size", 3)?);
    let using = body["using"].as_str().unwrap_or("");
    let mut take = (limit * size * 4).clamp(64, 1 << 20);
    loop {
        let found = hits(inner, body, using, take)?;
        let mut order: Vec<Value> = Vec::new();
        let mut members: HashMap<String, Scored> = HashMap::new();
        for h in &found {
            for v in inner.raw(h.0).view().at(key) {
                for v in v.each().map(View::value) {
                    if !(v.is_string() || v.is_i64() || v.is_u64()) {
                        continue;
                    }
                    let id = v.to_string();
                    if !members.contains_key(&id) {
                        if order.len() == limit {
                            continue;
                        }
                        order.push(v.clone());
                    }
                    crate::limits::tick(1);
                    let list = members.entry(id).or_default();
                    // A point with the same value twice comes right after itself.
                    if list.len() < size && list.last() != Some(h) {
                        list.push(*h);
                    }
                }
            }
        }
        let full = order.len() == limit && members.values().all(|m| m.len() == size);
        if full || found.len() < take || take >= inner.len() {
            let shape = Shape::new(body, false);
            shape.expect(inner, order.iter().flat_map(|v| &members[&v.to_string()]).map(|h| h.0));
            let one = |v: &Value| json!({"id": v, "hits": shape.scored(inner, &members[&v.to_string()])});
            return Ok(json!({"groups": order.iter().map(one).collect::<Vec<_>>()}));
        }
        take = take.saturating_mul(4);
    }
}

pub fn scroll(inner: &RwLock<Inner>, body: &Value) -> ApiResult<Value> {
    let limit = count_of(body, "limit", 10)?;
    if limit == 0 {
        return Err(bad("limit must be at least 1"));
    }
    let ordered = body.get("order_by").is_some_and(|o| !o.is_null());
    // Without an order, only as many payloads are read as needed.
    let _prepared = if ordered { Some(prepare(inner, body, true)?) } else { None };
    let inner = &*inner.read();
    let filter = Filter::parse(body.get("filter"))?;
    let shape = Shape::new(body, true);
    let one = filter.as_ref().map(|f| vec![f]);
    if ordered {
        let rows = order_by(inner, &body["order_by"], one.as_deref(), limit)?;
        shape.expect(inner, rows.iter().map(|r| r.0));
        let one = |(s, v): (u32, Value)| {
            let mut p = shape.point(inner, s);
            p.insert("order_value".into(), v);
            Value::Object(p)
        };
        return Ok(
            json!({"points": rows.into_iter().map(one).collect::<Vec<_>>(), "next_page_offset": null}),
        );
    }
    let from = match &body["offset"] {
        Value::Null => None,
        v => Some(PointId::parse(v)?),
    };
    let mut slots: Vec<u32> = inner.scan(from, one.as_deref()).take(limit.saturating_add(1)).collect();
    let next = (slots.len() > limit).then(|| inner.id(slots.pop().unwrap()).json());
    let mut points = Vec::with_capacity(slots.len().min(TOGETHER));
    for some in slots.chunks(TOGETHER) {
        shape.expect(inner, some.iter().copied());
        points.extend(some.iter().map(|s| Value::Object(shape.point(inner, *s))));
    }
    Ok(json!({"points": points, "next_page_offset": next}))
}

pub fn count(inner: &RwLock<Inner>, body: &Value) -> ApiResult<Value> {
    let _prepared = prepare(inner, body, true)?;
    let inner = &*inner.read();
    let f = Filter::parse(body.get("filter"))?;
    let n = f.map_or(inner.len(), |f| inner.scan(None, Some(&[&f])).count());
    Ok(json!({"count": n}))
}

pub fn facet(inner: &RwLock<Inner>, body: &Value) -> ApiResult<Value> {
    let key = body["key"].as_str().ok_or_else(|| bad("`key` is required"))?;
    let _prepared = prepare(inner, body, true)?;
    let f = Filter::parse(body.get("filter"))?;
    let mut counts: BTreeMap<String, (Value, usize)> = BTreeMap::new();
    each_passing(inner, f.as_ref(), |p| {
        let mut seen = HashSet::new();
        for v in p.at(key).into_iter().flat_map(View::each) {
            if v.is_object() || v.is_null() {
                continue;
            }
            let v = v.value();
            if (v.is_string() || v.is_i64() || v.is_u64() || v.is_boolean()) && seen.insert(v.to_string()) {
                let new = || {
                    spend(150 + 2 * weight(&v));
                    (v.clone(), 0)
                };
                counts.entry(v.to_string()).or_insert_with(new).1 += 1;
            }
        }
    });
    let mut rows: Vec<_> = counts.into_values().collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.1));
    rows.truncate(count_of(body, "limit", 10)?);
    let rows: Vec<_> = rows.into_iter().map(|(v, n)| json!({"value": v, "count": n})).collect();
    Ok(json!({"hits": rows}))
}
