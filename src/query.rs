//! Read requests: search, hybrid queries, scrolling, groups and facets.
use crate::collection::{average, Inner, SearchParams};
use crate::filter::{parse_date, values_at, Filter};
use crate::formula::{Expr, Row};
use crate::text;
use crate::types::{ApiError, ApiResult, PointId, Vector};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

type Scored = Vec<(u32, f32)>;

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

fn count_of(v: &Value, key: &str, default: usize) -> ApiResult<usize> {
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

impl Shape {
    pub fn new(v: &Value, payload_default: bool) -> Shape {
        let pick = |a: &str, b: &str| v.get(a).or(v.get(b)).cloned().unwrap_or(Value::Null);
        let payload = match pick("with_payload", "with_payload") {
            Value::Null => json!(payload_default),
            p => p,
        };
        Shape { payload, vector: pick("with_vector", "with_vectors") }
    }

    pub fn point(&self, inner: &Inner, slot: u32) -> Map<String, Value> {
        let mut out = Map::new();
        out.insert("id".into(), inner.id(slot).json());
        let p = inner.payload(slot);
        let keys = |v: &Value| -> Vec<String> {
            v.as_array().into_iter().flatten().filter_map(|x| Some(x.as_str()?.to_string())).collect()
        };
        let include = |keys: Vec<String>| {
            let mut out = Map::new();
            for k in keys {
                let found = values_at(p, &k);
                if let Some(v) = found.first() {
                    let v = if k.contains("[]") { json!(found) } else { (*v).clone() };
                    let parts: Vec<&str> = k.split('.').map(|x| x.trim_end_matches("[]")).collect();
                    let mut now = &mut out;
                    for part in &parts[..parts.len() - 1] {
                        let next = now.entry(*part).or_insert_with(|| json!({}));
                        now = next.as_object_mut().expect("only objects are nested here");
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
                let mut left = p.clone();
                keys(&o["exclude"]).iter().for_each(|k| crate::db::remove_at(&mut left, k));
                Some(left)
            }
            _ => Some(p.clone()),
        };
        if let Some(p) = payload {
            out.insert("payload".into(), Value::Object(p));
        }
        let mut vectors = match &self.vector {
            Value::Bool(true) => inner.vectors(slot),
            Value::Array(_) => keys(&self.vector)
                .into_iter()
                .filter_map(|n| Some((n.clone(), inner.vector(slot, &n)?)))
                .collect(),
            Value::String(n) => inner.vector(slot, n).map(|v| (n.clone(), v)).into_iter().collect(),
            _ => return out,
        };
        let v = if vectors.len() == 1 && vectors[0].0.is_empty() {
            vectors.remove(0).1.json()
        } else {
            Value::Object(vectors.into_iter().map(|(n, v)| (n, v.json())).collect())
        };
        out.insert("vector".into(), v);
        out
    }

    fn scored(&self, inner: &Inner, hits: &[(u32, f32)]) -> Vec<Value> {
        let one = |(slot, score): &(u32, f32)| {
            let mut p = self.point(inner, *slot);
            p.insert("version".into(), json!(0));
            p.insert("score".into(), json!(score));
            Value::Object(p)
        };
        hits.iter().map(one).collect()
    }
}

/// Accepts a vector, or the id of a point whose vector is used and which is
/// then left out of the results.
fn resolve(inner: &Inner, v: &Value, using: &str, without: &mut HashSet<u32>) -> ApiResult<Vector> {
    if v.is_u64() || v.is_string() {
        let id = PointId::parse(v)?;
        let slot = inner
            .slot(id)
            .ok_or_else(|| ApiError::NotFound(format!("Not found: No point with id {} found", id.json())))?;
        without.insert(slot);
        return inner
            .vector(slot, using)
            .ok_or_else(|| bad(format!("point {} has no vector `{using}`", id.json())));
    }
    let q = if text::is_document(v) { text::embed(v, true)? } else { Vector::parse(v)? };
    inner.fit(using, q)
}

struct Request<'a> {
    inner: &'a Inner,
    body: &'a Value,
    using: String,
    /// Filters of this level and all levels above.
    filters: Vec<&'a Filter>,
}

fn order_by(
    inner: &Inner,
    spec: &Value,
    filter: Option<&[&Filter]>,
    limit: usize,
) -> ApiResult<Vec<(u32, Value)>> {
    let key = spec.as_str().or(spec["key"].as_str()).ok_or_else(|| bad("order_by needs a key"))?;
    let desc = spec["direction"].as_str() == Some("desc");
    let number = |v: &Value| v.as_f64().or_else(|| parse_date(v.as_str()?));
    let from = match &spec["start_from"] {
        Value::Null => None,
        v => Some(number(v).ok_or_else(|| bad("invalid `start_from`"))?),
    };
    let mut rows: Vec<(f64, u32, Value)> = Vec::new();
    for slot in inner.scan(None, filter) {
        for v in values_at(inner.payload(slot), key) {
            let list = v.as_array().map_or(std::slice::from_ref(v), |a| a);
            for v in list {
                let Some(x) = number(v) else { continue };
                if from.is_none_or(|f| if desc { x <= f } else { x >= f }) {
                    let shown = if v.is_string() { json!((x * 1e6) as i64) } else { v.clone() };
                    rows.push((x, slot, shown));
                }
            }
        }
    }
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

fn search_params(v: &Value) -> ApiResult<SearchParams> {
    let p = &v["params"];
    Ok(SearchParams {
        exact: p["exact"].as_bool().unwrap_or(false),
        ef: match count_of(p, "hnsw_ef", 0)? {
            0 => None,
            n => Some(n.min(10_000)),
        },
        raw_codes: p["quantization"]["rescore"] == json!(false),
        oversampling: p["quantization"]["oversampling"].as_f64(),
    })
}

/// Maps any similarity into 0..1 without changing the order.
fn squash(x: f32) -> f32 {
    0.5 * (x / (1.0 + x.abs()) + 1.0)
}

impl<'a> Request<'a> {
    fn examples(&self, list: &Value, without: &mut HashSet<u32>) -> ApiResult<Vec<Vector>> {
        let one = |v| {
            let mut v = [(self.using.clone(), resolve(self.inner, v, &self.using, without)?)];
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
            for r in &mut rest {
                r.1 = r.1.max(self.inner.between(&self.using, r.0 .0, hit.0));
            }
        }
        out
    }

    /// `take` results starting from the best one.
    fn run(&self, take: usize) -> ApiResult<Scored> {
        no(self.body, &["lookup_from", "shard_key"])?;
        let inner = self.inner;
        let own = Filter::parse(self.body.get("filter"))?;
        let mut filters = self.filters.clone();
        filters.extend(own.as_ref());
        let parts: Vec<&Value> = match self.body.get("prefetch") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(a)) => a.iter().collect(),
            Some(one) => vec![one],
        };
        let mut lists = Vec::new();
        for body in &parts {
            let using = body["using"].as_str().unwrap_or("").to_string();
            let limit = count_of(body, "limit", 10)?;
            lists.push(Request { inner, body, using, filters: filters.clone() }.run(limit)?);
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
        let mut without = HashSet::new();
        let nearest = |q: &Vector, without: &HashSet<u32>| {
            let allowed = inner.allowed(all, without, among.as_ref());
            inner.search(&self.using, q, take, &allowed, search_params(self.body)?)
        };
        let mut hits = match query {
            Value::Null => match lists.len() {
                0 => inner.scan(None, all).take(take).map(|s| (s, 0.0)).collect(),
                1 => lists.remove(0),
                _ => return Err(bad("a query is required to combine several prefetches")),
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
                for &s in among.iter().filter(|s| inner.matches(**s, all)) {
                    let row = Row {
                        payload: inner.payload(s),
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
                let allowed = inner.allowed(all, &without, among.as_ref());
                inner.text_scores(&self.using, words, k, b, take, &allowed)?
            }
            Value::Object(o) if o.contains_key("sample") => {
                let mut slots: Vec<u32> = inner.scan(None, all).collect();
                let mut x = uuid::Uuid::new_v4().as_u64_pair().0;
                let n = take.min(slots.len());
                for i in 0..n {
                    x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    let j = i + (x >> 33) as usize % (slots.len() - i);
                    slots.swap(i, j);
                }
                slots.truncate(n);
                return Ok(slots.into_iter().map(|s| (s, 0.0)).collect());
            }
            Value::Object(o) if o.contains_key("recommend") => {
                let r = &o["recommend"];
                if let Some(kind @ ("best_score" | "sum_scores")) = r["strategy"].as_str() {
                    let positive = self.examples(&r["positive"], &mut without)?;
                    let negative = self.examples(&r["negative"], &mut without)?;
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
                        &without,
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
                let mut read = |k: &str| -> ApiResult<Vec<Vec<f32>>> {
                    let one = |v| match resolve(inner, v, &self.using, &mut without)? {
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
                    return Err(bad("recommend needs at least one positive example"));
                }
                nearest(&Vector::Dense(average(&positive, &negative)), &without)?
            }
            Value::Object(o) if o.contains_key("discover") || o.contains_key("context") => {
                let (target, pairs) = match o.get("discover") {
                    Some(d) => (self.examples(&json!([d["target"]]), &mut without)?, &d["context"]),
                    None => (Vec::new(), &o["context"]),
                };
                let pairs = pairs.as_array().map_or_else(|| vec![pairs], |a| a.iter().collect());
                let mut examples = target.clone();
                for p in pairs.into_iter().filter(|p| !p.is_null()) {
                    examples.extend(self.examples(&json!([p["positive"], p["negative"]]), &mut without)?);
                }
                let aim = !target.is_empty();
                return self.ranked(examples, take, all, &without, among.as_ref(), |s| {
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
            Value::Object(o) if !o.contains_key("indices") && !text::is_document(query) => {
                let kind = o.keys().next().cloned().unwrap_or_default();
                return Err(bad(format!("query type `{kind}` is not supported")));
            }
            q => {
                let q = resolve(inner, q, &self.using, &mut without)?;
                match mmr {
                    None => nearest(&q, &without)?,
                    Some(m) => {
                        let pool = count_of(m, "candidates_limit", take)?.clamp(take, 16_384);
                        let allowed = inner.allowed(all, &without, among.as_ref());
                        let found =
                            inner.search(&self.using, &q, pool, &allowed, search_params(self.body)?)?;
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
        if let Some(t) = self.body["score_threshold"].as_f64() {
            let t = t as f32;
            let small = !fused && inner.distance(&self.using).is_some_and(|d| d.smaller_is_better());
            hits.retain(|h| if small { h.1 <= t } else { h.1 >= t });
        }
        hits.truncate(take);
        Ok(hits)
    }
}

fn hits(inner: &Inner, body: &Value, using: &str, take: usize) -> ApiResult<Scored> {
    Request { inner, body, using: using.to_string(), filters: Vec::new() }.run(take)
}

pub fn query(inner: &Inner, body: &Value) -> ApiResult<Vec<Value>> {
    let (limit, offset) = (count_of(body, "limit", 10)?, count_of(body, "offset", 0)?);
    let using = body["using"].as_str().unwrap_or("");
    let found = hits(inner, body, using, limit.saturating_add(offset))?;
    Ok(Shape::new(body, false).scored(inner, found.get(offset..).unwrap_or(&[])))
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
    out
}

pub fn groups(inner: &Inner, body: &Value) -> ApiResult<Value> {
    no(body, &["with_lookup"])?;
    let key = body["group_by"].as_str().ok_or_else(|| bad("`group_by` is required"))?;
    let (limit, size) = (count_of(body, "limit", 10)?, count_of(body, "group_size", 3)?);
    let using = body["using"].as_str().unwrap_or("");
    let mut take = (limit * size * 4).clamp(64, 1 << 20);
    loop {
        let found = hits(inner, body, using, take)?;
        let mut order: Vec<Value> = Vec::new();
        let mut members: HashMap<String, Scored> = HashMap::new();
        for h in &found {
            for v in values_at(inner.payload(h.0), key) {
                for v in v.as_array().map_or(std::slice::from_ref(v), |a| a) {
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
                    let list = members.entry(id).or_default();
                    if list.len() < size && !list.contains(h) {
                        list.push(*h);
                    }
                }
            }
        }
        let full = order.len() == limit && members.values().all(|m| m.len() == size);
        if full || found.len() < take || take >= inner.len() {
            let shape = Shape::new(body, false);
            let one = |v: &Value| json!({"id": v, "hits": shape.scored(inner, &members[&v.to_string()])});
            return Ok(json!({"groups": order.iter().map(one).collect::<Vec<_>>()}));
        }
        take = take.saturating_mul(4);
    }
}

pub fn scroll(inner: &Inner, body: &Value) -> ApiResult<Value> {
    let limit = count_of(body, "limit", 10)?;
    if limit == 0 {
        return Err(bad("limit must be at least 1"));
    }
    let filter = Filter::parse(body.get("filter"))?;
    let shape = Shape::new(body, true);
    let one = filter.as_ref().map(|f| vec![f]);
    if body.get("order_by").is_some_and(|o| !o.is_null()) {
        let rows = order_by(inner, &body["order_by"], one.as_deref(), limit)?;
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
    let points: Vec<_> = slots.into_iter().map(|s| Value::Object(shape.point(inner, s))).collect();
    Ok(json!({"points": points, "next_page_offset": next}))
}

pub fn count(inner: &Inner, body: &Value) -> ApiResult<Value> {
    let f = Filter::parse(body.get("filter"))?;
    let n = f.map_or(inner.len(), |f| inner.scan(None, Some(&[&f])).count());
    Ok(json!({"count": n}))
}

pub fn facet(inner: &Inner, body: &Value) -> ApiResult<Value> {
    let key = body["key"].as_str().ok_or_else(|| bad("`key` is required"))?;
    let f = Filter::parse(body.get("filter"))?;
    let f = f.as_ref().map(|f| vec![f]);
    let mut counts: BTreeMap<String, (Value, usize)> = BTreeMap::new();
    for s in inner.scan(None, f.as_deref()) {
        let mut seen = HashSet::new();
        for v in values_at(inner.payload(s), key) {
            for v in v.as_array().map_or(std::slice::from_ref(v), |a| a) {
                if (v.is_string() || v.is_i64() || v.is_u64() || v.is_boolean()) && seen.insert(v.to_string())
                {
                    counts.entry(v.to_string()).or_insert_with(|| (v.clone(), 0)).1 += 1;
                }
            }
        }
    }
    let mut rows: Vec<_> = counts.into_values().collect();
    rows.sort_by_key(|r| std::cmp::Reverse(r.1));
    rows.truncate(count_of(body, "limit", 10)?);
    let rows: Vec<_> = rows.into_iter().map(|(v, n)| json!({"value": v, "count": n})).collect();
    Ok(json!({"hits": rows}))
}
