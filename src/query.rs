//! Read requests: search, hybrid queries, scrolling, groups and facets.
use crate::collection::{average, Inner, SearchParams};
use crate::filter::{parse_date, values_at, Filter};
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
    let q = Vector::parse(v)?;
    if inner.sparse_or_dense(using)? != matches!(q, Vector::Sparse(..)) {
        return Err(bad(format!(
            "Wrong input: vector `{using}` needs the other kind of vector (dense or sparse)"
        )));
    }
    Ok(q)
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

fn fuse_dbsf(lists: &[Scored]) -> Scored {
    let mut sum: HashMap<u32, f32> = HashMap::new();
    for l in lists {
        let n = l.len() as f64;
        let mean = l.iter().map(|x| x.1 as f64).sum::<f64>() / n;
        let var = l.iter().map(|x| (x.1 as f64 - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let (low, high) = (mean - 3.0 * var.sqrt(), mean + 3.0 * var.sqrt());
        for (s, x) in l {
            let v = if l.len() < 2 || high == low { 0.5 } else { (*x as f64 - low) / (high - low) };
            *sum.entry(*s).or_default() += v as f32;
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
    })
}

impl<'a> Request<'a> {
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
        let query = match &self.body["query"] {
            Value::Object(o) if o.contains_key("nearest") => {
                no(&self.body["query"], &["mmr"])?;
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
            Value::Object(o) if o.contains_key("fusion") || o.contains_key("rrf") => {
                if parts.is_empty() {
                    return Err(bad("fusion needs at least one prefetch"));
                }
                match o.get("fusion").and_then(Value::as_str) {
                    Some("dbsf") => fuse_dbsf(&lists),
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
                if !matches!(r["strategy"].as_str(), None | Some("average_vector")) {
                    return Err(bad("only the recommend strategy `average_vector` is supported"));
                }
                let mut read = |k: &str| -> ApiResult<Vec<Vec<f32>>> {
                    let one = |v| match resolve(inner, v, &self.using, &mut without)? {
                        // Example vectors are averaged as given, without normalising.
                        Vector::Dense(v) => inner.check_size(&self.using, &v).map(|()| v),
                        Vector::Sparse(..) => Err(bad("recommend is not supported for sparse vectors")),
                    };
                    r[k].as_array().into_iter().flatten().map(one).collect()
                };
                let (positive, negative) = (read("positive")?, read("negative")?);
                if positive.is_empty() {
                    return Err(bad("recommend needs at least one positive example"));
                }
                nearest(&Vector::Dense(average(&positive, &negative)), &without)?
            }
            Value::Object(o) if !o.contains_key("indices") => {
                let kind = o.keys().next().cloned().unwrap_or_default();
                return Err(bad(format!("query type `{kind}` is not supported")));
            }
            q => {
                let q = resolve(inner, q, &self.using, &mut without)?;
                nearest(&q, &without)?
            }
        };
        let fused = query.get("fusion").is_some() || query.get("rrf").is_some();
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
