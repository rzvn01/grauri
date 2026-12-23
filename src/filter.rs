//! Payload filters. Filters are parsed once, so mistakes are reported before
//! any data is read.
use crate::index::{Field, FieldIndex, Found, Numbers};
use crate::limits::tick;
use crate::text::{Analyzer, Use};
use crate::types::{ApiError, ApiResult, PointId};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};

pub type Payload = Map<String, Value>;

#[derive(Debug, Default)]
pub struct Filter {
    must: Vec<Cond>,
    should: Vec<Cond>,
    must_not: Vec<Cond>,
    min_should: Option<(Vec<Cond>, usize)>,
}

#[derive(Debug)]
enum Cond {
    Field(String, Test),
    IsEmpty(String),
    IsNull(String),
    HasId(HashSet<PointId>),
    HasVector(String),
    /// One of `total` equal parts of all points, by a hash of the id.
    Slice {
        total: u64,
        index: u64,
    },
    Nested(String, Filter),
    Sub(Filter),
}

#[derive(Debug)]
pub enum Test {
    Any(Vec<Value>),
    Except(Vec<Value>),
    Text { text: String, any: bool, phrase: bool },
    Prefix(String),
    Substring(String),
    Polygon(Vec<Vec<(f64, f64)>>),
    Range([Option<f64>; 4]),
    Dates([Option<f64>; 4]),
    Count([Option<f64>; 4]),
    Box { left: f64, right: f64, top: f64, bottom: f64 },
    Radius { lat: f64, lon: f64, meters: f64 },
}

/// Indexes and settings by payload path.
pub struct Indexes(pub HashMap<String, FieldIndex>, pub HashMap<String, Field>);

pub struct Ctx<'a> {
    pub id: PointId,
    pub has_vector: &'a dyn Fn(&str) -> bool,
    pub schema: &'a HashMap<String, Field>,
}

fn bad(msg: impl Into<String>) -> ApiError {
    ApiError::BadRequest(msg.into())
}

fn only(obj: &Map<String, Value>, known: &[&str], what: &str) -> ApiResult<()> {
    match obj.iter().find(|(k, v)| !known.contains(&k.as_str()) && !v.is_null()) {
        Some((k, _)) => Err(bad(format!("{what}: `{k}` is not supported"))),
        None => Ok(()),
    }
}

pub fn parse_date(s: &str) -> Option<f64> {
    use chrono::{DateTime, NaiveDate, NaiveDateTime};
    let micros = |t: i64| t as f64 / 1e6;
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(micros(t.timestamp_micros()));
    }
    for f in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, f) {
            return Some(micros(t.and_utc().timestamp_micros()));
        }
    }
    let day = NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
    Some(micros(day.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros()))
}

/// SipHash-2-4 with a key of zeros, the same on every machine and version.
#[allow(deprecated)] // The successor promises no fixed algorithm.
fn hash(id: PointId) -> u64 {
    use std::hash::Hasher;
    let mut h = std::hash::SipHasher::new();
    match id {
        PointId::Num(n) => h.write(&n.to_le_bytes()),
        PointId::Uuid(u) => h.write(u.as_bytes()),
    }
    h.finish()
}

impl Filter {
    pub fn parse_condition(v: &Value) -> ApiResult<Filter> {
        Ok(Filter { must: vec![Cond::parse(v)?], ..Filter::default() })
    }

    pub fn parse(v: Option<&Value>) -> ApiResult<Option<Filter>> {
        match v {
            None | Some(Value::Null) => Ok(None),
            Some(v) => Self::parse_one(v).map(Some),
        }
    }

    fn parse_one(v: &Value) -> ApiResult<Filter> {
        let obj = v.as_object().ok_or_else(|| bad("filter must be an object"))?;
        only(obj, &["must", "should", "must_not", "min_should"], "filter")?;
        let list = |v: Option<&Value>| -> ApiResult<Vec<Cond>> {
            match v {
                None | Some(Value::Null) => Ok(Vec::new()),
                Some(Value::Array(a)) => a.iter().map(Cond::parse).collect(),
                Some(one) => Ok(vec![Cond::parse(one)?]),
            }
        };
        let min_should = match obj.get("min_should").filter(|m| !m.is_null()) {
            None => None,
            Some(m) => {
                let count = m["min_count"].as_u64().ok_or_else(|| bad("min_should needs min_count"))?;
                Some((list(m.get("conditions"))?, count as usize))
            }
        };
        Ok(Filter {
            must: list(obj.get("must"))?,
            should: list(obj.get("should"))?,
            must_not: list(obj.get("must_not"))?,
            min_should,
        })
    }

    pub fn matches(&self, p: &Payload, c: &Ctx) -> bool {
        tick(1 + self.must.len() + self.must_not.len() + self.should.len());
        self.must.iter().all(|x| x.matches(p, c))
            && !self.must_not.iter().any(|x| x.matches(p, c))
            && (self.should.is_empty() || self.should.iter().any(|x| x.matches(p, c)))
            && self
                .min_should
                .as_ref()
                .is_none_or(|(conds, n)| conds.iter().filter(|x| x.matches(p, c)).take(*n).count() == *n)
    }
}

impl Filter {
    /// Slots that may match, from the payload indexes.
    pub fn find<'a>(&self, indexes: &'a Indexes, limit: usize) -> Found<'a> {
        let any = |list: &[Cond]| {
            list.iter()
                .map(|c| c.find(indexes, limit))
                .reduce(|a, b| a.either(b, limit))
                .unwrap_or(Found::Unknown)
        };
        let must = self.must.iter().map(|c| c.find(indexes, limit)).fold(Found::Unknown, Found::both);
        let some = self.min_should.as_ref().filter(|m| m.1 > 0).map_or(Found::Unknown, |m| any(&m.0));
        must.both(any(&self.should)).both(some)
    }

    /// Conditions that all have to hold and need no payload, and whether these are all.
    pub fn numbers<'a>(&'a self, indexes: &'a Indexes, out: &mut Vec<Numbers<'a>>) -> bool {
        let mut all = self.must_not.is_empty() && self.should.is_empty() && self.min_should.is_none();
        for c in &self.must {
            match c {
                Cond::Sub(f) => all &= f.numbers(indexes, out),
                Cond::Field(key, test) => match indexes.0.get(key).and_then(|i| i.numbers(test)) {
                    Some(n) => out.push(n),
                    None => all = false,
                },
                _ => all = false,
            }
        }
        all
    }

    /// If every slot from `find` matches, as long as its payload is the one that was
    /// indexed: how many lists there may be. `find` keeps one of several conditions, so
    /// there may only be one.
    pub fn exact(&self, indexes: &Indexes) -> Option<usize> {
        if !self.must_not.is_empty() || self.min_should.is_some() {
            return None;
        }
        match (&self.must[..], &self.should[..]) {
            ([c], []) => c.exact(indexes),
            ([], some) if !some.is_empty() => some.iter().map(|c| c.exact(indexes)).sum(),
            _ => None,
        }
    }
}

impl Cond {
    fn find<'a>(&self, indexes: &'a Indexes, limit: usize) -> Found<'a> {
        match self {
            Cond::Field(key, test) => indexes.0.get(key).map_or(Found::Unknown, |i| {
                i.find(test, limit, indexes.1.get(key).and_then(|f| f.analyzer.as_ref()))
            }),
            Cond::Sub(f) => f.find(indexes, limit),
            _ => Found::Unknown,
        }
    }

    fn exact(&self, indexes: &Indexes) -> Option<usize> {
        match self {
            Cond::Field(key, test) => indexes.0.get(key).and_then(|i| i.exact(test)),
            Cond::Sub(f) => f.exact(indexes),
            _ => None,
        }
    }

    fn parse(v: &Value) -> ApiResult<Cond> {
        let obj = v.as_object().ok_or_else(|| bad("condition must be an object"))?;
        let key_of = |v: &Value| {
            let k = v["key"].as_str().ok_or_else(|| bad("condition needs a key"))?;
            Ok::<_, ApiError>(k.to_string())
        };
        if let Some(x) = obj.get("is_empty") {
            return Ok(Cond::IsEmpty(key_of(x)?));
        }
        if let Some(x) = obj.get("is_null").filter(|x| x.is_object()) {
            return Ok(Cond::IsNull(key_of(x)?));
        }
        if let Some(x) = obj.get("has_id") {
            let ids = x.as_array().ok_or_else(|| bad("has_id must be a list"))?;
            return Ok(Cond::HasId(ids.iter().map(PointId::parse).collect::<ApiResult<_>>()?));
        }
        if let Some(x) = obj.get("has_vector") {
            return Ok(Cond::HasVector(x.as_str().unwrap_or_default().to_string()));
        }
        if let Some(x) = obj.get("slice") {
            let part = |k: &str| x[k].as_u64().filter(|n| *n <= u32::MAX as u64);
            let (Some(total), Some(index)) = (part("total"), part("index")) else {
                return Err(bad("`slice` needs `total` and `index`"));
            };
            if index >= total {
                return Err(bad("the `index` of a slice must be less than `total`"));
            }
            return Ok(Cond::Slice { total, index });
        }
        if let Some(x) = obj.get("nested") {
            let inner = Filter::parse_one(x.get("filter").unwrap_or(&Value::Null))?;
            return Ok(Cond::Nested(key_of(x)?.trim_end_matches("[]").to_string(), inner));
        }
        if !obj.contains_key("key") {
            return Ok(Cond::Sub(Filter::parse_one(v)?));
        }
        let key = key_of(v)?;
        let tests = ["match", "range", "values_count", "geo_bounding_box", "geo_radius", "geo_polygon"];
        only(obj, &[&["key"], &tests[..]].concat(), "condition")?;
        let mut given = tests.iter().filter_map(|t| Some((*t, obj.get(*t).filter(|x| !x.is_null())?)));
        let (kind, x) = given.next().ok_or_else(|| bad(format!("condition on `{key}` has no test")))?;
        if given.next().is_some() {
            return Err(bad(format!("condition on `{key}` must have exactly one test")));
        }
        Ok(Cond::Field(key, Test::parse(kind, x)?))
    }

    fn matches(&self, p: &Payload, c: &Ctx) -> bool {
        match self {
            Cond::Field(key, test) => {
                test.matches(&values_at(p, key), c.schema.get(key).and_then(|f| f.analyzer.as_ref()))
            }
            Cond::IsEmpty(key) => values_at(p, key).iter().all(|v| match v {
                Value::Null => true,
                Value::Array(a) => a.is_empty(),
                _ => false,
            }),
            Cond::IsNull(key) => values_at(p, key).iter().any(|v| match v {
                Value::Null => true,
                Value::Array(a) => a.iter().any(Value::is_null),
                _ => false,
            }),
            Cond::HasId(ids) => ids.contains(&c.id),
            Cond::HasVector(name) => (c.has_vector)(name),
            Cond::Slice { total, index } => hash(c.id) % total == *index,
            Cond::Nested(key, f) => values_at(p, key).iter().flat_map(|v| flat(v)).any(|v| match v {
                Value::Object(o) => f.matches(o, c),
                _ => false,
            }),
            Cond::Sub(f) => f.matches(p, c),
        }
    }
}

fn bounds(v: &Value, conv: impl Fn(&Value) -> Option<f64>) -> ApiResult<[Option<f64>; 4]> {
    let mut out = [None; 4];
    for (slot, k) in out.iter_mut().zip(["gt", "gte", "lt", "lte"]) {
        if let Some(x) = v.get(k).filter(|x| !x.is_null()) {
            *slot = Some(conv(x).ok_or_else(|| bad(format!("invalid `{k}` in range")))?);
        }
    }
    Ok(out)
}

pub fn inside(b: &[Option<f64>; 4], x: f64) -> bool {
    b[0].is_none_or(|v| x > v)
        && b[1].is_none_or(|v| x >= v)
        && b[2].is_none_or(|v| x < v)
        && b[3].is_none_or(|v| x <= v)
}

fn geo(v: &Value) -> Option<(f64, f64)> {
    Some((v.get("lat")?.as_f64()?, v.get("lon")?.as_f64()?))
}

impl Test {
    fn parse(kind: &str, x: &Value) -> ApiResult<Test> {
        let point = |v: &Value| geo(v).ok_or_else(|| bad("geo point needs lat and lon"));
        Ok(match kind {
            "match" => {
                let obj = x.as_object().ok_or_else(|| bad("match must be an object"))?;
                let (k, v) = obj.iter().next().ok_or_else(|| bad("match is empty"))?;
                let list = || v.as_array().cloned().ok_or_else(|| bad("match needs a list"));
                let text = |any, phrase| {
                    let text = v.as_str().ok_or_else(|| bad("match needs a text"))?.to_string();
                    Ok::<_, ApiError>(Test::Text { text, any, phrase })
                };
                match k.as_str() {
                    "value" => Test::Any(vec![v.clone()]),
                    "any" => Test::Any(list()?),
                    "except" => Test::Except(list()?),
                    "text" => text(false, false)?,
                    "text_any" => text(true, false)?,
                    "phrase" => text(false, true)?,
                    "prefix" => Test::Prefix(v.as_str().ok_or_else(|| bad("match needs a text"))?.into()),
                    "substring" => {
                        Test::Substring(v.as_str().ok_or_else(|| bad("match needs a text"))?.into())
                    }
                    _ => return Err(bad(format!("match: `{k}` is not supported"))),
                }
            }
            "range" => {
                let text = ["gt", "gte", "lt", "lte"].iter().any(|k| x[*k].is_string());
                if text {
                    Test::Dates(bounds(x, |v| parse_date(v.as_str()?))?)
                } else {
                    Test::Range(bounds(x, Value::as_f64)?)
                }
            }
            "values_count" => Test::Count(bounds(x, Value::as_f64)?),
            "geo_polygon" => {
                let ring = |r: &Value| -> ApiResult<Vec<(f64, f64)>> {
                    let p: Vec<_> =
                        r["points"].as_array().into_iter().flatten().map(point).collect::<ApiResult<_>>()?;
                    if p.len() < 4 || p.first() != p.last() {
                        return Err(bad("a polygon ring needs at least 4 points and must be closed"));
                    }
                    Ok(p)
                };
                let mut rings = vec![ring(&x["exterior"])?];
                for r in x["interiors"].as_array().into_iter().flatten() {
                    rings.push(ring(r)?);
                }
                Test::Polygon(rings)
            }
            "geo_bounding_box" => {
                let (top, left) = point(&x["top_left"])?;
                let (bottom, right) = point(&x["bottom_right"])?;
                Test::Box { left, right, top, bottom }
            }
            _ => {
                let (lat, lon) = point(&x["center"])?;
                let meters = x["radius"].as_f64().ok_or_else(|| bad("geo_radius needs a radius"))?;
                Test::Radius { lat, lon, meters }
            }
        })
    }

    fn matches(&self, found: &[&Value], analyzer: Option<&Analyzer>) -> bool {
        if let Test::Count(b) = self {
            let count = |v: &&Value| match v {
                Value::Null => 0.0,
                Value::Array(a) => a.len() as f64,
                _ => 1.0,
            };
            return if found.is_empty() { inside(b, 0.0) } else { found.iter().any(|v| inside(b, count(v))) };
        }
        // Such conditions can be long themselves.
        tick(match self {
            Test::Any(list) | Test::Except(list) => list.len() / 8,
            Test::Polygon(rings) => rings.iter().map(Vec::len).sum::<usize>() / 8,
            Test::Text { text, .. } => text.len() / 4,
            _ => 0,
        });
        found.iter().flat_map(|v| flat(v)).any(|v| match self {
            Test::Any(list) => list.iter().any(|x| same(x, v)),
            Test::Except(list) => !v.is_null() && !list.iter().any(|x| same(x, v)),
            Test::Text { text, any, phrase } => v.as_str().is_some_and(|s| match analyzer {
                Some(a) => {
                    let want = a.terms(text, Use::Filter);
                    let have = a.terms(s, Use::Document);
                    if want.is_empty() {
                        false
                    } else if *phrase {
                        have.windows(want.len()).any(|w| w == want)
                    } else if *any {
                        want.iter().any(|t| have.contains(t))
                    } else {
                        want.iter().all(|t| have.contains(t))
                    }
                }
                _ if *any => text.split_whitespace().any(|t| s.contains(t)),
                _ => s.contains(text.as_str()),
            }),
            Test::Prefix(t) => v.as_str().is_some_and(|s| s.starts_with(t.as_str())),
            Test::Substring(t) => v.as_str().is_some_and(|s| s.contains(t.as_str())),
            Test::Polygon(rings) => {
                geo(v).is_some_and(|p| within(&rings[0], p) && !rings[1..].iter().any(|r| within(r, p)))
            }
            Test::Range(b) => v.as_f64().is_some_and(|x| inside(b, x)),
            Test::Dates(b) => v.as_str().and_then(parse_date).is_some_and(|x| inside(b, x)),
            Test::Box { left, right, top, bottom } => geo(v).is_some_and(|(lat, lon)| {
                let across =
                    if left <= right { lon > *left && lon < *right } else { lon > *left || lon < *right };
                lat < *top && lat > *bottom && across
            }),
            Test::Radius { lat, lon, meters } => {
                geo(v).is_some_and(|(a, b)| haversine(*lat, *lon, a, b) < *meters)
            }
            Test::Count(_) => false,
        })
    }
}

/// Even-odd rule on plain coordinates.
fn within(ring: &[(f64, f64)], (lat, lon): (f64, f64)) -> bool {
    let crosses = |w: &&[(f64, f64)]| {
        let ((a, x), (b, y)) = (w[0], w[1]);
        (a > lat) != (b > lat) && lon < (y - x) * (lat - a) / (b - a) + x
    };
    ring.windows(2).filter(crosses).count() % 2 == 1
}

pub fn haversine(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let half = |d: f64| (d / 2.0).sin().powi(2);
    let a = half(p2 - p1) + p1.cos() * p2.cos() * half((lon2 - lon1).to_radians());
    2.0 * 6_371_008.8 * a.sqrt().min(1.0).asin()
}

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            x == y || (x.is_f64() || y.is_f64()) && x.as_f64() == y.as_f64()
        }
        _ => a == b,
    }
}

fn flat(v: &Value) -> &[Value] {
    match v {
        Value::Array(a) => a,
        one => std::slice::from_ref(one),
    }
}

/// Values at a path such as `a.b`, `a[].b` or `a[0]`.
pub fn values_at<'a>(p: &'a Payload, path: &str) -> Vec<&'a Value> {
    if path.len() > 64 {
        tick(path.len() / 16);
    }
    if let Some(v) = p.get(path) {
        return vec![v];
    }
    let mut parts = path.split('.');
    let mut now: Vec<&Value> = Vec::new();
    let (name, index) = split_index(parts.next().unwrap_or(""));
    if let Some(v) = p.get(name.trim_matches('"')) {
        pick(v, index, &mut now);
    }
    for part in parts {
        let (name, index) = split_index(part);
        let mut next = Vec::new();
        for v in now {
            if let Some(v) = v.get(name.trim_matches('"')) {
                pick(v, index, &mut next);
            }
        }
        now = next;
    }
    now
}

fn split_index(part: &str) -> (&str, Option<&str>) {
    match part.strip_suffix(']').and_then(|p| p.split_once('[')) {
        Some((name, index)) => (name, Some(index)),
        None => (part, None),
    }
}

fn pick<'a>(v: &'a Value, index: Option<&str>, out: &mut Vec<&'a Value>) {
    match (index, v) {
        (None, v) => out.push(v),
        (Some(""), Value::Array(a)) => out.extend(a),
        (Some(i), Value::Array(a)) => out.extend(i.parse().ok().and_then(|i: usize| a.get(i))),
        _ => {}
    }
}
