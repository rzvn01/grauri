//! Payload filters. Filters are parsed once, so mistakes are reported before
//! any data is read.
use crate::index::{Field, FieldIndex, Found, Mask, Numbers};
use crate::limits::tick;
use crate::packed::View;
use crate::payloads::{Moment, Raw};
use crate::text::{Analyzer, Use};
use crate::types::{ApiError, ApiResult, PointId};
use serde_json::{Map, Value};
use std::cell::{OnceCell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub type Payload = Map<String, Value>;

#[derive(Debug, Default)]
pub struct Filter {
    must: Vec<Cond>,
    should: Vec<Cond>,
    must_not: Vec<Cond>,
    min_should: Option<(Vec<Cond>, usize)>,
    /// Slots that were looked at before, for the parts where that was done.
    pub known: Vec<Arc<Known>>,
    /// The filter as it was sent, for parts in other cells. Only kept if there are any.
    sent: Option<Value>,
}

/// Whether filters are kept as they were sent.
pub static KEEP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn kept(v: impl FnOnce() -> Value) -> Option<Value> {
    KEEP.load(std::sync::atomic::Ordering::Relaxed).then(v)
}

/// The slots that passed a filter at some moment.
#[derive(Debug)]
pub struct Known {
    pub generation: u64,
    pub moment: Moment,
    pub passed: Mask,
}

thread_local! {
    /// Results for filters that the current request is going to parse.
    static PREPARED: RefCell<Vec<(Value, Vec<Arc<Known>>)>> = const { RefCell::new(Vec::new()) };
}

type Ready = Vec<(Value, Vec<Arc<Known>>)>;

/// Keeps results for a request that runs in this thread, and what was there before.
pub struct Prepared(Ready);

impl Prepared {
    /// What was found out before a request, for all its filters.
    pub fn new(all: Ready) -> Prepared {
        Prepared(PREPARED.replace(all))
    }
}

impl Drop for Prepared {
    fn drop(&mut self) {
        PREPARED.set(std::mem::take(&mut self.0));
    }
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
pub struct Indexes(pub HashMap<String, FieldIndex>, pub HashMap<String, Arc<Field>>);

pub struct Ctx<'a> {
    pub id: PointId,
    pub has_vector: &'a dyn Fn(&str) -> bool,
    pub schema: &'a HashMap<String, Arc<Field>>,
}

/// What a filter looks at.
pub enum Doc<'a> {
    Here(View<'a>),
    /// Read only if a condition needs it.
    Later(&'a dyn Fn() -> Raw<'a>, OnceCell<Raw<'a>>),
}

impl Doc<'_> {
    fn view(&self) -> View<'_> {
        match self {
            Doc::Here(v) => *v,
            Doc::Later(read, raw) => raw.get_or_init(read).view(),
        }
    }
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

/// A date as seconds since 1970.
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
pub fn hash(id: PointId) -> u64 {
    use std::hash::Hasher;
    let mut h = std::hash::SipHasher::new();
    match id {
        PointId::Num(n) => h.write(&n.to_le_bytes()),
        PointId::Uuid(u) => h.write(u.as_bytes()),
    }
    h.finish()
}

impl Filter {
    /// A filter with one condition.
    pub fn parse_condition(v: &Value) -> ApiResult<Filter> {
        let sent = kept(|| serde_json::json!({ "must": [v] }));
        Ok(Filter { must: vec![Cond::parse(v)?], sent, ..Filter::default() })
    }

    /// Reads a filter of a request. None if there is none.
    pub fn parse(v: Option<&Value>) -> ApiResult<Option<Filter>> {
        match v {
            None | Some(Value::Null) => Ok(None),
            Some(v) => {
                let mut f = Self::parse_one(v)?;
                let known = PREPARED.with_borrow(|all| Some(all.iter().find(|p| p.0 == *v)?.1.clone()));
                f.known = known.unwrap_or_default();
                f.sent = kept(|| v.clone());
                Ok(Some(f))
            }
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
            ..Filter::default()
        })
    }

    /// The filter as it came, for other cells.
    pub fn sent(&self) -> &Value {
        self.sent.as_ref().expect("filters are kept as soon as there are other cells")
    }

    /// Whether any condition looks at the payload.
    pub fn reads(&self) -> bool {
        let some = self.min_should.iter().flat_map(|m| &m.0);
        self.must.iter().chain(&self.should).chain(&self.must_not).chain(some).any(Cond::reads)
    }

    /// Whether any condition is about the vectors of a point.
    pub fn names_vectors(&self) -> bool {
        let some = self.min_should.iter().flat_map(|m| &m.0);
        self.must.iter().chain(&self.should).chain(&self.must_not).chain(some).any(|c| match c {
            Cond::Sub(f) | Cond::Nested(_, f) => f.names_vectors(),
            c => matches!(c, Cond::HasVector(_)),
        })
    }

    /// If a condition that needs no payload already fails.
    pub fn rejects(&self, c: &Ctx) -> bool {
        tick(1);
        self.must.iter().any(|x| match x {
            Cond::Sub(f) => f.rejects(c),
            x => !x.reads() && !x.matches(&Doc::Here(View::nothing()), c),
        })
    }

    /// Whether a point passes, by its payload.
    pub fn matches(&self, p: &Doc, c: &Ctx) -> bool {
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
        let any = |list: &[Cond], limit: usize| {
            list.iter()
                .map(|c| c.find(indexes, limit))
                .reduce(|a, b| a.either(b, limit))
                .unwrap_or(Found::Unknown)
        };
        // Only the shortest lists are of use. A value or word has a single one, so these come
        // first, and collecting the others ends as soon as they are longer. A range may have a
        // list for every slot, so ranges come last.
        let (ranges, others): (Vec<_>, Vec<_>) = self.must.iter().partition(|c| c.range().is_some());
        let (short, long): (Vec<_>, Vec<_>) = others.into_iter().partition(|c| c.has_few_lists());
        let must = short.into_iter().chain(long).fold(Found::Unknown, |found, c| {
            let most = found.limit(limit);
            found.both(c.find(indexes, most))
        });
        let most = must.limit(limit);
        let found = must.both(any(&self.should, most));
        let most = found.limit(limit);
        let some = self.min_should.as_ref().filter(|m| m.1 > 0);
        let found = found.both(some.map_or(Found::Unknown, |m| any(&m.0, most)));
        ranges.into_iter().fold(found, |found, c| {
            let index = c.range().and_then(|key| indexes.0.get(key));
            let most = match &found {
                // Asking the index about each slot of the known lists takes less time than
                // collecting so many.
                Found::Lists(size, _) if index.is_some_and(FieldIndex::answers) => limit.min(size / 8),
                _ => found.limit(limit),
            };
            found.both(c.find(indexes, most))
        })
    }

    /// What the indexes say about single slots, of which there are `slots`. Conditions that match
    /// values need masks. Making one takes work for every slot in it and for its room; `work`
    /// is what is left for them.
    pub fn plan<'a>(&'a self, indexes: &'a Indexes, slots: usize, work: &mut usize) -> Plan<'a> {
        let mut leaves = |list: &'a [Cond], most: usize| -> Vec<Leaf<'a>> {
            list.iter().map(|c| c.leaf(indexes, slots, most, work)).collect()
        };
        // Reading a few payloads takes less time than a mask for most of the slots. If those
        // are the ones that fail, few points are left, and the mask saves more.
        Plan {
            must: leaves(&self.must, slots / 2),
            should: leaves(&self.should, slots / 2),
            must_not: leaves(&self.must_not, slots),
            min_should: self.min_should.as_ref().map(|(conds, n)| (leaves(conds, slots / 2), *n)),
        }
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

/// What the payload indexes say about a filter for one slot, without its payload. There is a
/// leaf for every condition of the filter.
pub struct Plan<'a> {
    must: Vec<Leaf<'a>>,
    should: Vec<Leaf<'a>>,
    must_not: Vec<Leaf<'a>>,
    min_should: Option<(Vec<Leaf<'a>>, usize)>,
}

enum Leaf<'a> {
    /// A range, answered by the number of the slot.
    Numbers(Numbers<'a>),
    /// The slots with one of the values of a match, and how long the lists were.
    Listed(Arc<Mask>, usize),
    Sub(Plan<'a>),
    /// The payload has to be read.
    Ask,
}

impl Leaf<'_> {
    fn check(&self, slot: u32, replaced: &Mask) -> Option<bool> {
        match self {
            Leaf::Numbers(n) => n.check(slot),
            Leaf::Listed(mask, _) if !mask.has(slot) => Some(false),
            // The lists keep the values of a payload that was replaced.
            Leaf::Listed(..) => (!replaced.has(slot)).then_some(true),
            Leaf::Sub(plan) => plan.check(slot, replaced),
            Leaf::Ask => None,
        }
    }
}

impl Plan<'_> {
    /// Whether the slot passes, as `Filter::matches` says for its payload. None if the
    /// payload has to be read. `replaced` has the slots whose payload was replaced.
    pub fn check(&self, slot: u32, replaced: &Mask) -> Option<bool> {
        let mut open = false;
        for l in &self.must {
            match l.check(slot, replaced) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => open = true,
            }
        }
        for l in &self.must_not {
            match l.check(slot, replaced) {
                Some(true) => return Some(false),
                Some(false) => {}
                None => open = true,
            }
        }
        if !self.should.is_empty() {
            let mut asks = false;
            let yes = self.should.iter().any(|l| {
                let said = l.check(slot, replaced);
                asks |= said.is_none();
                said == Some(true)
            });
            if !yes && !asks {
                return Some(false);
            }
            open |= !yes;
        }
        if let Some((conds, n)) = &self.min_should {
            let (mut yes, mut asks) = (0, 0);
            for l in conds {
                match l.check(slot, replaced) {
                    Some(true) => yes += 1,
                    Some(false) => {}
                    None => asks += 1,
                }
            }
            if yes + asks < *n {
                return Some(false);
            }
            open |= yes < *n;
        }
        (!open).then_some(true)
    }

    /// A mask with every slot that can pass, if one was made from lists of at most this length.
    pub fn mask(&self, most: usize) -> Option<&Arc<Mask>> {
        self.must.iter().find_map(|l| match l {
            Leaf::Listed(mask, size) if *size <= most => Some(mask),
            _ => None,
        })
    }

    /// How many conditions `check` may ask.
    pub fn leaves(&self) -> usize {
        let some = self.min_should.iter().flat_map(|m| &m.0);
        let all = self.must.iter().chain(&self.should).chain(&self.must_not).chain(some);
        all.map(|l| if let Leaf::Sub(plan) = l { 1 + plan.leaves() } else { 1 }).sum()
    }

    /// Whether every condition is a range that an index answers.
    pub fn only(&self) -> bool {
        let some = self.min_should.iter().flat_map(|m| &m.0);
        self.must.iter().chain(&self.should).chain(&self.must_not).chain(some).all(|l| match l {
            Leaf::Numbers(_) => true,
            Leaf::Sub(plan) => plan.only(),
            _ => false,
        })
    }
}

impl Cond {
    fn reads(&self) -> bool {
        match self {
            Cond::Sub(f) => f.reads(),
            Cond::HasId(_) | Cond::HasVector(_) | Cond::Slice { .. } => false,
            _ => true,
        }
    }

    /// The field, if this is a range.
    fn range(&self) -> Option<&str> {
        match self {
            Cond::Field(key, Test::Range(_) | Test::Dates(_)) => Some(key),
            _ => None,
        }
    }

    fn has_few_lists(&self) -> bool {
        matches!(self, Cond::Field(_, Test::Any(_) | Test::Text { .. }))
    }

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

    /// See `Filter::plan`. A mask is only made for up to `most` slots.
    fn leaf<'a>(&'a self, indexes: &'a Indexes, slots: usize, most: usize, work: &mut usize) -> Leaf<'a> {
        let (key, test) = match self {
            Cond::Sub(f) => return Leaf::Sub(f.plan(indexes, slots, work)),
            Cond::Field(key, test) => (key, test),
            _ => return Leaf::Ask,
        };
        let Some(index) = indexes.0.get(key) else { return Leaf::Ask };
        if let Some(limits) = index.numbers(test) {
            return Leaf::Numbers(limits);
        }
        // This also limits how many there are: a million allows for 2 MB of masks.
        let Some(left) = work.checked_sub(slots / 16 + 1) else { return Leaf::Ask };
        let Some((size, lists)) = index.having(test, most.min(left)) else { return Leaf::Ask };
        *work = left - size;
        Leaf::Listed(Arc::new(Mask::new(slots, &lists)), size)
    }

    fn parse(v: &Value) -> ApiResult<Cond> {
        let obj = v.as_object().ok_or_else(|| bad("condition must be an object"))?;
        let key_of = |v: &Value| {
            let k = v["key"].as_str().ok_or_else(|| bad("condition needs a key"))?;
            Ok::<_, ApiError>(k.to_string())
        };
        if let Some(x) = obj.get("is_empty").filter(|x| x.is_object() || !obj.contains_key("key")) {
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
        only(obj, &[&["key", "is_empty", "is_null"], &tests[..]].concat(), "condition")?;
        let mut given = tests.iter().filter_map(|t| Some((*t, obj.get(*t).filter(|x| !x.is_null())?)));
        // A condition on a field can also say with true or false whether the field is empty or
        // null. The translation of gRPC reads the two in the same order.
        let flag = |name: &str| match obj.get(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(*b)),
            Some(_) => Err(bad(format!("`{name}` in the condition on `{key}` must be true or false"))),
        };
        let (empty, null) = (flag("is_empty")?, flag("is_null")?);
        if empty.is_some() || null.is_some() {
            if given.next().is_some() {
                return Err(bad(format!("condition on `{key}` must have exactly one test")));
            }
            let kind = match (empty, null) {
                (Some(true), _) => "is_empty",
                (_, Some(true)) => "is_null",
                (Some(_), _) => "is_empty",
                _ => "is_null",
            };
            let plain = serde_json::json!({kind: {"key": key}});
            if empty == Some(true) || null == Some(true) {
                return Cond::parse(&plain);
            }
            return Ok(Cond::Sub(Filter::parse_one(&serde_json::json!({"must_not": [plain]}))?));
        }
        let (kind, x) = given.next().ok_or_else(|| bad(format!("condition on `{key}` has no test")))?;
        if given.next().is_some() {
            return Err(bad(format!("condition on `{key}` must have exactly one test")));
        }
        Ok(Cond::Field(key, Test::parse(kind, x)?))
    }

    fn matches(&self, p: &Doc, c: &Ctx) -> bool {
        match self {
            Cond::Field(key, test) => {
                test.matches(&p.view().at(key), c.schema.get(key).and_then(|f| f.analyzer.as_ref()))
            }
            Cond::IsEmpty(key) => {
                let empty = |v: View| v.as_list().is_some_and(|mut list| list.next().is_none());
                p.view().at(key).into_iter().all(|v| v.is_null() || empty(v))
            }
            Cond::IsNull(key) => p.view().at(key).into_iter().any(|v| v.each().any(View::is_null)),
            Cond::HasId(ids) => ids.contains(&c.id),
            Cond::HasVector(name) => (c.has_vector)(name),
            Cond::Slice { total, index } => hash(c.id) % total == *index,
            Cond::Nested(key, f) => {
                let all = p.view().at(key).into_iter().flat_map(View::each);
                all.into_iter().any(|v| v.is_object() && f.matches(&Doc::Here(v), c))
            }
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

/// Whether a number is in a range: above, from, below, up to.
pub fn inside(b: &[Option<f64>; 4], x: f64) -> bool {
    b[0].is_none_or(|v| x > v)
        && b[1].is_none_or(|v| x >= v)
        && b[2].is_none_or(|v| x < v)
        && b[3].is_none_or(|v| x <= v)
}

fn geo(v: &Value) -> Option<(f64, f64)> {
    Some((v.get("lat")?.as_f64()?, v.get("lon")?.as_f64()?))
}

fn place(v: View) -> Option<(f64, f64)> {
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

    fn matches(&self, found: &[View], analyzer: Option<&Analyzer>) -> bool {
        if let Test::Count(b) = self {
            let count = |v: &View| if v.is_null() { 0.0 } else { v.each().count() as f64 };
            return if found.is_empty() { inside(b, 0.0) } else { found.iter().any(|v| inside(b, count(v))) };
        }
        // Such conditions can be long themselves.
        tick(match self {
            Test::Any(list) | Test::Except(list) => list.len() / 8,
            Test::Polygon(rings) => rings.iter().map(Vec::len).sum::<usize>() / 8,
            Test::Text { text, .. } => text.len() / 4,
            _ => 0,
        });
        found.iter().flat_map(|v| v.each()).any(|v| match self {
            Test::Any(list) => list.iter().any(|x| v.is(x)),
            Test::Except(list) => !v.is_null() && !list.iter().any(|x| v.is(x)),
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
                place(v).is_some_and(|p| within(&rings[0], p) && !rings[1..].iter().any(|r| within(r, p)))
            }
            Test::Range(b) => v.as_f64().is_some_and(|x| inside(b, x)),
            Test::Dates(b) => v.as_str().and_then(parse_date).is_some_and(|x| inside(b, x)),
            Test::Box { left, right, top, bottom } => place(v).is_some_and(|(lat, lon)| {
                let across =
                    if left <= right { lon > *left && lon < *right } else { lon > *left || lon < *right };
                lat < *top && lat > *bottom && across
            }),
            Test::Radius { lat, lon, meters } => {
                place(v).is_some_and(|(a, b)| haversine(*lat, *lon, a, b) < *meters)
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

/// Metres between two places on the earth.
pub fn haversine(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let half = |d: f64| (d / 2.0).sin().powi(2);
    let a = half(p2 - p1) + p1.cos() * p2.cos() * half((lon2 - lon1).to_radians());
    2.0 * 6_371_008.8 * a.sqrt().min(1.0).asin()
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::index::COLLECTED;
    use crate::packed::pack;
    use serde_json::json;

    pub fn pick(seed: &mut u64, n: usize) -> usize {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        (*seed >> 20) as usize % n
    }

    fn one<T: Clone>(seed: &mut u64, of: &[T]) -> T {
        of[pick(seed, of.len())].clone()
    }

    /// A condition on a field with an index or without one, or a filter of its own.
    fn cond(s: &mut u64, depth: usize) -> Value {
        let numbers = [json!(0), json!(1), json!(2), json!(1.5)];
        match pick(s, if depth > 0 { 9 } else { 8 }) {
            0 => json!({"key": "k", "match": {"any": [one(s, &["a", "b", "c"])]}}),
            1 => json!({"key": "b", "match": {"value": pick(s, 2) == 0}}),
            2 => json!({"key": one(s, &["n", "m"]), "match": {"any": [pick(s, 3), pick(s, 3)]}}),
            3 => json!({"key": one(s, &["n", "x", "m"]), "match": {"value": one(s, &numbers)}}),
            4 | 5 => {
                let mut range = Map::new();
                for side in ["gt", "gte", "lt", "lte"] {
                    if pick(s, 3) == 0 {
                        range.insert(side.into(), one(s, &numbers));
                    }
                }
                json!({"key": one(s, &["n", "x", "m"]), "range": range})
            }
            6 => json!({"is_empty": {"key": one(s, &["k", "x"])}}),
            7 => {
                let inner = json!({"must": [{"key": "n", "match": {"value": pick(s, 3)}}]});
                json!({"nested": {"key": "o", "filter": inner}})
            }
            _ => filter(s, depth - 1),
        }
    }

    /// Lists of conditions may be empty, and more may be asked for than there are.
    pub fn filter(s: &mut u64, depth: usize) -> Value {
        let mut f = Map::new();
        for part in ["must", "should", "must_not"] {
            if pick(s, 2) == 0 {
                let conds: Vec<Value> = (0..pick(s, 3)).map(|_| cond(s, depth)).collect();
                f.insert(part.into(), conds.into());
            }
        }
        if pick(s, 4) == 0 {
            let conds: Vec<Value> = (0..1 + pick(s, 3)).map(|_| cond(s, depth)).collect();
            f.insert("min_should".into(), json!({"conditions": conds, "min_count": pick(s, 4)}));
        }
        Value::Object(f)
    }

    /// `m` is for a field without an index, `o` for conditions on objects in a list.
    pub fn payload(s: &mut u64) -> Payload {
        let numbers =
            [json!(0), json!(1), json!(2), json!(2.0), json!(1.5), json!([0, 2]), json!(null), json!("1")];
        let words = [json!("a"), json!("b"), json!("c"), json!(["a", "b"]), json!(1), json!(null)];
        let payload = json!({
            "n": one(s, &numbers), "x": one(s, &numbers), "m": one(s, &numbers),
            "k": one(s, &words), "b": pick(s, 3) == 0,
            "o": [{"n": pick(s, 3)}, {"n": pick(s, 3)}],
        });
        serde_json::from_value(payload).unwrap()
    }

    /// Whatever a plan says about a slot, its payload says the same.
    #[test]
    fn a_plan_says_what_the_payload_says() {
        let s = &mut 11u64;
        let mut indexes = Indexes(HashMap::new(), HashMap::new());
        for (path, kind) in [("n", "integer"), ("x", "float"), ("k", "keyword"), ("b", "bool")] {
            let field = Field::new(&json!(kind)).unwrap();
            indexes.0.insert(path.to_string(), FieldIndex::new(&field));
            indexes.1.insert(path.to_string(), Arc::new(field));
        }
        let (mut payloads, mut replaced) = (Vec::<Vec<u8>>::new(), Mask::default());
        for step in 0..1500 {
            let raw = pack(&payload(s));
            // Every fourth payload takes the place of an older one, whose values stay in the lists.
            let slot = if step % 4 == 3 { pick(s, payloads.len()) } else { payloads.len() };
            if slot < payloads.len() {
                replaced.add(slot as u32);
                payloads[slot] = raw;
            } else {
                payloads.push(raw);
            }
            let Indexes(all, fields) = &mut indexes;
            for (path, index) in all.iter_mut() {
                index.add(slot as u32, View::new(&payloads[slot]), path, &fields[path]);
            }
        }
        let (mut sure, mut asked, mut more) = (0, 0, 0);
        for _ in 0..400 {
            let sent = filter(s, 2);
            let f = Filter::parse(Some(&sent)).unwrap().unwrap();
            // Without masks, with one or two, and with all of them.
            let plans = [0, 1200, usize::MAX].map(|mut work| f.plan(&indexes, payloads.len(), &mut work));
            for (slot, raw) in payloads.iter().enumerate() {
                let ctx =
                    Ctx { id: PointId::Num(slot as u64), has_vector: &|_: &str| false, schema: &indexes.1 };
                let right = f.matches(&Doc::Here(View::new(raw)), &ctx);
                let said = plans.each_ref().map(|p| p.check(slot as u32, &replaced));
                for yes in said.into_iter().flatten() {
                    assert_eq!(yes, right, "{sent} for slot {slot}");
                }
                sure += said[0].is_some() as usize;
                asked += said[2].is_none() as usize;
                more += (said[0].is_none() && said[2].is_some()) as usize;
            }
        }
        assert!(sure > 50_000 && asked > 50_000 && more > 20_000, "{sure} {asked} {more}");
    }

    /// Beside a match with few slots, the lists of a long range are not collected.
    #[test]
    fn long_lists_are_given_up_early() {
        let mut indexes = Indexes(HashMap::new(), HashMap::new());
        for (path, kind) in [("n", "integer"), ("x", "float"), ("y", "float")] {
            let field = Field::new(&json!(kind)).unwrap();
            let mut index = FieldIndex::new(&field);
            for slot in 0..20_000 {
                let several = json!([slot, slot + 20_000]);
                let raw = pack(json!({"n": slot % 10, "x": slot, "y": several}).as_object().unwrap());
                index.add(slot, View::new(&raw), path, &field);
            }
            indexes.0.insert(path.to_string(), index);
        }
        let range = |below: usize| json!({"key": "x", "range": {"lt": below}});
        let value = json!({"key": "n", "match": {"value": 3}});
        let two = json!([value, {"key": "n", "match": {"value": 4}}]);
        let some = |conditions: Value| json!({"conditions": conditions, "min_count": 1});
        // The index does not answer for points with several numbers, so the shorter lists count.
        let several = json!({"key": "y", "range": {"lt": 1000}});
        for (sent, size, collected) in [
            (json!({"must": [range(15_000), value]}), 2000, 252),
            (json!({"must": [range(100), value]}), 100, 101),
            (json!({"must": [several, value]}), 1000, 1001),
            (json!({"must": [value], "should": [range(15_000)]}), 2000, 2002),
            (json!({"must": [value], "min_should": some(range(15_000))}), 2000, 2002),
            (json!({"must": [range(15_000)], "should": two}), 4000, 503),
            (json!({"must": [range(15_000)], "min_should": some(two.clone())}), 4000, 503),
            (json!({"must": [range(15_000), {"should": two}]}), 4000, 503),
            (json!({"must": [range(15_000)]}), 15_000, 15_000),
        ] {
            let before = COLLECTED.get();
            let f = Filter::parse(Some(&sent)).unwrap().unwrap();
            let Found::Lists(found, _) = f.find(&indexes, 20_000) else { panic!("{sent}") };
            assert_eq!((found, COLLECTED.get() - before), (size, collected), "{sent}");
        }
    }
}
