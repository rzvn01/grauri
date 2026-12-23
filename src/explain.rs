//! Why a point is missing from the result of a query. The query runs as usual, then the
//! point is compared with every other one.
use crate::collection::{prepare, Allowed, Inner, SearchParams};
use crate::db::Db;
use crate::filter::Filter;
use crate::limits::{spend, tick, weight};
use crate::packed::View;
use crate::query::{count_of, look_up, named, parts_of, pool_of, Request, Scored};
use crate::types::{ApiError, ApiResult, PointId, Vector};
use serde_json::{json, Value};
use std::cell::Cell;
use std::collections::HashSet;

/// How a request is run.
#[derive(Clone, Copy)]
pub enum Mode<'a> {
    Normal,
    /// Without the index.
    Complete,
    /// Exactly, only to find the place of one point.
    Watch(&'a Watch),
}

/// The exact place of one point.
#[derive(Default)]
pub struct Watch {
    slot: u32,
    seen: Cell<Option<Seen>>,
}

#[derive(Clone, Copy)]
struct Seen {
    /// None if the point has nothing to compare.
    score: Option<f32>,
    better: usize,
    /// Points with the same score, this one included if it passes the filter.
    equal: usize,
    compared: usize,
    smaller_is_better: bool,
}

impl Watch {
    /// The others are only counted, so this needs no memory for them.
    pub fn rank(
        &self,
        inner: &Inner,
        using: &str,
        examples: &[Vector],
        allowed: &Allowed,
        score: impl Fn(&[f32]) -> f32,
    ) -> ApiResult<Scored> {
        let own = inner.rank(using, examples, 1, &Allowed::Few(vec![self.slot]), &score)?;
        let own = own.first().map(|h| h.1);
        let [better, equal, compared] = [const { Cell::new(0usize) }; 3];
        if let Some(own) = own {
            let add = |c: &Cell<usize>, yes: bool| c.set(c.get() + yes as usize);
            let count = |s: &[f32]| {
                let x = score(s);
                add(&compared, true);
                add(&better, x > own);
                add(&equal, x == own);
                x
            };
            inner.rank(using, examples, 0, allowed, count)?;
        }
        self.seen.set(Some(Seen {
            score: own,
            better: better.get(),
            equal: equal.get(),
            compared: compared.get(),
            smaller_is_better: false,
        }));
        Ok(Vec::new())
    }

    pub fn nearest(
        &self,
        inner: &Inner,
        using: &str,
        q: &Vector,
        allowed: &Allowed,
        p: SearchParams,
    ) -> ApiResult<Scored> {
        if matches!(q, Vector::Sparse(..)) {
            return self.list(inner, allowed, |a, n| inner.search(using, q, n, a, p));
        }
        let mut q = [(using.to_string(), q.clone())];
        inner.prepare(&mut q)?;
        self.rank(inner, using, std::slice::from_ref(&q[0].1), allowed, |s| s[0])?;
        if let (Some(mut seen), Some(metric)) = (self.seen.get(), inner.distance(using)) {
            seen.score = seen.score.map(|x| metric.score(x));
            seen.smaller_is_better = metric.smaller_is_better();
            self.seen.set(Some(seen));
        }
        Ok(Vec::new())
    }

    /// For searches in lists of terms, which only reach points that have one of them.
    pub fn list(
        &self,
        inner: &Inner,
        allowed: &Allowed,
        find: impl Fn(&Allowed, usize) -> ApiResult<Scored>,
    ) -> ApiResult<Scored> {
        let own = find(&Allowed::Few(vec![self.slot]), 1)?.first().map(|h| h.1);
        let all = if own.is_some() { find(allowed, inner.len())? } else { Vec::new() };
        spend(16 * all.len());
        self.seen.set(Some(Seen {
            score: own,
            better: all.iter().filter(|h| own.is_some_and(|x| h.1 > x)).count(),
            equal: all.iter().filter(|h| own == Some(h.1)).count(),
            compared: all.len(),
            smaller_is_better: false,
        }));
        Ok(Vec::new())
    }
}

/// Longer conditions and values are not repeated in the answer.
const LONG: usize = 4096;
/// So many conditions are named at each level of a query.
const MOST: usize = 100;

/// A filter as the client sent it, and where in the request it is.
type Sent<'a> = (&'a Value, String);

/// Finds the conditions that a point fails.
struct Conditions<'a> {
    inner: &'a Inner,
    slot: u32,
    left: usize,
}

/// Conditions of a list, which may also be a single one, and where they are.
fn each<'a>(list: &'a Value, at: &'a str) -> impl Iterator<Item = (&'a Value, String)> {
    let many = list.is_array();
    let all = match list {
        Value::Null => &[],
        Value::Array(a) => &a[..],
        one => std::slice::from_ref(one),
    };
    all.iter().enumerate().map(move |(i, c)| (c, if many { format!("{at}[{i}]") } else { at.to_string() }))
}

impl Conditions<'_> {
    fn holds(&self, c: &Value) -> ApiResult<bool> {
        tick(1);
        let f = Filter::parse_condition(c)?;
        Ok(self.inner.matches(self.slot, Some(&[&f])))
    }

    fn put(&mut self, entry: Value, out: &mut Vec<Value>) {
        if self.left > 0 {
            self.left -= 1;
            spend(300 + weight(&entry));
            out.push(entry);
        }
    }

    /// One condition by itself.
    fn single(&mut self, c: &Value, at: &str, rule: &str, out: &mut Vec<Value>) {
        if self.left == 0 {
            return;
        }
        let mut entry = json!({"at": at, "rule": rule});
        if weight(c) <= LONG {
            entry["condition"] = c.clone();
        }
        let keys = [&c["key"], &c["is_empty"]["key"], &c["is_null"]["key"], &c["nested"]["key"]];
        if let Some(key) = keys.into_iter().find_map(Value::as_str).filter(|k| k.len() <= LONG) {
            let raw = self.inner.raw(self.slot);
            let found: Vec<Value> = raw.view().at(key).into_iter().map(View::value).collect();
            if found.iter().map(weight).sum::<usize>() <= LONG {
                entry["values"] = json!(found);
            }
        }
        self.put(entry, out);
    }

    /// Conditions of which `needs` have to hold.
    fn some(
        &mut self,
        list: &Value,
        at: &str,
        rule: &str,
        needs: u64,
        out: &mut Vec<Value>,
    ) -> ApiResult<bool> {
        let (before, mut matched, mut inside) = (self.left, 0, Vec::new());
        self.left = self.left.saturating_sub(1);
        for (c, at) in each(list, at) {
            if matched >= needs {
                break;
            }
            matched += self.one(c, &at, rule, &mut inside)? as u64;
        }
        if matched >= needs {
            self.left = before;
            return Ok(true);
        }
        if before > 0 {
            spend(300);
            out.push(
                json!({"at": at, "rule": rule, "needs": needs, "matched": matched, "conditions": inside}),
            );
        }
        Ok(false)
    }

    fn one(&mut self, c: &Value, at: &str, rule: &str, out: &mut Vec<Value>) -> ApiResult<bool> {
        let alone = ["key", "is_empty", "has_id", "has_vector", "slice", "nested"];
        let group = !alone.iter().any(|k| c.get(k).is_some()) && !c["is_null"].is_object();
        if group {
            return self.filter(c, at, out);
        }
        let holds = self.holds(c)?;
        if !holds {
            self.single(c, at, rule, out);
        }
        Ok(holds)
    }

    /// The same answer as `Filter::matches`, with the reasons in `out`.
    fn filter(&mut self, f: &Value, at: &str, out: &mut Vec<Value>) -> ApiResult<bool> {
        let mut passes = true;
        for (c, at) in each(&f["must"], &format!("{at}.must")) {
            passes &= self.one(c, &at, "must", out)?;
        }
        for (c, at) in each(&f["must_not"], &format!("{at}.must_not")) {
            if self.holds(c)? {
                passes = false;
                self.single(c, &at, "must_not", out);
            }
        }
        let should = &f["should"];
        if !should.is_null() && should.as_array().is_none_or(|a| !a.is_empty()) {
            passes &= self.some(should, &format!("{at}.should"), "should", 1, out)?;
        }
        let min = &f["min_should"];
        if !min.is_null() {
            let needs = min["min_count"].as_u64().unwrap_or(0);
            passes &= self.some(&min["conditions"], &format!("{at}.min_should"), "min_should", needs, out)?;
        }
        Ok(passes)
    }
}

/// Every run would give another answer.
fn is_random(body: &Value) -> bool {
    !body["query"]["sample"].is_null() || parts_of(body).into_iter().any(is_random)
}

/// One level of a query.
struct Level<'a> {
    inner: &'a Inner,
    slot: u32,
    without: &'a HashSet<u32>,
    body: &'a Value,
    /// Where it is in the request.
    at: String,
    /// Filters of the levels above.
    filters: Vec<&'a Filter>,
    sent: Vec<Sent<'a>>,
    take: usize,
    /// So many of the first results are on earlier pages.
    offset: usize,
}

impl Level<'_> {
    fn run(&self, body: &Value, take: usize, mode: Mode) -> ApiResult<Scored> {
        let using = body["using"].as_str().unwrap_or("").to_string();
        let (inner, without, filters) = (self.inner, self.without, self.filters.clone());
        Request { inner, body, using, filters, without, mode }.run(take)
    }

    fn place(&self, found: &[(u32, f32)]) -> Option<usize> {
        found.iter().position(|h| h.0 == self.slot).map(|i| i + 1)
    }

    /// The explanation, and whether this level returns the point.
    fn explain(&self) -> ApiResult<(Value, bool)> {
        spend(1000);
        let (inner, body, slot) = (self.inner, self.body, self.slot);
        // This also finds mistakes in the request.
        let normal = self.run(body, self.take, Mode::Normal)?;
        if is_random(body) {
            let message = "a query with `sample` returns random points, so this cannot be explained";
            return Ok((json!({"reason": "unexplained", "message": message}), false));
        }
        let place = self.place(&normal);
        let mut out = json!({"returned": place.is_some_and(|p| p > self.offset), "place": place});

        let own = Filter::parse(body.get("filter"))?;
        let mut filters = self.filters.clone();
        filters.extend(own.as_ref());
        let mut sent = self.sent.clone();
        if own.is_some() {
            sent.push((&body["filter"], format!("{}filter", self.at)));
        }
        let mut failed = Vec::new();
        let mut c = Conditions { inner, slot, left: MOST };
        for (f, at) in &sent {
            c.filter(f, at, &mut failed)?;
        }
        let passes = inner.matches(slot, Some(&filters));

        let (parts, mut branches, mut inside) = (parts_of(body), Vec::new(), false);
        for (i, part) in parts.iter().enumerate() {
            let name = if body["prefetch"].is_array() { format!("prefetch[{i}]") } else { "prefetch".into() };
            let (why, found) = Level {
                body: part,
                at: format!("{}{name}.", self.at),
                filters: filters.clone(),
                sent: sent.clone(),
                take: count_of(part, "limit", 10)?,
                offset: 0,
                ..*self
            }
            .explain()?;
            inside |= found;
            branches.push(why);
        }

        // Points are chosen for variety only after the search itself.
        let query = &body["query"];
        let mmr = Some(&query["mmr"]).filter(|m| !m.is_null() && !query["nearest"].is_null());
        let plain;
        let (search, want) = match mmr {
            None => (body, self.take),
            Some(m) => {
                spend(weight(body));
                let mut b = body.clone();
                b["query"] = query["nearest"].clone();
                plain = b;
                (&plain, pool_of(m, self.take)?)
            }
        };

        let watch = Watch { slot, seen: Cell::new(None) };
        let all = self.run(search, inner.len(), Mode::Watch(&watch))?;
        let excluded = self.without.contains(&slot);
        let scored = !query.is_null() && query["order_by"].is_null();
        let seen = watch.seen.get().unwrap_or_else(|| {
            // Everything that this level could return, in its order.
            let own = self.place(&all).map(|p| (p, all[p - 1].1));
            let same = |x: f32| all.iter().filter(|h| scored && h.1 == x).count().max(1);
            Seen {
                score: own.map(|o| o.1),
                better: own.map_or(0, |(p, x)| {
                    if scored {
                        all.iter().position(|h| h.1 == x).unwrap_or(0)
                    } else {
                        p - 1
                    }
                }),
                equal: own.map_or(0, |o| same(o.1)),
                compared: all.len(),
                smaller_is_better: false,
            }
        });
        let candidate = passes && !excluded && (parts.is_empty() || inside);
        let rank = seen.score.map(|_| seen.better + 1);
        let ties = seen.equal.saturating_sub(candidate as usize);
        out["score"] = json!(seen.score.filter(|_| scored));
        out["rank"] = json!(rank);
        out["ties"] = json!(ties);
        out["compared"] = json!(seen.compared);
        out["failed"] = json!(failed);
        if !parts.is_empty() {
            out["prefetch"] = Value::Array(branches);
        }

        let limit = body["score_threshold"].as_f64().map(|t| t as f32).filter(|_| scored);
        let using = body["using"].as_str().unwrap_or("");
        let too_far = |x: f32| limit.is_some_and(|t| if seen.smaller_is_better { x > t } else { x < t });
        let why = match (place, seen.score, rank) {
            (Some(p), ..) if p > self.offset => None,
            (Some(p), ..) => Some(("offset", format!("it is on an earlier page, at place {p}"))),
            _ if !passes => Some(("filter", "it does not pass the filter, see `failed`".into())),
            _ if excluded => {
                Some(("example", "the query names it as an example, and those are left out".into()))
            }
            _ if !parts.is_empty() && !inside => {
                Some(("prefetch", "no branch of `prefetch` returned it, so it was no candidate".into()))
            }
            (_, Some(x), _) if too_far(x) => {
                Some(("score_threshold", "its score does not reach `score_threshold`".into()))
            }
            (_, Some(_), Some(r)) if r > want => {
                let what = if mmr.is_some() { "candidates" } else { "results" };
                Some(("rank", format!("{} points are closer, and only {want} {what} were asked for", r - 1)))
            }
            (_, Some(_), Some(r)) => Some(self.missed(search, want, mmr.is_some(), r + ties)?),
            _ if watch.seen.get().is_some()
                && inner.has_vector_name(using)
                && inner.vector(slot, using).is_none() =>
            {
                Some(("no_vector", format!("it has no vector `{using}`")))
            }
            _ => Some((
                "no_match",
                "it has nothing in common with the query: no such word, term or value".into(),
            )),
        };
        out["reason"] = json!(why.as_ref().map(|w| w.0));
        out["message"] = json!(why.map_or("it is in the result".into(), |w| w.1));
        Ok((out, place.is_some()))
    }

    /// Why a point is not found although it is close enough. `last` is its place if all
    /// points with the same score come first.
    fn missed(&self, body: &Value, want: usize, mmr: bool, last: usize) -> ApiResult<(&'static str, String)> {
        if mmr && self.place(&self.run(body, want, Mode::Normal)?).is_some() {
            return Ok(("mmr", "it is close enough, but `mmr` preferred points that differ more".into()));
        }
        if self.place(&self.run(body, want, Mode::Complete)?).is_some() {
            let m = "it is close enough, but the approximate search in the index missed it; a higher `hnsw_ef` or `exact` finds it";
            return Ok(("index", m.into()));
        }
        if last > want {
            return Ok(("ties", "other points with the same score took the last places".into()));
        }
        if self.inner.compressed(body["using"].as_str().unwrap_or("")) {
            let m = "it is close enough, but its compressed vector looked too far away; more `oversampling`, `rescore` or `exact` finds it";
            return Ok(("compression", m.into()));
        }
        Ok(("unexplained", "it is close enough, but why it is missing is not known".into()))
    }
}

pub fn explain(db: &Db, name: &str, body: &Value) -> ApiResult<Value> {
    if body["id"].is_null() {
        return Err(ApiError::BadRequest("`id` of the point to explain is required".into()));
    }
    if !body["group_by"].is_null() {
        return Err(ApiError::BadRequest("groups cannot be explained; leave out `group_by`".into()));
    }
    let id = PointId::parse(&body["id"])?;
    let c = db.get(name)?;
    let body = &*look_up(db, name, body)?;
    let _prepared = prepare(&c.inner, body, true)?;
    let inner = &*c.inner.read();
    let Some(slot) = inner.slot(id) else {
        let message = "there is no point with this id";
        return Ok(
            json!({"id": id.json(), "exists": false, "returned": false, "reason": "missing", "message": message}),
        );
    };
    let mut without = HashSet::new();
    named(inner, body, &mut without)?;
    let offset = count_of(body, "offset", 0)?;
    let level = Level {
        inner,
        slot,
        without: &without,
        body,
        at: String::new(),
        filters: Vec::new(),
        sent: Vec::new(),
        take: count_of(body, "limit", 10)?.saturating_add(offset),
        offset,
    };
    let (mut out, _) = level.explain()?;
    out["id"] = id.json();
    out["exists"] = json!(true);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::Change;
    use crate::types::Point;
    use std::collections::BTreeMap;

    /// The reasons must agree with what the filter decides.
    #[test]
    fn a_point_fails_a_filter_exactly_if_there_is_a_reason() {
        let mut inner = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        for i in 0..8u64 {
            let payload = json!({"a": i % 2, "b": i / 2 % 2, "c": [{"d": i / 4}]});
            let payload = serde_json::from_value(payload).unwrap();
            inner.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: vec![] }));
        }
        let mut seed = 5u64;
        let mut pick = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        fn filter(pick: &mut dyn FnMut(u64) -> u64, depth: u64) -> Value {
            let list = |pick: &mut dyn FnMut(u64) -> u64| -> Value {
                let one = |pick: &mut dyn FnMut(u64) -> u64| match pick(if depth > 0 { 8 } else { 6 }) {
                    0 => json!({"has_id": [pick(8), pick(8), pick(8)]}),
                    1 => json!({"is_empty": {"key": if pick(2) == 0 { "a" } else { "zz" }}}),
                    2 => {
                        json!({"nested": {"key": "c", "filter": {"must": {"key": "d", "match": {"value": pick(2)}}}}})
                    }
                    3..6 => json!({"key": if pick(2) == 0 { "a" } else { "b" }, "match": {"value": pick(2)}}),
                    _ => filter(pick, depth - 1),
                };
                if pick(5) == 0 {
                    return one(pick);
                }
                (0..pick(4)).map(|_| one(pick)).collect()
            };
            let mut out = json!({});
            for k in ["must", "should", "must_not"] {
                if pick(3) == 0 {
                    out[k] = list(pick);
                }
            }
            if pick(4) == 0 {
                out["min_should"] = json!({"conditions": list(pick), "min_count": pick(4)});
            }
            out
        }
        let mut both = [0, 0];
        for _ in 0..5000 {
            let sent = filter(&mut pick, 2);
            let f = Filter::parse(Some(&sent)).unwrap().unwrap();
            for slot in 0..8 {
                let mut out = Vec::new();
                let mut c = Conditions { inner: &inner, slot, left: MOST };
                let passes = c.filter(&sent, "filter", &mut out).unwrap();
                assert_eq!(passes, inner.matches(slot, Some(&[&f])), "{slot} {sent}");
                assert_eq!(passes, out.is_empty(), "{slot} {sent} {out:?}");
                both[passes as usize] += 1;
            }
        }
        assert!(both.iter().all(|n| *n > 5000), "{both:?}");
    }
}
