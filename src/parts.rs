//! A collection is held in one or several parts, and this is what lies between them and the
//! requests.
//!
//! `Part` is all that a request asks of a part. What goes in and what comes out is plain data:
//! nothing borrowed from one part is used in another one. So a part can be in another process,
//! which then answers the same calls. `Parts` is the asking side. It splits a request, calls the
//! parts and merges what they return, so that the answer is the one of an undivided collection.
//! A single part is asked in the same way, without merging.
//!
//! Limits and rules for documents belong to the thread of the request. The parts in this process
//! are called in this thread one after the other, and so share one budget. Parts in other cells
//! (see `far`) are asked at the same time, and get the time that is left and the rules together
//! with the question.
use crate::collection::{Allowed, Inner, Later, SearchParams};
use crate::db::{Change, Update};
use crate::explain::{self, Sent};
use crate::far::Far;
use crate::filter::{hash, parse_date, Filter};
use crate::formula::{Expr, Row};
use crate::limits::{beside, borrow, spend, tick, weight, Held};
use crate::packed::View;
use crate::query::Shape;
use crate::types::{ApiError, ApiResult, Fault, PointId, Vector};
use parking_lot::{RwLock, RwLockReadGuard};
use serde_json::{json, Map, Value};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::OnceLock;

/// Every search visits all parts, so many of them cost much.
pub const MOST: usize = 32;
/// So many points are put together at the same time.
pub const TOGETHER: usize = 256;

/// `GRAURI_DIVIDE`, for tests only and in no documentation: the parts still share one log and one
/// process, so users would gain nothing from them. Without it, nothing is divided. 1 divides
/// collections with a `shard_number`, a larger number also all others into so many parts. All
/// instances on one volume need the same value.
pub fn setting() -> Result<usize, String> {
    match std::env::var_os("GRAURI_DIVIDE").filter(|v| !v.is_empty()) {
        None => Ok(0),
        Some(v) => read(&v.to_string_lossy()),
    }
}

fn read(v: &str) -> Result<usize, String> {
    let n = v.parse().ok().filter(|n| (1..=MOST).contains(n));
    n.ok_or_else(|| format!("GRAURI_DIVIDE must be a whole number from 1 to {MOST}"))
}

fn divide() -> usize {
    static N: OnceLock<usize> = OnceLock::new();
    // The server checks it at the start.
    *N.get_or_init(|| setting().unwrap_or_else(|e| panic!("{e}")))
}

/// How many parts a collection with these settings has.
/// Into how many cells a new collection is divided that does not say it itself.
pub fn usual() -> usize {
    divide()
}

/// Into how many parts a new collection is divided in this process.
pub fn number(config: &Value) -> ApiResult<usize> {
    wanted(divide(), config)
}

fn wanted(divide: usize, config: &Value) -> ApiResult<usize> {
    match (divide, config["shard_number"].as_u64()) {
        (0, _) => Ok(1),
        (_, Some(n)) if n > MOST as u64 => {
            Err(ApiError::BadRequest(format!("`shard_number` may be at most {MOST}, not {n}")))
        }
        (_, Some(n)) => Ok(n.max(1) as usize),
        (n, None) => Ok(n),
    }
}

/// The part that has a point. Each one has an equal range of the hash, so that it can be split
/// without touching the others. This must never change.
pub fn part_of(id: PointId, parts: usize) -> usize {
    if parts == 1 {
        return 0;
    }
    ((u128::from(hash(id)) * parts as u128) >> 64) as usize
}

/// Names a point as long as the request holds the parts. Requests make long lists of these, so
/// they are small. The id is asked for only where it is needed.
///
/// A part gives out the numbers, here its slots. With a part in another process, points can move
/// between two calls. What stands for it on this side then gives out numbers of its own, and
/// keeps the ids that came with the answers, which it also sends when it asks about a point.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    part: u32,
    slot: u32,
}

impl Key {
    /// The point in a slot of a part.
    pub fn new(part: usize, slot: u32) -> Key {
        Key { part: part as u32, slot }
    }

    /// The number of the part.
    pub fn part(self) -> usize {
        self.part as usize
    }

    /// The slot in the part.
    pub fn slot(self) -> u32 {
        self.slot
    }
}

pub type Scored = Vec<(Key, f32)>;
/// Bytes of one hit.
pub const SCORED: usize = std::mem::size_of::<(Key, f32)>();

/// Whole numbers, so that the sum over all parts is exact.
#[derive(Default, Debug, PartialEq)]
pub struct Counts {
    /// Points with any term, and all of their terms together.
    pub points: u64,
    pub length: u64,
    /// Points with each term of the query.
    pub having: Vec<u64>,
}

impl Counts {
    fn add(&mut self, other: &Counts) {
        self.points += other.points;
        self.length += other.length;
        self.having.resize(other.having.len(), 0);
        self.having.iter_mut().zip(&other.having).for_each(|(a, b)| *a += b);
    }

    /// The weight of a term: rare ones count more.
    pub fn rarity(&self, term: usize) -> f32 {
        let (n, df) = (self.points as f32, self.having[term] as f32);
        ((n - df + 0.5) / (df + 0.5) + 1.0).ln()
    }
}

/// How similarities to several examples become one score.
pub enum Blend {
    First,
    /// The first ones are positive examples, the others negative.
    Best(usize),
    Sum(usize),
    /// A target, then pairs of a positive and a negative example.
    Discover,
    Context,
    /// The weight of the target, and pairs of examples with theirs.
    Feedback(f32, Vec<(usize, usize, f32)>),
}

/// Maps any similarity into 0..1 without changing the order.
fn squash(x: f32) -> f32 {
    0.5 * (x / (1.0 + x.abs()) + 1.0)
}

impl Blend {
    fn score(&self, s: &[f32]) -> f32 {
        let max = |s: &[f32]| s.iter().copied().fold(f32::NEG_INFINITY, f32::max);
        match self {
            Blend::First => s[0],
            Blend::Best(n) => match (max(&s[..*n]), max(&s[*n..])) {
                (p, q) if p > q => squash(p),
                (_, q) => -squash(q),
            },
            Blend::Sum(n) => s[..*n].iter().sum::<f32>() - s[*n..].iter().sum::<f32>(),
            Blend::Discover => {
                let side = |p: &[f32]| match p[0].partial_cmp(&p[1]) {
                    Some(Ordering::Greater) => 1.0,
                    Some(Ordering::Less) => -1.0,
                    _ => 0.0,
                };
                s[1..].chunks(2).map(side).sum::<f32>() + squash(s[0])
            }
            Blend::Context => {
                let loss = |p: &[f32]| (p[0] - p[1] - f32::EPSILON).min(0.0);
                s.chunks(2).map(|p| loss(p) / (1.0 + loss(p).abs())).sum()
            }
            Blend::Feedback(a, pairs) => {
                tick(1 + pairs.len() / 50);
                a * s[0] + pairs.iter().map(|(p, n, w)| w * (s[*p] - s[*n])).sum::<f32>()
            }
        }
    }
}

/// What points are compared with.
#[derive(Clone, Copy)]
pub enum What<'a> {
    Nearest(&'a Vector, SearchParams),
    /// Prepared vectors.
    Examples(&'a [Vector], &'a Blend),
    Text {
        words: &'a str,
        k: f32,
        b: f32,
    },
}

#[derive(Clone, Copy)]
pub struct Search<'a> {
    pub using: &'a str,
    pub what: What<'a>,
}

/// Which points a search may return. For a part, `among` has only its own ones.
#[derive(Clone, Copy)]
pub struct Scope<'a, K = Key> {
    pub filters: Option<&'a [&'a Filter]>,
    pub without: &'a HashSet<PointId>,
    pub among: Option<&'a [K]>,
}

/// The place of one point: how many others are better or as good.
#[derive(Default, Clone, Copy)]
pub struct Tally {
    pub better: usize,
    pub equal: usize,
    pub compared: usize,
}

/// A score that a candidate has in a branch. Most have none in most branches.
#[derive(Clone, Copy)]
pub struct Given {
    pub candidate: u32,
    pub branch: u32,
    pub score: f32,
}

/// Those of one candidate.
fn of(scores: &[Given], candidate: usize) -> &[Given] {
    let from = scores.partition_point(|s| (s.candidate as usize) < candidate);
    let all = &scores[from..];
    &all[..all.partition_point(|s| s.candidate as usize == candidate)]
}

/// What the branches of a query found, each point once.
#[derive(Default)]
pub struct Candidates {
    pub keys: Vec<Key>,
    /// By candidate, then branch. Only a formula needs them.
    scores: Vec<Given>,
}

impl Candidates {
    /// What the searches before have found, for a query that looks only at that.
    pub fn new(lists: &[Scored], with_scores: bool) -> Candidates {
        let mut out = Candidates::default();
        let mut place: HashMap<Key, u32> = HashMap::new();
        for (branch, list) in lists.iter().enumerate() {
            tick(1 + list.len() / 4);
            for (k, score) in list {
                let candidate = *place.entry(*k).or_insert(out.keys.len() as u32);
                if candidate as usize == out.keys.len() {
                    out.keys.push(*k);
                }
                if with_scores {
                    out.scores.push(Given { candidate, branch: branch as u32, score: *score });
                }
            }
        }
        out.scores.sort_unstable_by_key(|s| (s.candidate, s.branch));
        out
    }
}

/// The scores of some candidates. `at` tells where they were.
pub fn pick(scores: &[Given], at: &[usize]) -> Vec<Given> {
    let mut out = Vec::new();
    for (candidate, old) in at.iter().enumerate() {
        out.extend(of(scores, *old).iter().map(|s| Given { candidate: candidate as u32, ..*s }));
    }
    out
}

/// What a part says about itself.
pub struct State {
    pub slots: usize,
    pub indexed: usize,
    pub payloads_failed: bool,
}

pub struct Order<'a> {
    pub key: &'a str,
    pub desc: bool,
    pub from: Option<f64>,
}

impl Order<'_> {
    /// By value, then by id.
    fn compare(&self, a: f64, b: f64, ids: impl Fn() -> Ordering) -> Ordering {
        let by = a.total_cmp(&b).then_with(ids);
        if self.desc {
            by.reverse()
        } else {
            by
        }
    }
}

/// The vector of a point that a request names.
pub enum Stored {
    NoPoint,
    NoVector,
    Here(Vector),
}

/// Values and how many points have them, by their text.
pub type Facets = BTreeMap<String, (Value, usize)>;

/// All that is asked of a part. Filters go as their JSON to another process, and what was found
/// out for them before (`Filter::known`) stays in the part. The numbers of points are those that
/// the part gave out, see `Key`.
///
/// Rules for documents are checked where a number is given out: `find`, `scan`, `sample`,
/// `ordered`, `best` and `formula` leave hidden points out. What is asked about a number later is
/// not checked again, so whoever makes a `Key` in another way has to check the rule.
pub trait Part: Sync {
    fn state(&self) -> State;
    /// Room for points, also of deleted ones. Decides whether a search compares everything.
    fn slots(&self) -> usize;
    fn count(&self, filter: Option<&Filter>) -> usize;
    fn id(&self, slot: u32) -> PointId;
    /// None for points that are hidden or do not exist.
    fn find(&self, ids: &[PointId]) -> Vec<Option<u32>>;
    /// Points in the order of the ids, after the first `skip` ones.
    fn scan(&self, from: Option<PointId>, filters: Option<&[&Filter]>, skip: usize, limit: usize)
        -> Vec<u32>;
    /// Random points, and how many there are to choose from.
    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<u32>, usize);
    /// Points by a value in their payload. With `once`, each point only with its first value.
    fn ordered(&self, by: &Order, scope: &Scope<u32>, once: bool, limit: usize) -> Vec<(f64, u32, Value)>;
    /// Statistics for the terms of a query, among all points or those of a corpus.
    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts>;
    /// The best points with their similarities, equal ones by id. `counts` are for all parts.
    fn best(&self, s: &Search, scope: &Scope<u32>, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>>;
    /// Compares all points with a similarity.
    fn tally(&self, s: &Search, scope: &Scope<u32>, counts: &Counts, own: f32) -> ApiResult<Tally>;
    /// The candidates are those in `among`. An error comes with the place of its candidate. The
    /// formula comes together with its JSON.
    fn formula(
        &self,
        f: (&Expr, &Value),
        defaults: &Value,
        scope: &Scope<u32>,
        scores: &[Given],
    ) -> Result<Vec<(u32, f32)>, (usize, ApiError)>;
    fn vectors(&self, slots: &[u32], name: &str) -> Vec<Option<Vector>>;
    /// Values that can name a group.
    fn values(&self, slots: &[u32], path: &str) -> Vec<Vec<Value>>;
    /// None for a point that is gone meanwhile, which only happens in another process.
    fn points(&self, slots: &[u32], shape: &Shape) -> Vec<Option<Map<String, Value>>>;
    /// Adds the numbers of this part. Payloads that are returned have to be counted once the
    /// parts are not held any more. Another process does both itself and sends its numbers.
    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later>;
    /// Whether a point passes the filters, and the conditions that it fails.
    fn failed(&self, slot: u32, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)>;
}

/// Counts large values that are collected for a moment.
#[derive(Default)]
pub struct Pending(usize, Vec<Option<Held>>);

impl Pending {
    /// Counts memory for a list that grows.
    pub fn add(&mut self, bytes: usize) {
        self.0 += bytes;
        if self.0 >= 1 << 20 {
            self.1.push(borrow(std::mem::take(&mut self.0)));
        }
    }
}

impl Inner {
    fn within<T>(&self, scope: &Scope<u32>, f: impl FnOnce(&Allowed) -> T) -> T {
        let without = scope.without.iter().filter_map(|id| self.slot(*id)).collect();
        f(&self.allowed(scope.filters, &without, scope.among))
    }

    fn look(&self, s: &Search, allowed: &Allowed, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>> {
        match s.what {
            What::Nearest(q, p) => self.nearest(s.using, q, take, allowed, p, Some(c)),
            What::Examples(all, blend) => self.rank(s.using, all, take, allowed, |s| blend.score(s)),
            What::Text { words, k, b } => self.text_scores(s.using, words, (k, b), take, c, allowed),
        }
    }
}

impl Part for Inner {
    fn state(&self) -> State {
        State { slots: self.slots(), indexed: self.indexed(), payloads_failed: self.payloads_failed() }
    }

    fn slots(&self) -> usize {
        self.slots()
    }

    fn count(&self, filter: Option<&Filter>) -> usize {
        filter.map_or_else(|| self.len(), |f| self.scan(None, Some(&[f])).count())
    }

    fn id(&self, slot: u32) -> PointId {
        self.id(slot)
    }

    fn find(&self, ids: &[PointId]) -> Vec<Option<u32>> {
        ids.iter().map(|id| self.slot(*id)).collect()
    }

    fn scan(
        &self,
        from: Option<PointId>,
        filters: Option<&[&Filter]>,
        skip: usize,
        limit: usize,
    ) -> Vec<u32> {
        // This list while it grows, and the one that is made from it.
        let mut size = Pending::default();
        self.scan(from, filters).skip(skip).take(limit).inspect(|_| size.add(4 + SCORED)).collect()
    }

    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<u32>, usize) {
        let mut slots: Vec<u32> = self.scan(None, filters).collect();
        let total = slots.len();
        let mut random = random();
        let n = n.min(total);
        for i in 0..n {
            slots.swap(i, i + random(total - i));
        }
        slots.truncate(n);
        (slots, total)
    }

    fn ordered(&self, by: &Order, scope: &Scope<u32>, once: bool, limit: usize) -> Vec<(f64, u32, Value)> {
        let mut rows: Vec<(f64, u32, Value)> = Vec::new();
        let among: Option<HashSet<u32>> = scope.among.map(|a| a.iter().copied().collect());
        let slots = self.scan(None, scope.filters);
        let slots = slots.filter(|s| among.as_ref().is_none_or(|a| a.contains(s)));
        self.each_payload(slots, |slot, p| {
            for v in p.at(by.key).into_iter().flat_map(View::each) {
                let Some(x) = v.as_f64().or_else(|| parse_date(v.as_str()?)) else { continue };
                if by.from.is_none_or(|f| if by.desc { x <= f } else { x >= f }) {
                    let shown = if v.as_str().is_some() { json!((x * 1e6) as i64) } else { v.value() };
                    spend(56);
                    rows.push((x, slot, shown));
                }
            }
        });
        rows.sort_by(|a, b| by.compare(a.0, b.0, || self.id(a.1).cmp(&self.id(b.1))));
        if !once {
            rows.truncate(limit);
            return rows;
        }
        // Only as many as are needed, because there can be a row for every point.
        let (mut seen, mut out) = (HashSet::new(), Vec::new());
        for r in rows {
            if out.len() == limit {
                break;
            }
            if seen.insert(r.1) {
                out.push(r);
            }
        }
        out
    }

    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts> {
        let corpus = corpus.map(|f| self.scan(None, Some(&[f])).collect::<HashSet<u32>>());
        Ok(match s.what {
            What::Nearest(Vector::Sparse(terms, _), _) => self.term_counts(s.using, terms, corpus.as_ref()),
            What::Text { words, .. } => self.word_counts(s.using, words, corpus.as_ref())?,
            _ => Counts::default(),
        })
    }

    fn best(&self, s: &Search, scope: &Scope<u32>, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>> {
        self.within(scope, |allowed| self.look(s, allowed, c, take))
    }

    fn tally(&self, s: &Search, scope: &Scope<u32>, counts: &Counts, own: f32) -> ApiResult<Tally> {
        let all = std::cell::Cell::new(Tally::default());
        let add = |x: f32| {
            let t = all.get();
            all.set(Tally {
                better: t.better + usize::from(x > own),
                equal: t.equal + usize::from(x == own),
                compared: t.compared + 1,
            });
            x
        };
        self.within(scope, |allowed| {
            if let What::Examples(examples, blend) = s.what {
                // The others are only counted, so this needs no memory for them.
                return self.rank(s.using, examples, 0, allowed, |s| add(blend.score(s))).map(drop);
            }
            let found = self.look(s, allowed, counts, self.slots())?;
            spend(16 * found.len());
            found.iter().for_each(|h| {
                add(h.1);
            });
            Ok(())
        })?;
        Ok(all.get())
    }

    fn formula(
        &self,
        (f, _): (&Expr, &Value),
        defaults: &Value,
        scope: &Scope<u32>,
        scores: &[Given],
    ) -> Result<Vec<(u32, f32)>, (usize, ApiError)> {
        let without: HashSet<u32> = scope.without.iter().filter_map(|id| self.slot(*id)).collect();
        let mut out = Vec::new();
        for (i, slot) in scope.among.unwrap_or(&[]).iter().copied().enumerate() {
            if without.contains(&slot) || !self.matches(slot, scope.filters) {
                continue;
            }
            let raw = self.raw(slot);
            let own = of(scores, i);
            let score = |b: usize| own.binary_search_by_key(&b, |s| s.branch as usize).ok();
            let row = Row {
                payload: raw.view(),
                scores: &|b| score(b).map(|at| own[at].score),
                matches: &|f| self.matches(slot, Some(&[f])),
                defaults,
            };
            out.push((slot, f.score(&row).map_err(|e| (i, e))?));
        }
        Ok(out)
    }

    fn vectors(&self, slots: &[u32], name: &str) -> Vec<Option<Vector>> {
        let mut size = Pending::default();
        let one = |s: &u32| {
            let v = self.vector(*s, name)?;
            size.add(v.weight());
            Some(v)
        };
        slots.iter().map(one).collect()
    }

    fn values(&self, slots: &[u32], path: &str) -> Vec<Vec<Value>> {
        let names = |v: &Value| v.is_string() || v.is_i64() || v.is_u64();
        let mut size = Pending::default();
        let one = |s: &u32| {
            let raw = self.raw(*s);
            let all = raw.view().at(path).into_iter().flat_map(View::each).map(View::value).filter(names);
            all.inspect(|v| size.add(weight(v))).collect()
        };
        slots.iter().map(one).collect()
    }

    fn points(&self, slots: &[u32], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        shape.expect(self, slots.iter().copied());
        slots.iter().map(|s| Some(shape.point(self, *s))).collect()
    }

    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later> {
        self.each_passing(filter, |p| tell(p, path, all))
    }

    fn failed(&self, slot: u32, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        Ok((self.matches(slot, Some(filters)), explain::conditions(self, slot, sent)?))
    }
}

/// Counts the values of one point.
fn tell(p: View, path: &str, all: &mut Facets) {
    let mut seen = HashSet::new();
    for v in p.at(path).into_iter().flat_map(View::each) {
        if v.is_object() || v.is_null() {
            continue;
        }
        let v = v.value();
        if (v.is_string() || v.is_i64() || v.is_u64() || v.is_boolean()) && seen.insert(v.to_string()) {
            let new = || {
                spend(150 + 2 * weight(&v));
                (v.clone(), 0)
            };
            all.entry(v.to_string()).or_insert_with(new).1 += 1;
        }
    }
}

/// Random numbers below the given one.
fn random() -> impl FnMut(usize) -> usize {
    let mut x = uuid::Uuid::new_v4().as_u64_pair().0;
    move |below| {
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (x >> 33) as usize % below
    }
}

/// All parts of a collection, held by one request.
///
/// The locks are taken together and in ascending order, by readers and by whoever changes
/// several parts, so nobody can wait for each other. Nobody asks for a second collection or for
/// the same one again meanwhile. While they are held, the request sees one state. With parts in
/// other cells that ends: each call then sees the state of its own moment.
pub struct Parts<'a> {
    /// The parts in this process. If all are in other cells, a single one without points, which
    /// has the settings.
    here: Vec<RwLockReadGuard<'a, Inner>>,
    far: Vec<Far>,
}

impl<'a> Parts<'a> {
    /// The parts in this process.
    pub fn new(all: &'a [RwLock<Inner>]) -> Parts<'a> {
        Parts { here: all.iter().map(|p| p.read()).collect(), far: Vec::new() }
    }

    /// Parts in other cells. `settings` is a part without points and has the same settings.
    pub fn far(settings: &'a RwLock<Inner>, far: Vec<Far>) -> Parts<'a> {
        Parts { here: vec![settings.read()], far }
    }

    fn len(&self) -> usize {
        if self.far.is_empty() {
            self.here.len()
        } else {
            self.far.len()
        }
    }

    /// Calls `f` for every part, and `put` with what comes back, in the order of the parts. Parts
    /// in other cells are asked at the same time.
    fn gather<T: Send>(
        &self,
        f: impl Fn(usize) -> T + Sync,
        mut put: impl FnMut(usize, T) -> ApiResult<()>,
    ) -> ApiResult<()> {
        if self.far.is_empty() {
            return (0..self.here.len()).try_for_each(|i| put(i, f(i)));
        }
        beside(self.far.len(), f).into_iter().enumerate().try_for_each(|(i, x)| put(i, x))
    }

    /// The same for what cannot fail.
    fn ask_all<T: Send>(&self, f: impl Fn(&dyn Part) -> T + Sync) -> Vec<T> {
        let mut out = Vec::new();
        let done = self.gather(
            |i| f(self.part(i)),
            |_, x| {
                out.push(x);
                Ok(())
            },
        );
        debug_assert!(done.is_ok());
        out
    }

    /// Only for what is the same in all parts: vector names, their settings, and the settings
    /// of payload indexes. The asking side knows these without a call.
    pub fn settings(&self) -> &Inner {
        &self.here[0]
    }

    /// The parts in this process, for work in the background that each cell does for its own.
    pub fn each(&self) -> impl Iterator<Item = &Inner> {
        self.here.iter().map(|p| &**p)
    }

    /// Whether a search in these vectors may miss some of the nearest points.
    pub fn approximate(&self, name: &str, k: usize, p: SearchParams) -> bool {
        if !self.far.is_empty() {
            return false;
        }
        let p = SearchParams { slots: self.slots(), ..p };
        self.each().any(|part| part.approximate(name, k, p))
    }

    /// Whether so few points pass that a search compares them one by one.
    pub fn compares_all(&self, scope: &Scope) -> bool {
        let own = self.scopes(scope);
        self.far.is_empty()
            && self
                .here
                .iter()
                .enumerate()
                .all(|(i, part)| part.within(&own.of(i), |allowed| matches!(allowed, Allowed::Few(_))))
    }

    fn part(&self, i: usize) -> &dyn Part {
        match self.far.get(i) {
            Some(far) => far,
            None => &*self.here[i],
        }
    }

    fn alone(&self) -> bool {
        self.len() == 1
    }

    /// The id of a point.
    pub fn id(&self, k: Key) -> PointId {
        self.part(k.part()).id(k.slot)
    }

    /// Better similarities first, then smaller ids.
    pub fn by_score(&self, a: &(Key, f32), b: &(Key, f32)) -> Ordering {
        b.1.total_cmp(&a.1).then_with(|| self.id(a.0).cmp(&self.id(b.0)))
    }

    /// Calls `f` for each part with what belongs to it. `place` tells the part, and what the part
    /// is asked for. Answers come in the order of the list.
    fn ask<I, O: Sync, T: Send>(
        &self,
        all: &[I],
        place: impl Fn(&I) -> (usize, O),
        f: impl Fn(usize, &[O]) -> Vec<T> + Sync,
    ) -> Vec<T> {
        if self.alone() {
            return f(0, &all.iter().map(|x| place(x).1).collect::<Vec<O>>());
        }
        let mut out: Vec<Option<T>> = all.iter().map(|_| None).collect();
        let own = self.split(all, place);
        let asked: Vec<usize> = (0..own.len()).filter(|i| !own[*i].0.is_empty()).collect();
        let found = |n: usize| f(asked[n], &own[asked[n]].0);
        let all: Vec<Vec<T>> = match self.far.is_empty() || asked.len() < 2 {
            true => (0..asked.len()).map(found).collect(),
            false => beside(asked.len(), found),
        };
        for (i, found) in asked.iter().zip(all) {
            found.into_iter().zip(&own[*i].1).for_each(|(x, at)| out[*at] = Some(x));
        }
        out.into_iter().map(|x| x.expect("everything belongs to one part")).collect()
    }

    /// What belongs to each part, and where it was in the list.
    fn split<I, O>(&self, all: &[I], place: impl Fn(&I) -> (usize, O)) -> Vec<(Vec<O>, Vec<usize>)> {
        let mut out: Vec<(Vec<O>, Vec<usize>)> = (0..self.len()).map(|_| (Vec::new(), Vec::new())).collect();
        for (at, x) in all.iter().enumerate() {
            let (part, own) = place(x);
            out[part].0.push(own);
            out[part].1.push(at);
        }
        out
    }

    /// The scope for each part, with the candidates that are its own.
    fn scopes<'s>(&self, scope: &Scope<'s>) -> Scopes<'s> {
        let own = scope.among.map(|all| {
            let mut own = vec![Vec::new(); self.len()];
            all.iter().for_each(|k| own[k.part()].push(k.slot));
            own
        });
        Scopes { filters: scope.filters, without: scope.without, own }
    }

    /// None for points that are hidden or do not exist.
    pub fn find(&self, ids: &[PointId]) -> Vec<Option<Key>> {
        let place = |id: &PointId| (part_of(*id, self.len()), *id);
        let names = |i: usize, own: &[PointId]| {
            self.part(i).find(own).into_iter().map(|s| Some(Key::new(i, s?))).collect()
        };
        self.ask(ids, place, names)
    }

    /// How many points pass the filter.
    pub fn count(&self, filter: Option<&Filter>) -> usize {
        self.ask_all(|p| p.count(filter)).into_iter().sum()
    }

    /// All slots of all parts, also those of deleted points.
    pub fn slots(&self) -> usize {
        self.ask_all(|p| p.slots()).into_iter().sum()
    }

    /// All parts together.
    pub fn state(&self) -> State {
        let sum = State { slots: 0, indexed: 0, payloads_failed: false };
        self.ask_all(|p| p.state()).into_iter().fold(sum, |sum, x| State {
            slots: sum.slots + x.slots,
            indexed: sum.indexed + x.indexed,
            payloads_failed: sum.payloads_failed || x.payloads_failed,
        })
    }

    /// Points in the order of their ids, after the first `skip` ones.
    pub fn scan(
        &self,
        from: Option<PointId>,
        filters: Option<&[&Filter]>,
        skip: usize,
        limit: usize,
    ) -> Vec<Key> {
        let name = |i: usize| move |s: u32| Key::new(i, s);
        if self.alone() {
            let found = self.part(0).scan(from, filters, skip, limit);
            let _held = borrow(found.len() * (4 + std::mem::size_of::<Key>()));
            return found.into_iter().map(name(0)).collect();
        }
        let mut out: Vec<Key> = Vec::new();
        let most = skip.saturating_add(limit);
        let done = self.gather(
            |i| self.part(i).scan(from, filters, 0, most),
            |i, found| {
                let _held = borrow((out.len() + found.len()) * SCORED);
                out.extend(found.into_iter().map(name(i)));
                out.sort_by_key(|k| self.id(*k));
                out.truncate(most);
                Ok(())
            },
        );
        debug_assert!(done.is_ok());
        out.drain(..skip.min(out.len()));
        out
    }

    /// Every choice of `n` points is as likely as every other one. Those before an offset are as
    /// random as the others, so with `skip` there are only fewer if not enough are left.
    pub fn sample(&self, filters: Option<&[&Filter]>, skip: usize, n: usize) -> Vec<Key> {
        let mut from: Vec<_> = self.ask_all(|p| p.sample(filters, n));
        let mut left: usize = from.iter().map(|f| f.1).sum();
        let n = n.min(left.saturating_sub(skip));
        if let [(own, _)] = &from[..] {
            return own[..n].iter().map(|s| Key::new(0, *s)).collect();
        }
        let mut random = random();
        let mut out = Vec::new();
        while out.len() < n && left > 0 {
            let mut at = random(left);
            for (i, (own, total)) in from.iter_mut().enumerate() {
                if at < *total {
                    out.extend(own.pop().map(|s| Key::new(i, s)));
                    *total -= 1;
                    left -= 1;
                    break;
                }
                at -= *total;
            }
        }
        out
    }

    /// Points in the order of a payload field. `once`: every point comes only once, whatever number
    /// of values it has.
    pub fn ordered(&self, by: &Order, scope: &Scope, once: bool, limit: usize) -> Vec<(Key, Value)> {
        let mut rows: Vec<(f64, Key, Value)> = Vec::new();
        let own = self.scopes(scope);
        let done = self.gather(
            |i| self.part(i).ordered(by, &own.of(i), once, limit),
            |i, found| {
                rows.extend(found.into_iter().map(|(x, s, v)| (x, Key::new(i, s), v)));
                Ok(())
            },
        );
        debug_assert!(done.is_ok());
        if !self.alone() {
            rows.sort_by(|a, b| by.compare(a.0, b.0, || self.id(a.1).cmp(&self.id(b.1))));
            rows.truncate(limit);
        }
        rows.into_iter().map(|(_, k, v)| (k, v)).collect()
    }

    /// One call to every part before the search, if it weights words by how common they are.
    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts> {
        let needed = match s.what {
            What::Nearest(Vector::Sparse(..), _) => self.settings().weighs(s.using),
            What::Text { .. } => true,
            _ => false,
        };
        let mut sum = Counts::default();
        if needed {
            self.gather(|i| self.part(i).counts(s, corpus), |_, c| c.map(|c| sum.add(&c)))?;
        }
        Ok(sum)
    }

    /// The best points of all parts, with scores as clients see them.
    ///
    /// Similarities are compared, not scores: two of them can become the same score.
    pub fn best(&self, s: &Search, corpus: Option<&Filter>, scope: &Scope, take: usize) -> ApiResult<Scored> {
        let mut s = *s;
        if let (What::Nearest(_, p), false) = (&mut s.what, self.alone()) {
            p.slots = self.slots();
        }
        let counts = self.counts(&s, corpus)?;
        let mut all: Scored = Vec::new();
        let own = self.scopes(scope);
        self.gather(
            |i| self.part(i).best(&s, &own.of(i), &counts, take),
            |i, found| {
                let found = found?.into_iter().map(|(s, x)| (Key::new(i, s), x));
                if self.alone() {
                    all = found.collect();
                    return Ok(());
                }
                // Never more than twice of what is asked for.
                let _held = borrow((all.len() + found.len()) * SCORED);
                all.extend(found);
                all.sort_by(|a, b| self.by_score(a, b));
                all.truncate(take);
                Ok(())
            },
        )?;
        if let (What::Nearest(..), Some(metric)) = (s.what, self.settings().distance(s.using)) {
            all.iter_mut().for_each(|h| h.1 = metric.score(h.1));
        }
        Ok(all)
    }

    /// The similarity of one point, None if it has nothing to compare, and how many others are
    /// closer. Always exact.
    pub fn place(
        &self,
        s: &Search,
        corpus: Option<&Filter>,
        scope: &Scope,
        k: Key,
    ) -> ApiResult<(Option<f32>, Tally)> {
        let counts = self.counts(s, corpus)?;
        let (none, one) = (HashSet::new(), [k.slot]);
        let only = Scope { filters: None, without: &none, among: Some(&one[..]) };
        let own = self.part(k.part()).best(s, &only, &counts, 1)?.first().map(|h| h.1);
        let mut sum = Tally::default();
        if let Some(own) = own {
            let scopes = self.scopes(scope);
            self.gather(
                |i| self.part(i).tally(s, &scopes.of(i), &counts, own),
                |_, t| {
                    let t = t?;
                    sum.better += t.better;
                    sum.equal += t.equal;
                    sum.compared += t.compared;
                    Ok(())
                },
            )?;
        }
        Ok((own, sum))
    }

    /// Scores by a formula, in no order.
    pub fn formula(
        &self,
        f: (&Expr, &Value),
        defaults: &Value,
        scope: &Scope,
        of: &Candidates,
    ) -> ApiResult<Scored> {
        let mut out = Vec::new();
        let mut failed: Option<(usize, ApiError)> = None;
        let own = self.split(&of.keys, |k| (k.part(), k.slot));
        let ask = |i: usize| {
            let (own, at) = &own[i];
            let all = &of.scores[..];
            let scores = if self.alone() { Cow::Borrowed(all) } else { Cow::Owned(pick(all, at)) };
            let scope = Scope { filters: scope.filters, without: scope.without, among: Some(&own[..]) };
            self.part(i).formula(f, defaults, &scope, &scores)
        };
        self.gather(ask, |i, found| {
            let at = &own[i].1;
            match found {
                Ok(found) => out.extend(found.into_iter().map(|(s, x)| (Key::new(i, s), x))),
                // The first candidate that fails is the one to name, as in a single part. A part
                // that was asked for nothing can still fail to answer.
                Err((c, e)) => {
                    let c = at.get(c).copied().unwrap_or(0);
                    if failed.as_ref().is_none_or(|f| c < f.0) {
                        failed = Some((c, e));
                    }
                }
            }
            Ok(())
        })?;
        failed.map_or(Ok(out), |f| Err(f.1))
    }

    fn vectors(&self, keys: &[Key], name: &str) -> Vec<Option<Vector>> {
        self.ask(keys, |k| (k.part(), k.slot), |i, own| self.part(i).vectors(own, name))
    }

    /// A vector of a point.
    pub fn vector(&self, k: Key, name: &str) -> Option<Vector> {
        self.vectors(&[k], name).pop().flatten()
    }

    /// So many examples are fetched together. They must not need much more than one at a time.
    pub fn piece(&self, name: &str) -> usize {
        match self.settings().row(name) {
            Some((size, false)) => ((1 << 20) / (4 * size)).clamp(1, TOGETHER),
            Some((_, true)) => 1,
            None => TOGETHER,
        }
    }

    /// The vectors of a few points that a request names as examples.
    pub fn examples(&self, ids: &[PointId], name: &str) -> Vec<Stored> {
        let keys = self.find(ids);
        let mut found = self.vectors(&keys.iter().copied().flatten().collect::<Vec<_>>(), name).into_iter();
        let one = |k: Option<Key>| match k.map(|_| found.next().flatten()) {
            None => Stored::NoPoint,
            Some(v) => v.map_or(Stored::NoVector, Stored::Here),
        };
        keys.into_iter().map(one).collect()
    }

    /// Calls `f` for every hit with the values that can name its group.
    pub fn values(&self, hits: &[(Key, f32)], path: &str, mut f: impl FnMut(&(Key, f32), Vec<Value>)) {
        for some in hits.chunks(TOGETHER) {
            let keys: Vec<Key> = some.iter().map(|h| h.0).collect();
            let found = self.ask(&keys, |k| (k.part(), k.slot), |i, own| self.part(i).values(own, path));
            let _held = borrow(found.iter().flatten().map(weight).sum());
            some.iter().zip(found).for_each(|(h, values)| f(h, values));
        }
    }

    /// Points as a request wants to see them. None for those that are gone.
    pub fn points(&self, keys: &[Key], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        let mut out = Vec::with_capacity(keys.len().min(TOGETHER));
        // Payloads in files are fetched side by side, but the system keeps only so much.
        for some in keys.chunks(TOGETHER) {
            let place = |k: &Key| (k.part(), k.slot);
            out.extend(self.ask(some, place, |i, own| self.part(i).points(own, shape)));
        }
        out
    }

    /// Whether a point fails the filters, and which conditions it fails.
    pub fn failed(&self, k: Key, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        self.part(k.part()).failed(k.slot, filters, sent)
    }

    /// What an update changes in each part of this process. Nothing is changed if any part
    /// refuses.
    pub fn changes(&self, mut update: Update) -> ApiResult<Vec<Vec<Change>>> {
        let (own, mut out) = (update.split(self.here.len()), Vec::new());
        let mut failed: Option<(usize, ApiError)> = None;
        for (part, own) in self.each().zip(own) {
            match update.changes(own, part) {
                Ok(changes) => out.push(changes),
                // The first mistake in the request is the one to name.
                Err(e) if failed.as_ref().is_none_or(|f| e.0 < f.0) => failed = Some(e),
                Err(_) => {}
            }
        }
        failed.map_or(Ok(out), |f| Err(f.1))
    }

    /// Nobody has to wait while payloads are read from files.
    pub fn facet(self, path: &str, filter: Option<&Filter>) -> Facets {
        let mut all = Facets::new();
        if !self.far.is_empty() {
            let own = |p: &dyn Part| {
                let mut own = Facets::new();
                p.facet(path, filter, &mut own);
                own
            };
            for (text, (v, n)) in self.ask_all(own).into_iter().flatten() {
                all.entry(text).or_insert((v, 0)).1 += n;
            }
            return all;
        }
        let later: Vec<Later> = self.each().filter_map(|p| p.facet(path, filter, &mut all)).collect();
        drop(self);
        later.into_iter().for_each(|l| l.each(|p| tell(p, path, &mut all)));
        all
    }

    /// Points that are compared with each other.
    pub fn group(&self, keys: Vec<Key>, using: &'a str) -> ApiResult<Group<'_>> {
        let settings = self.settings();
        if self.alone() {
            let slots: Vec<u32> = keys.iter().map(|k| k.slot).collect();
            let place = slots.iter().enumerate().map(|(i, s)| (*s, i)).collect();
            let mut sorted = slots.clone();
            sorted.sort_unstable();
            return Ok(Group { using, settings, points: Points::Here { slots, place, sorted } });
        }
        let (mut vectors, mut size) = (Vec::new(), Pending::default());
        for some in keys.chunks(TOGETHER) {
            for v in self.vectors(some, using) {
                size.add(v.as_ref().map_or(0, Vector::weight));
                vectors.push(v);
            }
        }
        let mut rarity = None;
        if settings.weighs(using) {
            let sparse = vectors.iter().flatten().filter_map(|v| match v {
                Vector::Sparse(terms, _) => Some(terms),
                _ => None,
            });
            let mut terms: Vec<u32> = sparse.flatten().copied().collect();
            terms.sort_unstable();
            terms.dedup();
            let all = Vector::Sparse(terms, Vec::new());
            let what = What::Nearest(&all, SearchParams::default());
            let counts = self.counts(&Search { using, what }, None)?;
            let Vector::Sparse(terms, _) = all else { unreachable!() };
            rarity = Some(terms.into_iter().enumerate().map(|(i, t)| (t, counts.rarity(i))).collect());
        }
        Ok(Group { using, settings, points: Points::Fetched { vectors, rarity, _size: size } })
    }

    /// The vector of a point that a request names as an example.
    pub fn example(&self, id: PointId, name: &str, found: Stored) -> ApiResult<Vector> {
        match found {
            Stored::NoPoint => Err(Fault::no_point(id)),
            _ if !self.settings().has_vector_name(name) => {
                Err(ApiError::BadRequest(format!("Wrong input: Not existing vector name error: {name}")))
            }
            Stored::NoVector => {
                Err(Fault::missing(format!("Vector with name \"{name}\" for point not found")))
            }
            Stored::Here(v) => Ok(v),
        }
    }
}

/// What a search may return, for each part.
struct Scopes<'a> {
    filters: Option<&'a [&'a Filter]>,
    without: &'a HashSet<PointId>,
    own: Option<Vec<Vec<u32>>>,
}

impl Scopes<'_> {
    fn of(&self, part: usize) -> Scope<'_, u32> {
        let among = self.own.as_ref().map(|o| &o[part][..]);
        Scope { filters: self.filters, without: self.without, among }
    }
}

/// Points that are compared with each other. Those of several parts come to the asking side
/// with their vectors.
pub struct Group<'a> {
    using: &'a str,
    settings: &'a Inner,
    points: Points,
}

enum Points {
    Here {
        slots: Vec<u32>,
        place: HashMap<u32, usize>,
        sorted: Vec<u32>,
    },
    Fetched {
        vectors: Vec<Option<Vector>>,
        /// The weight of each term.
        rarity: Option<HashMap<u32, f32>>,
        _size: Pending,
    },
}

impl Group<'_> {
    /// How close two of the points are.
    pub fn between(&self, a: usize, b: usize) -> f32 {
        match &self.points {
            Points::Here { slots, .. } => self.settings.between(self.using, slots[a], slots[b]),
            Points::Fetched { vectors, .. } => match (&vectors[a], &vectors[b]) {
                (Some(a), Some(b)) => {
                    tick(1 + a.weight() / 4096 * b.rows());
                    self.settings.alike(self.using, a, b)
                }
                _ => f32::NEG_INFINITY,
            },
        }
    }

    /// The nearest others, with scores as clients see them.
    pub fn nearest(&self, i: usize, limit: usize) -> ApiResult<Vec<(usize, f32)>> {
        let (using, metric) = (self.using, self.settings.distance(self.using));
        let (vectors, rarity) = match &self.points {
            Points::Here { slots, place, sorted } => {
                let others = sorted.iter().copied().filter(|s| *s != slots[i]).collect();
                let own = self.settings.vector(slots[i], using).expect("the sample has this vector");
                let exact = SearchParams { exact: true, ..SearchParams::default() };
                let found = self.settings.search(using, &own, limit, &Allowed::Few(others), exact)?;
                return Ok(found.into_iter().map(|(s, x)| (place[&s], x)).collect());
            }
            Points::Fetched { vectors, rarity, .. } => (vectors, rarity),
        };
        let Some(own) = &vectors[i] else { return Ok(Vec::new()) };
        let mut q = [(using.to_string(), own.clone())];
        self.settings.prepare(&mut q)?;
        let [(_, q)] = q;
        let near = |other: &Vector| match (&q, other) {
            (Vector::Sparse(terms, weights), Vector::Sparse(ids, values)) => {
                let mut sum = None;
                for (t, w) in terms.iter().zip(weights) {
                    if let Ok(at) = ids.binary_search(t) {
                        let w = w * rarity.as_ref().map_or(1.0, |r| r[t]);
                        *sum.get_or_insert(0.0) += w * values[at];
                    }
                }
                sum
            }
            _ => Some(self.settings.alike(using, &q, other)),
        };
        let mut found: Vec<(usize, f32)> = Vec::new();
        for (j, other) in vectors.iter().enumerate().filter(|(j, _)| *j != i) {
            let Some(other) = other else { continue };
            tick(1 + q.weight() / 4096 * other.rows());
            found.extend(near(other).map(|x| (j, x)));
        }
        found.sort_by(|a, b| b.1.total_cmp(&a.1));
        found.truncate(limit);
        if let Some(metric) = metric {
            found.iter_mut().for_each(|h| h.1 = metric.score(h.1));
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Points would be looked for in the wrong part if this changed.
    #[test]
    fn a_point_stays_in_its_part() {
        let ids = [0, 1, 2, u64::MAX].map(PointId::Num);
        let uuid = PointId::Uuid(uuid::Uuid::from_u128(7));
        assert_eq!(ids.map(|id| part_of(id, 8)), [7, 4, 5, 4]);
        assert_eq!(ids.map(|id| part_of(id, 3)), [2, 1, 2, 1]);
        assert_eq!([8, 4, 2, 1].map(|n| part_of(uuid, n)), [6, 3, 1, 0]);
    }

    #[test]
    fn only_numbers_that_are_meant_divide() {
        for (v, n) in [("1", 1), ("8", 8), ("32", 32)] {
            assert_eq!(read(v), Ok(n));
        }
        for v in ["0", "33", "-1", "1.5", "true", "on", " 8", "8 parts", "99999999999999999999"] {
            assert!(read(v).unwrap_err().contains("from 1 to 32"), "{v}");
        }
        let parts = |divide, config| wanted(divide, &config).ok();
        // Without the setting, any number is accepted and has no effect.
        for n in [json!(null), json!(0), json!(8), json!(1000), json!(-1), json!("x")] {
            assert_eq!(parts(0, json!({"shard_number": n})), Some(1), "{n}");
        }
        assert_eq!([json!({}), json!({"shard_number": 3})].map(|c| parts(1, c)), [Some(1), Some(3)]);
        assert_eq!([json!({}), json!({"shard_number": 3})].map(|c| parts(8, c)), [Some(8), Some(3)]);
        assert_eq!([32, 33].map(|n| parts(1, json!({"shard_number": n}))), [Some(32), None]);
    }

    #[test]
    fn parts_get_an_equal_share() {
        for n in [2, 3, 8, 32] {
            let mut sizes = vec![0usize; n];
            (0..32_000).for_each(|i| sizes[part_of(PointId::Num(i), n)] += 1);
            let fair = 32_000 / n;
            assert!(sizes.iter().all(|s| s.abs_diff(fair) < fair / 5), "{sizes:?}");
        }
    }
}
