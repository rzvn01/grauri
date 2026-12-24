//! A collection is held in one or several parts, and this is what lies between them and the
//! requests.
//!
//! `Part` is all that a request asks of a part. What goes in and what comes out is plain data:
//! nothing borrowed from one part is used in another one, and points are named by their ids. So
//! a part can be in another process, which then answers the same calls. `Parts` is the asking
//! side. It splits a request, calls the parts and merges what they return, so that the answer is
//! the one of an undivided collection. A single part is asked in the same way, without merging.
//!
//! Limits and rules for documents belong to the thread of the request. The parts are called in
//! this thread one after the other, and so share one budget. Another process needs the rest of
//! the budget and the rules together with the call.
use crate::collection::{Allowed, Inner, Later, SearchParams};
use crate::db::{Change, Own, Update};
use crate::explain::{self, Sent};
use crate::filter::{hash, parse_date, Filter};
use crate::formula::{Expr, Row};
use crate::limits::{borrow, spend, tick, weight, Held};
use crate::packed::View;
use crate::query::Shape;
use crate::types::{ApiError, ApiResult, Fault, PointId, Vector};
use parking_lot::{RwLock, RwLockReadGuard};
use serde_json::{json, Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::OnceLock;

/// Every search visits all parts, so many of them cost much.
const MOST: usize = 32;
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

/// Names a point. The slot is a hint for its part, which looks the id up if another point is
/// there now. It means nothing to other parts.
#[derive(Clone, Copy, Debug)]
pub struct Key {
    pub id: PointId,
    slot: u32,
}

impl Key {
    pub fn new(id: PointId, slot: u32) -> Key {
        Key { id, slot }
    }

    pub fn hint(self) -> u32 {
        self.slot
    }
}

impl From<PointId> for Key {
    fn from(id: PointId) -> Key {
        Key { id, slot: u32::MAX }
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Key) -> bool {
        self.id == other.id
    }
}
impl Eq for Key {}
impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        match self.id {
            PointId::Num(n) => h.write_u64(n),
            PointId::Uuid(u) => h.write_u128(u.as_u128()),
        }
    }
}

pub type Scored = Vec<(Key, f32)>;
/// Bytes of one hit.
pub const SCORED: usize = std::mem::size_of::<(Key, f32)>();
/// Bytes of an entry in a table by key, with the room that tables keep free.
pub const ENTRY: usize = 96;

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

/// Which points a search may return.
#[derive(Clone, Copy)]
pub struct Scope<'a> {
    pub filters: Option<&'a [&'a Filter]>,
    pub without: &'a HashSet<PointId>,
    pub among: Option<&'a [Key]>,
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
    candidate: u32,
    branch: u32,
    score: f32,
}

/// What the branches of a query found, each point once.
#[derive(Default)]
pub struct Candidates {
    pub keys: Vec<Key>,
    /// By candidate, then branch. Only a formula needs them.
    scores: Vec<Given>,
}

impl Candidates {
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

    /// The scores of one candidate.
    fn of(&self, candidate: usize) -> &[Given] {
        let from = self.scores.partition_point(|s| (s.candidate as usize) < candidate);
        let all = &self.scores[from..];
        &all[..all.partition_point(|s| s.candidate as usize == candidate)]
    }

    /// Those of one part. `at` tells where its points were.
    fn part(&self, keys: Vec<Key>, at: &[usize]) -> Candidates {
        let mut scores = Vec::new();
        for (candidate, old) in at.iter().enumerate() {
            scores.extend(self.of(*old).iter().map(|s| Given { candidate: candidate as u32, ..*s }));
        }
        Candidates { keys, scores }
    }
}

pub struct Order<'a> {
    pub key: &'a str,
    pub desc: bool,
    pub from: Option<f64>,
}

impl Order<'_> {
    fn compare(&self, a: &(f64, Key, Value), b: &(f64, Key, Value)) -> Ordering {
        let by = a.0.total_cmp(&b.0).then_with(|| a.1.id.cmp(&b.1.id));
        if self.desc {
            by.reverse()
        } else {
            by
        }
    }
}

/// The vector of a point that a request names.
#[derive(Clone)]
pub enum Stored {
    NoPoint,
    NoVector,
    Here(Vector),
}

impl Stored {
    pub fn weight(&self) -> usize {
        if let Stored::Here(v) = self {
            v.weight()
        } else {
            0
        }
    }
}

/// Values and how many points have them, by their text.
pub type Facets = BTreeMap<String, (Value, usize)>;

/// All that is asked of a part. Filters go as their JSON to another process, and what was found
/// out for them before (`Filter::known`) stays in the part.
///
/// A point that is named can be gone or hidden by the time of the call. It is left out then.
pub trait Part {
    /// Room for points, also of deleted ones. Decides whether a search compares everything.
    fn slots(&self) -> usize;
    fn count(&self, filter: Option<&Filter>) -> usize;
    /// The first points in the order of the ids.
    fn scan(&self, from: Option<PointId>, filters: Option<&[&Filter]>, limit: usize) -> Vec<Key>;
    /// Random points, and how many there are to choose from.
    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<Key>, usize);
    /// Points by a value in their payload. With `once`, each point only with its first value.
    fn ordered(&self, by: &Order, scope: &Scope, once: bool, limit: usize) -> Vec<(f64, Key, Value)>;
    /// Statistics for the terms of a query, among all points or those of a corpus.
    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts>;
    /// The best points with their similarities, equal ones by id. `counts` are for all parts.
    fn best(&self, s: &Search, scope: &Scope, counts: &Counts, take: usize) -> ApiResult<Scored>;
    /// Compares all points with a similarity.
    fn tally(&self, s: &Search, scope: &Scope, counts: &Counts, own: f32) -> ApiResult<Tally>;
    /// An error comes with the place of its candidate.
    fn formula(
        &self,
        f: &Expr,
        defaults: &Value,
        scope: &Scope,
        of: &Candidates,
    ) -> Result<Scored, (usize, ApiError)>;
    fn vectors(&self, keys: &[Key], name: &str) -> Vec<Stored>;
    /// Values that can name a group.
    fn values(&self, keys: &[Key], path: &str) -> Vec<Vec<Value>>;
    fn points(&self, keys: &[Key], shape: &Shape) -> Vec<Option<Map<String, Value>>>;
    /// Adds the numbers of this part. Payloads that are returned have to be counted once the
    /// parts are not held any more. Another process does both itself and sends its numbers.
    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later>;
    /// Whether a point passes the filters, and the conditions that it fails.
    fn failed(&self, key: Key, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)>;
    /// What an update means for the points of this part. `own` are those that it names. An error
    /// comes with the place of the point in the request.
    fn changes(&self, update: &Update, own: Own) -> Result<Vec<Change>, (usize, ApiError)>;
}

/// Counts large values that are collected for a moment.
#[derive(Default)]
struct Pending(usize, Vec<Option<Held>>);

impl Pending {
    fn add(&mut self, bytes: usize) {
        self.0 += bytes;
        if self.0 >= 1 << 20 {
            self.1.push(borrow(std::mem::take(&mut self.0)));
        }
    }
}

impl Inner {
    /// The slot of a point, unless it is hidden.
    fn shown_at(&self, k: &Key) -> Option<u32> {
        self.at(*k).filter(|s| crate::rights::shows(self, *s))
    }

    fn within<T>(&self, scope: &Scope, f: impl FnOnce(&Allowed) -> T) -> T {
        let without = scope.without.iter().filter_map(|id| self.at((*id).into())).collect();
        let among = scope.among.map(|a| a.iter().filter_map(|k| self.at(*k)).collect::<Vec<_>>());
        f(&self.allowed(scope.filters, &without, among.as_deref()))
    }

    fn find(&self, s: &Search, allowed: &Allowed, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>> {
        match s.what {
            What::Nearest(q, p) => self.nearest(s.using, q, take, allowed, p, Some(c)),
            What::Examples(all, blend) => self.rank(s.using, all, take, allowed, |s| blend.score(s)),
            What::Text { words, k, b } => self.text_scores(s.using, words, (k, b), take, c, allowed),
        }
    }
}

impl Part for Inner {
    fn slots(&self) -> usize {
        self.slots()
    }

    fn count(&self, filter: Option<&Filter>) -> usize {
        filter.map_or_else(|| self.len(), |f| self.scan(None, Some(&[f])).count())
    }

    fn scan(&self, from: Option<PointId>, filters: Option<&[&Filter]>, limit: usize) -> Vec<Key> {
        self.scan(from, filters).take(limit).map(|s| self.key(s)).collect()
    }

    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<Key>, usize) {
        let mut slots: Vec<u32> = self.scan(None, filters).collect();
        let total = slots.len();
        let mut random = random();
        let n = n.min(total);
        for i in 0..n {
            slots.swap(i, i + random(total - i));
        }
        (slots[..n].iter().map(|s| self.key(*s)).collect(), total)
    }

    fn ordered(&self, by: &Order, scope: &Scope, once: bool, limit: usize) -> Vec<(f64, Key, Value)> {
        let mut rows: Vec<(f64, Key, Value)> = Vec::new();
        let mut size = Pending::default();
        let among: Option<HashSet<u32>> = scope.among.map(|a| a.iter().filter_map(|k| self.at(*k)).collect());
        let slots = self.scan(None, scope.filters);
        let slots = slots.filter(|s| among.as_ref().is_none_or(|a| a.contains(s)));
        self.each_payload(slots, |slot, p| {
            for v in p.at(by.key).into_iter().flat_map(View::each) {
                let Some(x) = v.as_f64().or_else(|| parse_date(v.as_str()?)) else { continue };
                if by.from.is_none_or(|f| if by.desc { x <= f } else { x >= f }) {
                    let shown = if v.as_str().is_some() { json!((x * 1e6) as i64) } else { v.value() };
                    spend(56);
                    // For the id, only until the best ones are known.
                    size.add(24);
                    rows.push((x, self.key(slot), shown));
                }
            }
        });
        rows.sort_by(|a, b| by.compare(a, b));
        if once {
            let _held = borrow(rows.len() * ENTRY);
            let mut seen = HashSet::new();
            rows.retain(|r| seen.insert(r.1));
        }
        rows.truncate(limit);
        rows
    }

    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts> {
        let corpus = corpus.map(|f| self.scan(None, Some(&[f])).collect::<HashSet<u32>>());
        Ok(match s.what {
            What::Nearest(Vector::Sparse(terms, _), _) => self.term_counts(s.using, terms, corpus.as_ref()),
            What::Text { words, .. } => self.word_counts(s.using, words, corpus.as_ref())?,
            _ => Counts::default(),
        })
    }

    fn best(&self, s: &Search, scope: &Scope, counts: &Counts, take: usize) -> ApiResult<Scored> {
        let found = self.within(scope, |allowed| self.find(s, allowed, counts, take))?;
        // The hits exist twice for a moment.
        let _held = borrow(found.len() * (SCORED + 8));
        Ok(found.into_iter().map(|(slot, x)| (self.key(slot), x)).collect())
    }

    fn tally(&self, s: &Search, scope: &Scope, counts: &Counts, own: f32) -> ApiResult<Tally> {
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
            let found = self.find(s, allowed, counts, self.slots())?;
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
        f: &Expr,
        defaults: &Value,
        scope: &Scope,
        of: &Candidates,
    ) -> Result<Scored, (usize, ApiError)> {
        let mut out = Vec::new();
        for (i, k) in of.keys.iter().enumerate().filter(|(_, k)| !scope.without.contains(&k.id)) {
            let Some(slot) = self.at(*k).filter(|s| self.matches(*s, scope.filters)) else { continue };
            let raw = self.raw(slot);
            let scores = of.of(i);
            let score = |b: usize| scores.binary_search_by_key(&b, |s| s.branch as usize).ok();
            let row = Row {
                payload: raw.view(),
                scores: &|b| score(b).map(|at| scores[at].score),
                matches: &|f| self.matches(slot, Some(&[f])),
                defaults,
            };
            out.push((*k, f.score(&row).map_err(|e| (i, e))?));
        }
        Ok(out)
    }

    fn vectors(&self, keys: &[Key], name: &str) -> Vec<Stored> {
        let mut size = Pending::default();
        let one = |k: &Key| {
            let Some(slot) = self.shown_at(k) else { return Stored::NoPoint };
            let Some(v) = self.vector(slot, name) else { return Stored::NoVector };
            size.add(v.weight());
            Stored::Here(v)
        };
        keys.iter().map(one).collect()
    }

    fn values(&self, keys: &[Key], path: &str) -> Vec<Vec<Value>> {
        let names = |v: &Value| v.is_string() || v.is_i64() || v.is_u64();
        let mut size = Pending::default();
        let one = |k: &Key| {
            let Some(slot) = self.shown_at(k) else { return Vec::new() };
            let raw = self.raw(slot);
            let all = raw.view().at(path).into_iter().flat_map(View::each).map(View::value).filter(names);
            all.inspect(|v| size.add(weight(v))).collect()
        };
        keys.iter().map(one).collect()
    }

    fn points(&self, keys: &[Key], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        let slots: Vec<Option<u32>> = keys.iter().map(|k| self.shown_at(k)).collect();
        shape.expect(self, slots.iter().copied().flatten());
        slots.into_iter().map(|s| Some(shape.point(self, s?))).collect()
    }

    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later> {
        self.each_passing(filter, |p| tell(p, path, all))
    }

    fn failed(&self, key: Key, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        let Some(slot) = self.shown_at(&key) else { return Ok((false, Vec::new())) };
        Ok((self.matches(slot, Some(filters)), explain::conditions(self, slot, sent)?))
    }

    fn changes(&self, update: &Update, own: Own) -> Result<Vec<Change>, (usize, ApiError)> {
        update.changes(own, self)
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

/// Better similarities first, then smaller ids.
pub fn by_score(a: &(Key, f32), b: &(Key, f32)) -> Ordering {
    b.1.total_cmp(&a.1).then_with(|| a.0.id.cmp(&b.0.id))
}

/// All parts of a collection, held by one request.
///
/// The locks are taken together and in ascending order, by readers and by whoever changes
/// several parts, so nobody can wait for each other. Nobody asks for a second collection or for
/// the same one again meanwhile. While they are held, the request sees one state. With parts in
/// other processes that ends: each call then sees the state of its own moment.
pub struct Parts<'a>(Vec<RwLockReadGuard<'a, Inner>>);

impl<'a> Parts<'a> {
    pub fn new(all: &'a [RwLock<Inner>]) -> Parts<'a> {
        Parts(all.iter().map(|p| p.read()).collect())
    }

    /// Only for what is the same in all parts: vector names, their settings, and the settings
    /// of payload indexes. The asking side knows these without a call.
    pub fn settings(&self) -> &Inner {
        &self.0[0]
    }

    /// The parts themselves, for work in the background that each process does for its own.
    pub fn each(&self) -> impl Iterator<Item = &Inner> {
        self.0.iter().map(|p| &**p)
    }

    /// Whether a search in these vectors may miss some of the nearest points.
    pub fn approximate(&self, name: &str, k: usize, p: SearchParams) -> bool {
        let p = SearchParams { slots: self.slots(), ..p };
        self.each().any(|part| part.approximate(name, k, p))
    }

    /// Whether so few points pass that a search compares them one by one.
    pub fn compares_all(&self, scope: &Scope) -> bool {
        self.each().all(|part| part.within(scope, |allowed| matches!(allowed, Allowed::Few(_))))
    }

    fn all(&self) -> impl Iterator<Item = &(impl Part + 'a)> {
        self.0.iter().map(|p| &**p)
    }

    fn of(&self, k: Key) -> &(impl Part + 'a) {
        &*self.0[part_of(k.id, self.0.len())]
    }

    fn alone(&self) -> bool {
        self.0.len() == 1
    }

    /// Calls `f` for each part with its own points. Answers come in the order of the keys.
    fn ask<T>(&self, keys: &[Key], f: impl Fn(&dyn Part, &[Key]) -> Vec<T>) -> Vec<T> {
        if self.alone() {
            return f(&*self.0[0], keys);
        }
        let mut out: Vec<Option<T>> = keys.iter().map(|_| None).collect();
        for (part, (own, at)) in self.0.iter().zip(self.split(keys)) {
            if !own.is_empty() {
                f(&**part, &own).into_iter().zip(at).for_each(|(x, i)| out[i] = Some(x));
            }
        }
        out.into_iter().map(|x| x.expect("every key belongs to one part")).collect()
    }

    /// The points of each part, and where they were in the list.
    fn split(&self, keys: &[Key]) -> Vec<(Vec<Key>, Vec<usize>)> {
        let mut out = vec![(Vec::new(), Vec::new()); self.0.len()];
        for (i, k) in keys.iter().enumerate() {
            let own = &mut out[part_of(k.id, self.0.len())];
            own.0.push(*k);
            own.1.push(i);
        }
        out
    }

    /// Calls `f` for each part with the candidates that are its own.
    fn scoped(&self, scope: &Scope, mut f: impl FnMut(&dyn Part, &Scope) -> ApiResult<()>) -> ApiResult<()> {
        let own = scope.among.filter(|_| !self.alone()).map(|a| self.split(a));
        let _held = borrow(own.iter().flatten().map(|o| o.0.len() * SCORED).sum());
        for (i, part) in self.0.iter().enumerate() {
            let among = own.as_ref().map_or(scope.among, |o| Some(&o[i].0));
            f(&**part, &Scope { among, ..*scope })?;
        }
        Ok(())
    }

    pub fn count(&self, filter: Option<&Filter>) -> usize {
        self.all().map(|p| p.count(filter)).sum()
    }

    pub fn slots(&self) -> usize {
        self.all().map(|p| p.slots()).sum()
    }

    pub fn indexed(&self) -> usize {
        self.each().map(|p| p.indexed()).sum()
    }

    pub fn payloads_failed(&self) -> bool {
        self.each().any(|p| p.payloads_failed())
    }

    pub fn scan(&self, from: Option<PointId>, filters: Option<&[&Filter]>, limit: usize) -> Vec<Key> {
        if self.alone() {
            return Part::scan(&*self.0[0], from, filters, limit);
        }
        let mut out = Vec::new();
        for p in self.all() {
            let found = p.scan(from, filters, limit);
            let _held = borrow((out.len() + found.len()) * std::mem::size_of::<Key>());
            out.extend(found);
            out.sort_by_key(|k: &Key| k.id);
            out.truncate(limit);
        }
        out
    }

    /// Every choice of `n` points is as likely as every other one.
    pub fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> Vec<Key> {
        let mut from: Vec<_> = self.all().map(|p| p.sample(filters, n)).collect();
        if let [one] = &mut from[..] {
            return std::mem::take(&mut one.0);
        }
        let _held = borrow(from.iter().map(|f| f.0.len()).sum::<usize>() * std::mem::size_of::<Key>());
        let mut random = random();
        let mut out = Vec::new();
        let mut left: usize = from.iter().map(|f| f.1).sum();
        while out.len() < n && left > 0 {
            let mut at = random(left);
            for (own, total) in &mut from {
                if at < *total {
                    out.extend(own.pop());
                    *total -= 1;
                    left -= 1;
                    break;
                }
                at -= *total;
            }
        }
        out
    }

    pub fn ordered(&self, by: &Order, scope: &Scope, once: bool, limit: usize) -> Vec<(Key, Value)> {
        let mut rows = Vec::new();
        let done = self.scoped(scope, |p, own| {
            rows.extend(p.ordered(by, own, once, limit));
            Ok(())
        });
        debug_assert!(done.is_ok());
        if !self.alone() {
            rows.sort_by(|a, b| by.compare(a, b));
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
            self.all().try_for_each(|p| p.counts(s, corpus).map(|c| sum.add(&c)))?;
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
        self.scoped(scope, |p, own| {
            let found = p.best(&s, own, &counts, take)?;
            if self.alone() {
                all = found;
                return Ok(());
            }
            // Never more than twice of what is asked for.
            let _held = borrow((all.len() + found.len()) * SCORED);
            all.extend(found);
            all.sort_by(by_score);
            all.truncate(take);
            Ok(())
        })?;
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
        let only = Scope { filters: None, without: &HashSet::new(), among: Some(&[k]) };
        let own = self.of(k).best(s, &only, &counts, 1)?.first().map(|h| h.1);
        let mut sum = Tally::default();
        if let Some(own) = own {
            self.scoped(scope, |p, scope| {
                let t = p.tally(s, scope, &counts, own)?;
                sum.better += t.better;
                sum.equal += t.equal;
                sum.compared += t.compared;
                Ok(())
            })?;
        }
        Ok((own, sum))
    }

    /// Scores by a formula, in no order.
    pub fn formula(&self, f: &Expr, defaults: &Value, scope: &Scope, of: &Candidates) -> ApiResult<Scored> {
        if self.alone() {
            return self.0[0].formula(f, defaults, scope, of).map_err(|e| e.1);
        }
        let _held = borrow(of.keys.len() * SCORED + of.scores.len() * std::mem::size_of::<Given>());
        let mut out = Vec::new();
        let mut failed: Option<(usize, ApiError)> = None;
        for (part, (keys, at)) in self.all().zip(self.split(&of.keys)) {
            match part.formula(f, defaults, scope, &of.part(keys, &at)) {
                Ok(found) => out.extend(found),
                // The first candidate that fails is the one to name, as in a single part.
                Err((i, e)) if failed.as_ref().is_none_or(|f| at[i] < f.0) => failed = Some((at[i], e)),
                Err(_) => {}
            }
        }
        failed.map_or(Ok(out), |f| Err(f.1))
    }

    fn vectors(&self, keys: &[Key], name: &str) -> Vec<Stored> {
        self.ask(keys, |p, own| p.vectors(own, name))
    }

    pub fn vector(&self, k: Key, name: &str) -> Stored {
        self.vectors(&[k], name).pop().unwrap_or(Stored::NoPoint)
    }

    /// The vectors of a few points that a request names as examples. They count until the second
    /// value is dropped.
    pub fn examples(&self, ids: &[PointId], name: &str) -> (Vec<Stored>, Option<Held>) {
        let keys: Vec<Key> = ids.iter().map(|id| (*id).into()).collect();
        let found = self.vectors(&keys, name);
        let held = borrow(found.iter().map(Stored::weight).sum());
        (found, held)
    }

    /// Calls `f` for every hit with the values that can name its group.
    pub fn values(&self, hits: &[(Key, f32)], path: &str, mut f: impl FnMut(&(Key, f32), Vec<Value>)) {
        for some in hits.chunks(TOGETHER) {
            let keys: Vec<Key> = some.iter().map(|h| h.0).collect();
            let found = self.ask(&keys, |p, own| p.values(own, path));
            let _held = borrow(found.iter().flatten().map(weight).sum());
            some.iter().zip(found).for_each(|(h, values)| f(h, values));
        }
    }

    pub fn points(&self, keys: &[Key], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        let mut out = Vec::with_capacity(keys.len().min(TOGETHER));
        // Payloads in files are fetched side by side, but the system keeps only so much.
        for some in keys.chunks(TOGETHER) {
            out.extend(self.ask(some, |p, own| p.points(own, shape)));
        }
        out
    }

    pub fn failed(&self, k: Key, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        self.of(k).failed(k, filters, sent)
    }

    /// What an update changes in each part. Nothing is changed if any part refuses.
    pub fn changes(&self, mut update: Update) -> ApiResult<Vec<Vec<Change>>> {
        let (own, mut out) = (update.split(self.0.len()), Vec::new());
        let mut failed: Option<(usize, ApiError)> = None;
        for (part, own) in self.all().zip(own) {
            match part.changes(&update, own) {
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
        let later: Vec<Later> = self.all().filter_map(|p| p.facet(path, filter, &mut all)).collect();
        drop(self);
        later.into_iter().for_each(|l| l.each(|p| tell(p, path, &mut all)));
        all
    }

    /// Points that are compared with each other.
    pub fn group(&self, keys: Vec<Key>, using: &'a str) -> ApiResult<Group<'_>> {
        let settings = self.settings();
        if self.alone() {
            let slots: Vec<u32> = keys.iter().filter_map(|k| settings.at(*k)).collect();
            let place = slots.iter().enumerate().map(|(i, s)| (*s, i)).collect();
            let mut sorted = slots.clone();
            sorted.sort_unstable();
            return Ok(Group { using, settings, points: Points::Here { slots, place, sorted } });
        }
        let (mut vectors, mut size) = (Vec::new(), Pending::default());
        for some in keys.chunks(TOGETHER) {
            for v in self.vectors(some, using) {
                let v = if let Stored::Here(v) = v { Some(v) } else { None };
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
