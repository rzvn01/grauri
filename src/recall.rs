//! Compares a few of the normal searches with the exact answer, in the background, so that
//! somebody notices when an index or short codes find less than they should.
use crate::collection::{Allowed, Inner, SearchParams};
use crate::db::Collection;
use crate::filter::Filter;
use crate::limits::weight;
use crate::parts::{by_score, part_of, Key, Parts, Scope, Scored, Search, Stored, What};
use crate::query::{count_of, parts_of, search_params};
use crate::types::{ApiResult, PointId, Vector};
use serde_json::Value;
use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{sync_channel, SyncSender};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

/// Results of the checks, for each collection.
#[derive(Default)]
pub struct Counts {
    checks: AtomicU64,
    expected: AtomicU64,
    found: AtomicU64,
}

type Named = (&'static str, fn(&Counts) -> &AtomicU64);
pub const NAMES: [Named; 3] = [
    ("recall_checks_total", |c| &c.checks),
    ("recall_expected_total", |c| &c.expected),
    ("recall_found_total", |c| &c.found),
];

/// Larger searches and filters are not copied.
const RESULTS: usize = 1000;
const FILTER: usize = 64 << 10;
/// A check rests this many times as long as it worked, and so does the next one.
const REST: u32 = 4;
const PAUSE: u32 = 100;
/// The collection is locked for about this long at a time.
const TURN: Duration = Duration::from_millis(2);
const STEP: usize = 1024;
/// A check that takes longer is given up.
const LONGEST: Duration = Duration::from_secs(600);

/// Lives only in memory, until it was compared.
struct Sample {
    collection: Weak<Collection>,
    using: String,
    query: Vec<f32>,
    /// The point whose vector was taken. The search does not return it.
    without: Option<PointId>,
    filters: Vec<Value>,
    take: usize,
    params: SearchParams,
}

static QUEUE: OnceLock<(Instant, SyncSender<Sample>)> = OnceLock::new();
/// Milliseconds after the start from which the next search may be taken.
static NEXT: AtomicU64 = AtomicU64::new(u64::MAX);

/// Takes at most one search in `seconds`.
pub fn start(seconds: u64) {
    let (send, samples) = sync_channel::<Sample>(1);
    let begin = Instant::now();
    if QUEUE.set((begin, send)).is_err() {
        return;
    }
    NEXT.store(0, Relaxed);
    let work = move || {
        for sample in samples {
            let mut busy = Duration::ZERO;
            // A mistake here must not end the checks. The message has no contents.
            let _ = catch_unwind(AssertUnwindSafe(|| check(&sample, &mut busy)));
            drop(sample);
            let pause = Duration::from_secs(seconds).max(busy * PAUSE);
            NEXT.store((begin.elapsed() + pause).as_millis() as u64, Relaxed);
        }
    };
    std::thread::Builder::new().name("recall".into()).spawn(work).expect("thread starts");
}

/// The first search among dense vectors in a query, with the filters that apply to it.
fn leaf<'a>(all: &Parts, body: &'a Value, take: usize, filters: &mut Vec<&'a Value>) -> Option<Sample> {
    let before = filters.len();
    filters.extend(body.get("filter").filter(|f| !f.is_null()));
    let parts = parts_of(body);
    if !parts.is_empty() {
        for part in parts {
            let take = count_of(part, "limit", 10).ok()?;
            if let Some(found) = leaf(all, part, take, filters) {
                return Some(found);
            }
        }
        filters.truncate(before);
        return None;
    }
    let using = body["using"].as_str().unwrap_or("");
    let q = &body["query"];
    let q = if q["nearest"].is_null() { q } else { &q["nearest"] };
    let params = search_params(body).ok()?;
    let suits = (1..=RESULTS).contains(&take)
        && body["query"]["mmr"].is_null()
        && body["lookup_from"].is_null()
        && all.approximate(using, take, params)
        && filters.iter().map(|f| weight(f)).sum::<usize>() <= FILTER;
    if !suits {
        filters.truncate(before);
        return None;
    }
    let without = if q.is_array() { None } else { PointId::parse(q).ok() };
    let query = match without {
        Some(id) => match all.vector(id.into(), using) {
            Stored::Here(v) => v,
            _ => return None,
        },
        None if q.is_array() => Vector::parse(q).ok()?,
        None => return None,
    };
    let Vector::Dense(query) = query else { return None };
    let filters = filters.iter().map(|f| (*f).clone()).collect();
    Some(Sample { collection: Weak::new(), using: using.into(), query, without, filters, take, params })
}

/// Hands over a search if it is time for one. Costs nothing otherwise.
pub fn offer(c: &Arc<Collection>, all: &Parts, body: &Value, take: usize) {
    let next = NEXT.load(Relaxed);
    let Some((begin, queue)) = QUEUE.get().filter(|_| next < u64::MAX) else { return };
    if (begin.elapsed().as_millis() as u64) < next {
        return;
    }
    let Some(mut sample) = leaf(all, body, take, &mut Vec::new()) else { return };
    // Only one of several requests at the same time.
    if NEXT.compare_exchange(next, u64::MAX, Relaxed, Relaxed).is_ok() {
        sample.collection = Arc::downgrade(c);
        if queue.try_send(sample).is_err() {
            NEXT.store(next, Relaxed);
        }
    }
}

/// None if the search was exact, or the collection changed too much meanwhile.
fn check(s: &Sample, busy: &mut Duration) -> Option<()> {
    let own: Vec<Filter> = s.filters.iter().filter_map(|f| Filter::parse(Some(f)).ok()?).collect();
    let refs: Vec<&Filter> = own.iter().collect();
    let filters = (!refs.is_empty()).then_some(&refs[..]);
    let without: HashSet<PointId> = s.without.into_iter().collect();
    let q = Vector::Dense(s.query.clone());
    let what = Search { using: &s.using, what: What::Nearest(&q, s.params) };
    let scope = Scope { filters, without: &without, among: None };
    let (states, mut found): (Vec<(u64, usize)>, Scored);
    let exact = {
        let c = s.collection.upgrade()?;
        let parts = c.read();
        let start = Instant::now();
        states = parts.each().map(|p| (p.generation, p.slots())).collect();
        if parts.compares_all(&scope) && !parts.settings().compressed(&s.using) {
            return None;
        }
        found = parts.best(&what, None, &scope, s.take).ok()?;
        let mut q = [(s.using.clone(), q.clone())];
        parts.settings().prepare(&mut q).ok()?;
        *busy += start.elapsed();
        q
    };
    let exact = |inner: &Inner, slots: Vec<u32>, k: usize| -> ApiResult<Scored> {
        let one = std::slice::from_ref(&exact[0].1);
        let found = inner.rank(&s.using, one, k, &Allowed::Few(slots), |x| x[0])?;
        Ok(found.into_iter().map(|(slot, x)| (inner.key(slot), x)).collect())
    };

    // In small parts: while somebody waits for a change, new searches wait too.
    let begin = Instant::now();
    let (mut best, mut step): (Scored, usize) = (Vec::new(), STEP);
    for (i, (generation, total)) in states.iter().enumerate() {
        let mut at = 0;
        while at < *total {
            let c = s.collection.upgrade()?;
            let inner = c.parts[i].read();
            if inner.generation != *generation || begin.elapsed() > LONGEST {
                return None;
            }
            let start = Instant::now();
            let end = (at + step).min(*total);
            let part = at as u32..end as u32;
            let own: HashSet<u32> = without.iter().filter_map(|id| inner.slot(*id)).collect();
            let slots = part.filter(|x| !own.contains(x) && inner.matches(*x, filters)).collect();
            best.extend(exact(&inner, slots, s.take).ok()?);
            drop(inner);
            best.sort_by(by_score);
            best.truncate(s.take);
            let time = start.elapsed();
            *busy += time;
            at = end;
            if time > TURN {
                step = (step / 2).max(STEP);
            } else if time < TURN / 2 {
                step *= 2;
            }
            drop(c);
            std::thread::sleep(time * REST);
        }
    }

    let c = s.collection.upgrade()?;
    let parts = c.read();
    if parts.each().zip(&states).any(|(p, s)| p.generation != s.0) {
        return None;
    }
    let start = Instant::now();
    // Points may have changed since the first search, so what a second one finds counts too.
    found.extend(parts.best(&what, None, &scope, s.take).ok()?);
    // Those that were written since the first search were not compared.
    let still = |k: &Key| {
        let i = part_of(k.id, states.len());
        let inner = parts.each().nth(i).expect("every id has a part");
        inner.at(*k).filter(|x| (*x as usize) < states[i].1 && inner.matches(*x, filters)).map(|x| (i, x))
    };
    best.retain(|h| still(&h.0).is_some());
    let mut own = vec![Vec::new(); states.len()];
    for (i, slot) in found.iter().filter_map(|h| still(&h.0)).collect::<HashSet<_>>() {
        own[i].push(slot);
    }
    // Another point at the same distance is as good.
    let edge = best.last()?.1;
    let mut good = 0;
    for (inner, mut slots) in parts.each().zip(own) {
        slots.sort_unstable();
        let n = slots.len();
        good += exact(inner, slots, n).ok()?.iter().filter(|h| h.1 >= edge).count();
    }
    *busy += start.elapsed();
    c.recall.checks.fetch_add(1, Relaxed);
    c.recall.expected.fetch_add(best.len() as u64, Relaxed);
    c.recall.found.fetch_add(good.min(best.len()) as u64, Relaxed);
    Some(())
}
