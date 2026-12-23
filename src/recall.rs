//! Compares a few of the normal searches with the exact answer, in the background, so that
//! somebody notices when an index or short codes find less than they should.
use crate::collection::{Allowed, Inner, SearchParams};
use crate::db::Collection;
use crate::filter::Filter;
use crate::limits::weight;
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
    params: SearchParams<'static>,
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
fn leaf<'a>(inner: &Inner, body: &'a Value, take: usize, filters: &mut Vec<&'a Value>) -> Option<Sample> {
    let before = filters.len();
    filters.extend(body.get("filter").filter(|f| !f.is_null()));
    let parts = parts_of(body);
    if !parts.is_empty() {
        for part in parts {
            let take = count_of(part, "limit", 10).ok()?;
            if let Some(found) = leaf(inner, part, take, filters) {
                return Some(found);
            }
        }
        filters.truncate(before);
        return None;
    }
    let using = body["using"].as_str().unwrap_or("");
    let q = &body["query"];
    let q = if q["nearest"].is_null() { q } else { &q["nearest"] };
    let params = SearchParams { corpus: None, ..search_params(body, None).ok()? };
    let suits = (1..=RESULTS).contains(&take)
        && body["query"]["mmr"].is_null()
        && body["lookup_from"].is_null()
        && inner.approximate(using, take, params)
        && filters.iter().map(|f| weight(f)).sum::<usize>() <= FILTER;
    if !suits {
        filters.truncate(before);
        return None;
    }
    let without = if q.is_array() { None } else { PointId::parse(q).ok() };
    let query = match without {
        Some(id) => inner.vector(inner.slot(id)?, using)?,
        None if q.is_array() => Vector::parse(q).ok()?,
        None => return None,
    };
    let Vector::Dense(query) = query else { return None };
    let filters = filters.iter().map(|f| (*f).clone()).collect();
    Some(Sample { collection: Weak::new(), using: using.into(), query, without, filters, take, params })
}

/// Hands over a search if it is time for one. Costs nothing otherwise.
pub fn offer(c: &Arc<Collection>, inner: &Inner, body: &Value, take: usize) {
    let next = NEXT.load(Relaxed);
    let Some((begin, queue)) = QUEUE.get().filter(|_| next < u64::MAX) else { return };
    if (begin.elapsed().as_millis() as u64) < next {
        return;
    }
    let Some(mut sample) = leaf(inner, body, take, &mut Vec::new()) else { return };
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
    let mut without = HashSet::new();
    let (generation, total);
    let mut found: Vec<u32>;
    let q = {
        let c = s.collection.upgrade()?;
        let inner = c.inner.read();
        let start = Instant::now();
        (generation, total) = (inner.generation, inner.slots());
        without.extend(s.without.and_then(|id| inner.slot(id)));
        let allowed = inner.allowed(filters, &without, None);
        if matches!(allowed, Allowed::Few(_)) && !inner.compressed(&s.using) {
            return None;
        }
        let q = Vector::Dense(s.query.clone());
        found =
            inner.search(&s.using, &q, s.take, &allowed, s.params).ok()?.into_iter().map(|h| h.0).collect();
        let mut q = [(s.using.clone(), q)];
        inner.prepare(&mut q).ok()?;
        *busy += start.elapsed();
        q
    };
    let exact = |inner: &Inner, slots: Vec<u32>, k: usize| -> ApiResult<Vec<(u32, f32)>> {
        inner.rank(&s.using, std::slice::from_ref(&q[0].1), k, &Allowed::Few(slots), |x| x[0])
    };

    // In small parts: while somebody waits for a change, new searches wait too.
    let begin = Instant::now();
    let (mut best, mut at, mut step) = (Vec::new(), 0, STEP);
    while at < total {
        let c = s.collection.upgrade()?;
        let inner = c.inner.read();
        if inner.generation != generation || begin.elapsed() > LONGEST {
            return None;
        }
        let start = Instant::now();
        let end = (at + step).min(total);
        let part = at as u32..end as u32;
        let slots = part.filter(|x| !without.contains(x) && inner.matches(*x, filters)).collect();
        best.extend(exact(&inner, slots, s.take).ok()?);
        drop(inner);
        best.sort_by(|a, b| b.1.total_cmp(&a.1));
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

    let c = s.collection.upgrade()?;
    let inner = c.inner.read();
    if inner.generation != generation {
        return None;
    }
    let start = Instant::now();
    // Points may have changed since the first search, so what a second one finds counts too.
    let allowed = inner.allowed(filters, &without, None);
    let q = Vector::Dense(s.query.clone());
    found.extend(inner.search(&s.using, &q, s.take, &allowed, s.params).ok()?.into_iter().map(|h| h.0));
    let still = |x: u32| (x as usize) < total && inner.matches(x, filters);
    best.retain(|h| still(h.0));
    found.retain(|x| still(*x));
    found.sort_unstable();
    found.dedup();
    // Another point at the same distance is as good.
    let edge = best.last()?.1;
    let n = found.len();
    let good = exact(&inner, found, n).ok()?.iter().filter(|h| h.1 >= edge).count();
    *busy += start.elapsed();
    c.recall.checks.fetch_add(1, Relaxed);
    c.recall.expected.fetch_add(best.len() as u64, Relaxed);
    c.recall.found.fetch_add(good.min(best.len()) as u64, Relaxed);
    Some(())
}
