//! What one request that only reads may cost. A small request can ask for much work or a
//! huge answer, so both are counted while it runs, wherever that happens.
use crate::memory::{self, Arriving, Refused};
use crate::types::{ApiError, ApiResult};
use axum::body::{Bytes, HttpBody};
use http_body_util::BodyExt;
use parking_lot::Mutex;
use std::cell::{Cell, RefCell};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, SemaphorePermit};

/// Time for a request that only reads.
pub const USUAL: Duration = Duration::from_secs(30);
/// Estimated memory of one answer and of what it needs on the way.
const ONE: usize = 192 << 20;
/// The same for all answers that are being made or sent.
const ALL: usize = 256 << 20;
/// Without this, large requests at the same time could all refuse each other. One of them
/// may always go on.
static FIRST: AtomicBool = AtomicBool::new(false);

/// Counts so much more with all answers, also if there is no room for it. The error says whether
/// others are in the way. `own` is what the same request has there.
fn take(more: usize, first: &mut bool, own: &AtomicUsize) -> ApiResult<()> {
    // Added here first and taken away last, so nobody takes the own part for that of others.
    own.fetch_add(more, Ordering::SeqCst);
    let all = USED.fetch_add(more, Ordering::SeqCst) + more;
    let busy = || ApiError::Busy(BUSY.into());
    if memory::lacks(more) {
        // What others have comes back. Without them, the same request needs too much every time.
        let others = all > own.load(Ordering::SeqCst);
        return Err(if others { busy() } else { ApiError::BadRequest(SHORT.into()) });
    }
    if all > ALL && !*first {
        *first = !FIRST.swap(true, Ordering::Relaxed);
    }
    if all > ALL && !*first {
        return Err(busy());
    }
    Ok(())
}

const BUSY: &str = "too many large answers at the same time; try again in a moment";
const SHORT: &str =
    "the answer would be too large for the memory that is left; ask for fewer points at a time";
/// Time for others to finish before a large answer is refused.
const PATIENCE: Duration = Duration::from_secs(10);
/// Small answers do not count together.
const SMALL: usize = 4 << 20;
static USED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy)]
struct Work {
    until: Instant,
    /// All the time that it has, for the message.
    time: Duration,
    ticks: usize,
    bytes: usize,
    /// Part of `bytes` that is in `USED`.
    held: usize,
    first: bool,
}

thread_local! {
    static WORK: Cell<Option<Work>> = const { Cell::new(None) };
    /// What the request of this thread has in `USED`, in all its threads.
    static OWN: RefCell<Arc<AtomicUsize>> = RefCell::default();
}

/// Unwinds to `run`. Locks are released on the way.
struct Stop(ApiError);

/// Memory of an answer. To be dropped once the answer is written.
pub struct Held {
    counted: usize,
    size: usize,
    first: bool,
    own: Arc<AtomicUsize>,
}

impl Held {
    /// Estimated memory of the answer.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Counts all of it, because the client may take its time.
    pub fn whole(&mut self) -> ApiResult<()> {
        let more = self.size.saturating_sub(self.counted);
        self.counted += more;
        if more == 0 {
            return Ok(());
        }
        take(more, &mut self.first, &self.own)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        USED.fetch_sub(self.counted, Ordering::SeqCst);
        self.own.fetch_sub(self.counted, Ordering::SeqCst);
        if self.first {
            FIRST.store(false, Ordering::Relaxed);
        }
    }
}

/// Estimated memory of a point in an answer, without its payload and vectors.
pub const POINT: usize = 300;
/// The same for a hit that a branch of a query found.
pub const HIT: usize = 60;

/// A limit from a request, cut to what an answer can hold if each one takes so many bytes, and
/// one more, so that whoever counts them is stopped. Lists of points that are never returned
/// need not be made.
pub fn at_most(limit: usize, bytes: usize) -> usize {
    if WORK.get().is_none() {
        return limit;
    }
    limit.min(ONE / bytes + 1)
}

/// Whether the same request can go through a little later: others end, and memory that was freed
/// is soon back at the system.
fn passes(e: &ApiError) -> bool {
    matches!(e, ApiError::Busy(_)) || matches!(e, ApiError::BadRequest(m) if m == SHORT)
}

/// Like `run`, but if only the memory is in the way, this waits until others are done and begins
/// again. Nothing is held meanwhile: whoever waited with the lock of a collection would hold up
/// its changes, and with them everybody else. A `time` that the request asked for is for all of
/// it, waiting included. `f` is called once for a change, because that uses up what it was sent.
pub fn run_patiently<T>(
    reads: bool,
    time: Option<Duration>,
    mut f: impl FnMut() -> ApiResult<T>,
) -> (ApiResult<T>, Held) {
    let begin = Instant::now();
    let end = begin + PATIENCE;
    let time = time.filter(|_| reads).map(|t| t.min(USUAL));
    let mut pause = Duration::from_millis(5);
    let mut before = None;
    loop {
        let (done, held) = match time {
            Some(time) => within(begin + time, time, &mut f),
            None => run(reads, &mut f),
        };
        let e = match done {
            Err(e) if reads && passes(&e) => e,
            // Waiting took a part of the time, so this does not say that the request needs more.
            Err(ApiError::Late(m)) if time.is_some() => {
                return (Err(before.unwrap_or(ApiError::Late(m))), held);
            }
            done => return (done, held),
        };
        let over = time.is_some_and(|t| begin.elapsed() + pause > t);
        if over || Instant::now() + pause > end {
            return (Err(e), held);
        }
        before = Some(e);
        drop(held);
        std::thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(200));
    }
}

/// The time that a request asks for with `timeout`, in whole seconds. It can make the time that
/// the server gives shorter, never longer.
pub fn asked(args: &[(String, String)]) -> Result<Option<Duration>, String> {
    let Some((_, given)) = args.iter().find(|(k, _)| k == "timeout") else { return Ok(None) };
    match given.parse::<u64>() {
        Ok(seconds) if seconds > 0 => Ok(Some(Duration::from_secs(seconds).min(USUAL))),
        _ => Err("`timeout` must be a whole number of seconds, at least 1".into()),
    }
}

/// Runs `f` within the limits if it only reads. Changes always run to the end.
pub fn run<T>(reads: bool, f: impl FnOnce() -> ApiResult<T>) -> (ApiResult<T>, Held) {
    if !reads {
        return (f(), Held { counted: 0, size: 0, first: false, own: Arc::default() });
    }
    run_for(USUAL, f)
}

/// The same for a request that has only so much time.
pub fn run_for<T>(time: Duration, f: impl FnOnce() -> ApiResult<T>) -> (ApiResult<T>, Held) {
    let time = time.min(USUAL);
    within(Instant::now() + time, time, f)
}

/// Runs `f` until that moment at the latest. `time` is all that the request has.
fn within<T>(until: Instant, time: Duration, f: impl FnOnce() -> ApiResult<T>) -> (ApiResult<T>, Held) {
    // This thread can be in the middle of another request that asks a part in this process.
    let outer = WORK.replace(Some(Work { until, time, ticks: 0, bytes: 0, held: 0, first: false }));
    if outer.is_none() {
        OWN.set(Arc::default());
    }
    let done = catch_unwind(AssertUnwindSafe(f));
    let held = WORK.replace(outer).map_or((0, 0, false), |w| (w.held, w.bytes, w.first));
    let held = Held { counted: held.0, size: held.1, first: held.2, own: OWN.with_borrow(Arc::clone) };
    match done {
        Ok(r) => (r, held),
        Err(e) => match e.downcast::<Stop>() {
            Ok(s) => (Err(s.0), held),
            Err(e) => resume_unwind(e),
        },
    }
}

/// What a request is told that needs more than all its time.
fn late(time: Duration) -> ApiError {
    let n = time.as_secs_f64().ceil();
    let s = if n == 1.0 { "" } else { "s" };
    ApiError::Late(format!("the request needs more than {n} second{s}; make it smaller"))
}

/// An error of another cell, for the request of this thread. The cell knows only how much time
/// was left when it was asked.
pub fn own(e: ApiError) -> ApiError {
    match (e, WORK.get()) {
        (ApiError::Late(_), Some(w)) => late(w.time),
        // This is how version 0.16.0 and older ones say it.
        (ApiError::BadRequest(m), _) if m == BUSY => ApiError::Busy(m),
        (e, _) => e,
    }
}

/// Runs `f` without the limits of the request of this thread. For changes that are carried out for
/// it in this process: they always run to the end.
pub fn unlimited<T>(f: impl FnOnce() -> T) -> T {
    let outer = WORK.replace(None);
    let done = catch_unwind(AssertUnwindSafe(f));
    WORK.set(outer);
    done.unwrap_or_else(|e| resume_unwind(e))
}

/// Ends the request with this error, wherever it is. Only for requests that run within limits.
pub fn fail(e: ApiError) -> ! {
    // No message in the log, unlike a panic.
    resume_unwind(Box::new(Stop(e)))
}

/// The time that is left for the request of this thread, if it has a limit.
pub fn left() -> Option<Duration> {
    WORK.get().map(|w| w.until.saturating_duration_since(Instant::now()))
}

/// Calls `f` with every number below `n` at the same time, for work that mostly waits. What it
/// needs counts for the request of this thread, and if one of them is stopped, all are.
pub fn beside<T: Send>(n: usize, f: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let (outer, own) = (WORK.get(), OWN.with_borrow(Arc::clone));
    let one = |i: usize| {
        OWN.set(own.clone());
        let before = WORK.replace(outer.map(|w| Work { ticks: 0, bytes: 0, held: 0, first: false, ..w }));
        let done = catch_unwind(AssertUnwindSafe(|| f(i)));
        let w = WORK.replace(before);
        // The thread of the request counts it from here on.
        let held = |w: &Work| Held { counted: w.held, size: 0, first: w.first, own: own.clone() };
        w.iter().for_each(|w| drop(held(w)));
        (done, w.map_or(0, |w| w.bytes))
    };
    let slots: Vec<Mutex<Option<_>>> = (0..n).map(|_| Mutex::new(None)).collect();
    helpers::each(n, &|i| *slots[i].lock() = Some(one(i)));
    let done = slots.into_iter().map(|x| x.into_inner().expect("each one was called"));
    done.map(|(done, bytes)| {
        let done = done.unwrap_or_else(|e| resume_unwind(e));
        spend(bytes);
        done
    })
    .collect()
}

/// Threads that are used again. A new one costs more than a question to another machine.
mod helpers {
    use parking_lot::{Condvar, Mutex};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::{channel, Sender};
    use std::sync::Arc;
    use std::time::Duration;

    type Job = Box<dyn FnOnce() + Send>;
    static IDLE: Mutex<Vec<(u64, Sender<Job>)>> = Mutex::new(Vec::new());
    static LAST: AtomicU64 = AtomicU64::new(0);
    /// Without work, a thread ends after this time.
    const REST: Duration = Duration::from_secs(20);

    fn run(job: Job) {
        let idle = IDLE.lock().pop();
        let job = match idle {
            Some((_, to)) => match to.send(job) {
                Ok(()) => return,
                // It has just ended.
                Err(e) => e.0,
            },
            None => job,
        };
        let (tx, rx) = channel::<Job>();
        let own = LAST.fetch_add(1, Ordering::Relaxed);
        // If the system gives no more threads, the work is done here.
        let first = Arc::new(Mutex::new(Some(job)));
        let given = first.clone();
        let made = std::thread::Builder::new().name("beside".into()).spawn(move || {
            if let Some(job) = given.lock().take() {
                job();
            }
            loop {
                IDLE.lock().push((own, tx.clone()));
                match rx.recv_timeout(REST) {
                    Ok(job) => job(),
                    Err(_) => {
                        // Nobody may find it in the list any more. Somebody can be faster.
                        let mut idle = IDLE.lock();
                        let count = idle.len();
                        idle.retain(|x| x.0 != own);
                        if idle.len() < count {
                            return;
                        }
                        drop(idle);
                        match rx.recv() {
                            Ok(job) => job(),
                            Err(_) => return,
                        }
                    }
                }
            }
        });
        if made.is_err() {
            let job = first.lock().take();
            job.into_iter().for_each(|job| job());
        }
    }

    /// Calls that have not ended. Shared, because the last one still wakes the others up when
    /// they may be gone already.
    type Left = Arc<(Mutex<usize>, Condvar)>;

    /// Counts down, also if a call panics.
    struct Done(Left);

    impl Drop for Done {
        fn drop(&mut self) {
            *self.0 .0.lock() -= 1;
            self.0 .1.notify_all();
        }
    }

    /// Waits for all calls, also if the own one panics.
    struct Wait(Left);

    impl Drop for Wait {
        fn drop(&mut self) {
            let mut left = self.0 .0.lock();
            while *left > 0 {
                self.0 .1.wait(&mut left);
            }
        }
    }

    /// Calls `f` with 0 in this thread and with the others in helpers, and waits for all.
    pub fn each(n: usize, f: &(dyn Fn(usize) + Sync)) {
        let left: Left = Arc::new((Mutex::new(0), Condvar::new()));
        // Before anything borrowed goes away.
        let wait = Wait(left.clone());
        for i in 1..n {
            // One after the other, so that nobody waits for work that was never handed over.
            *left.0.lock() += 1;
            let done = Done(left.clone());
            let job: Box<dyn FnOnce() + Send + '_> = Box::new(move || {
                let _done = done;
                f(i);
            });
            // SAFETY: what the job borrows lives until `wait` is dropped, which is after the job has
            // dropped its last part, `Done`.
            run(unsafe { std::mem::transmute::<Box<dyn FnOnce() + Send + '_>, Job>(job) });
        }
        if n > 0 {
            f(0);
        }
        drop(wait);
    }
}

/// When the time of the request in this thread is over, if it has a limit.
pub fn until() -> Option<Instant> {
    WORK.get().map(|w| w.until)
}

/// Counts steps of about 100 ns.
#[inline]
pub fn tick(steps: usize) {
    WORK.with(|cell| {
        let Some(mut w) = cell.get() else { return };
        w.ticks += steps;
        if w.ticks > 20_000 {
            w.ticks = 0;
            if Instant::now() > w.until {
                fail(late(w.time));
            }
        }
        cell.set(Some(w));
    });
}

/// Counts memory that the answer needs.
pub fn spend(bytes: usize) {
    WORK.with(|cell| {
        let Some(mut w) = cell.get() else { return };
        w.bytes = w.bytes.saturating_add(bytes);
        if w.bytes > ONE {
            let why = "the answer would be too large; ask for fewer points at a time";
            fail(ApiError::BadRequest(why.into()));
        }
        if w.bytes > SMALL && w.bytes - w.held > (1 << 20) {
            let more = w.bytes - w.held;
            w.held = w.bytes;
            cell.set(Some(w));
            let room = OWN.with_borrow(|own| take(more, &mut w.first, own));
            cell.set(Some(w));
            if let Err(e) = room {
                fail(e);
            }
        }
        cell.set(Some(w));
    });
    tick(1 + bytes / 1024);
}

/// Large memory that a reader needs only for a moment. It counts with all answers until the
/// value is dropped.
pub fn borrow(bytes: usize) -> Option<Held> {
    let mut w = WORK.get().filter(|_| bytes >= 1 << 20)?;
    let own = OWN.with_borrow(Arc::clone);
    let room = take(bytes, &mut w.first, &own);
    // The right to go on belongs to the whole answer.
    WORK.set(Some(w));
    let held = Held { counted: bytes, size: bytes, first: false, own };
    if let Err(e) = room {
        drop(held);
        fail(e);
    }
    Some(held)
}

/// Estimated memory of a value.
pub fn weight(v: &serde_json::Value) -> usize {
    use serde_json::Value;
    32 + match v {
        Value::String(s) => s.len(),
        Value::Array(a) => a.iter().map(weight).sum(),
        Value::Object(o) => o.iter().map(|(k, v)| 64 + k.len() + weight(v)).sum(),
        _ => 0,
    }
}

/// Threads for requests and everything else that waits.
pub const THREADS: usize = 1024;

/// Changes that are carried out at the same time. Each keeps a thread, and if the storage stands
/// still, all of them do. With standbys, a look at `OWNER` follows each one and waits for the same
/// storage, so together they take half of the threads at most. The other half is for searches,
/// metrics and the rest, as many as if there were no changes. More at the same time would not be
/// faster: 256 writes that share a sync of 10 ms are 25,600 in a second.
static CHANGES: Semaphore = Semaphore::const_new(THREADS / 4);

/// Waits until one more change may begin. To be kept until it has ended, also if nobody waits
/// for its answer any more.
pub async fn change(reads: bool) -> Option<SemaphorePermit<'static>> {
    if reads {
        return None;
    }
    CHANGES.acquire().await.ok()
}

/// Bodies of readers that are being received, in KiB. They have a share of their own, so that
/// they cannot hold up changes.
static READS: Semaphore = Semaphore::const_new(128 << 10);

/// Memory of a request. To be kept as long as the body is in use.
#[derive(Default)]
pub struct Body {
    _read: Option<SemaphorePermit<'static>>,
    _change: Arriving,
}

/// Collects a body. Large ones take memory from the share part by part. Changes wait for it,
/// readers are refused.
pub async fn collect(
    mut body: axum::body::Body,
    limit: usize,
    reads: bool,
) -> Result<(Bytes, Body), Refused> {
    let large = || Refused::TooLarge(format!("the request is larger than {limit} bytes"));
    let mut all = Vec::new();
    let (mut read, mut change): (Option<SemaphorePermit>, Arriving) = Default::default();
    while let Some(part) = body.frame().await {
        let part = part.map_err(|_| Refused::TooLarge("the request is incomplete".into()))?;
        let Ok(part) = part.into_data() else { continue };
        if all.len() + part.len() > limit {
            return Err(large());
        }
        if all.is_empty() && body.is_end_stream() {
            // It is in memory as a whole, and was counted where it was collected.
            return Ok((part, Body::default()));
        }
        all.extend_from_slice(&part);
        if !reads {
            if all.len() > (256 << 10) + change.bytes() {
                change.grow(1 << 20).await?;
            }
            continue;
        }
        let have = read.as_ref().map_or(0, |h| h.num_permits() << 10);
        if all.len() > (256 << 10) + have {
            let more = READS.try_acquire_many(1024).map_err(|_| Refused::Busy)?;
            match &mut read {
                Some(h) => h.merge(more),
                None => read = Some(more),
            }
        }
    }
    Ok((all.into(), Body { _read: read, _change: change }))
}

/// Memory that a change needs while it is carried out: the text, its values, and the points
/// that are made from them.
pub fn estimate(bytes: usize, values: usize) -> usize {
    bytes * 2 + values * 44
}

/// Number of fields in a message of gRPC, at most `most`, and of floats in lists. Without the
/// types, everything that can be a message is counted as one, which numbers and texts hardly
/// ever are.
pub fn fields(raw: &[u8], most: usize) -> (usize, usize) {
    fn number(raw: &[u8], at: &mut usize) -> Option<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let b = *raw.get(*at)?;
            *at += 1;
            n |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Some(n);
            }
        }
        None
    }
    /// None if this is no message.
    fn walk(raw: &[u8], level: usize, left: &mut usize, floats: &mut usize) -> Option<usize> {
        let (mut at, mut n) = (0, 0);
        while at < raw.len() {
            let tag = number(raw, &mut at)?;
            if tag >> 3 == 0 {
                return None;
            }
            n += 1;
            *left = left.saturating_sub(1);
            if *left == 0 {
                return Some(n);
            }
            match tag & 7 {
                0 => drop(number(raw, &mut at)?),
                1 => at += 8,
                5 => at += 4,
                2 => {
                    let len = number(raw, &mut at)? as usize;
                    let inner = raw.get(at..at.checked_add(len)?)?;
                    let before = *floats;
                    let inside = if level < 100 { walk(inner, level + 1, left, floats) } else { None };
                    if inside.is_none() {
                        *floats = before;
                        if len >= 8 && len.is_multiple_of(4) && std::str::from_utf8(inner).is_err() {
                            *floats += len / 4;
                        }
                    }
                    n += inside.unwrap_or(0);
                    at += len;
                }
                _ => return None,
            }
        }
        (at == raw.len()).then_some(n)
    }
    let (mut at, mut n, mut floats) = (0, 0, 0);
    // Each message has a flag and its length in front.
    while let Some(head) = raw.get(at..at + 5) {
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let Some(message) = raw.get(at + 5..(at + 5).saturating_add(len)) else { break };
        n += walk(message, 0, &mut most.saturating_mul(4), &mut floats).unwrap_or(0);
        at += 5 + len;
    }
    (n.min(most), floats)
}

/// Steps since the clock was looked at.
#[cfg(test)]
pub fn ticks() -> usize {
    WORK.get().map_or(0, |w| w.ticks)
}

/// For tests that use up the memory for all readers.
#[cfg(test)]
pub static ALONE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_beside_each_other_counts_for_one_request() {
        let _alone = ALONE.lock();
        for _ in 0..200 {
            let (r, held) = run(true, || {
                Ok(beside(5, |i| {
                    spend(1000 * i);
                    // The same thread can answer another request in between.
                    let (inner, other) = run(true, || {
                        spend(7);
                        Ok(i)
                    });
                    assert_eq!((inner.unwrap(), other.size()), (i, 7));
                    i * i
                }))
            });
            assert_eq!((r.unwrap(), held.size()), (vec![0, 1, 4, 9, 16], 10_000));
        }
        // One that is stopped stops all, after the others have ended.
        let ended = AtomicUsize::new(0);
        let (r, _held) = run(true, || {
            Ok(beside(4, |i| {
                if i == 2 {
                    fail(ApiError::NotFound("two".into()));
                }
                std::thread::sleep(Duration::from_millis(20));
                ended.fetch_add(1, Ordering::SeqCst);
            }))
        });
        assert!(matches!(r, Err(ApiError::NotFound(m)) if m == "two"));
        assert_eq!(ended.load(Ordering::SeqCst), 3);
        // In a thread without a limit nothing is counted.
        assert_eq!(beside(3, |i| i), [0, 1, 2]);
        assert!(beside(0, |i| i).is_empty());
    }

    #[test]
    fn counts_the_fields_of_messages() {
        let framed = |m: &[u8]| [&[0][..], &(m.len() as u32).to_be_bytes(), m].concat();
        // Field 1 with an empty message, many times.
        assert_eq!(fields(&framed(&[0x0a, 0].repeat(5000)), 1 << 20), (5000, 0));
        // The same inside of another message.
        let inner = [0x0a, 0].repeat(50);
        let outer = [&[0x12, 100][..], &inner].concat();
        assert_eq!(fields(&framed(&outer), 1 << 20), (51, 0));
        // A vector counts as one field, whatever its numbers are.
        for x in [0.0f32, 1.0, -0.37, 1e-9, 123.456] {
            let numbers: Vec<u8> = x.to_le_bytes().repeat(16);
            let v = [&[0x0a, 64][..], &numbers].concat();
            assert!(fields(&framed(&v), 1 << 20).0 <= 33, "{x}");
        }
        for raw in [&b""[..], &[0, 0, 0], &framed(&[0xff; 9])] {
            assert_eq!(fields(raw, 10), (0, 0));
        }
        assert_eq!(fields(&framed(&[0x0a, 0].repeat(5000)), 100).0, 100);
        // The floats of a vector are seen as such, a text is not.
        let numbers: Vec<u8> = (0..384).flat_map(|i| (i as f32 * 0.37 - 70.0).to_le_bytes()).collect();
        let v = [&[0x0a, 0x80, 0x0c][..], &numbers].concat();
        let text = [&[0x12, 40][..], &b"four words and more ".repeat(2)].concat();
        assert_eq!(fields(&framed(&[v, text].concat()), 1 << 20), (2, 384));
    }

    #[test]
    fn large_answers_wait_for_each_other() {
        let _alone = ALONE.lock();
        let (all, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|s| {
            for _ in 0..24 {
                s.spawn(|| {
                    let (r, _held) = run_patiently(true, None, || {
                        let _kept = borrow(100 << 20);
                        most.fetch_max(all.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(20));
                        all.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    });
                    r.unwrap();
                });
            }
        });
        // Two fit, and the one that may always go on.
        assert!(most.load(Ordering::SeqCst) <= 3);
        // What is too large by itself is refused at once.
        let begin = Instant::now();
        let (r, _held) = run_patiently(true, None, || {
            spend(ONE + 1);
            Ok(())
        });
        assert!(r.is_err() && begin.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn a_large_answer_stops_and_gives_its_share_back() {
        let _alone = ALONE.lock();
        let (r, held) = run(true, || {
            (0..1000).for_each(|_| spend(1 << 20));
            Ok(())
        });
        assert!(matches!(r, Err(ApiError::BadRequest(m)) if m.contains("too large")));
        drop(held);
        let (r, _held) = run(true, || {
            spend(64 << 20);
            Ok(())
        });
        assert!(r.is_ok());
        let (r, _held) = run(false, || {
            spend(usize::MAX);
            Ok(())
        });
        assert!(r.is_ok(), "changes have no limit");
        // One of two that need too much together may go on, the other one is refused.
        let (r, held) = run(true, || {
            let _kept = (borrow(200 << 20), borrow(100 << 20));
            let ask = || {
                drop(borrow(200 << 20));
                Ok(())
            };
            let other = move || run(true, ask).0;
            Ok(std::thread::spawn(other).join().unwrap())
        });
        assert!(matches!(r.unwrap(), Err(ApiError::Busy(m)) if m == BUSY));
        drop(held);
    }

    /// Waiting helps only if somebody else gives memory back.
    #[test]
    fn short_memory_is_no_busy_server_without_others() {
        let _alone = ALONE.lock();
        let mb = |n: usize| n << 20;
        // The threads are used again by other tests.
        struct Pretended;
        impl Drop for Pretended {
            fn drop(&mut self) {
                memory::tests::PRETENDED.set(None);
            }
        }
        let nearly_full = || {
            memory::tests::PRETENDED.set(Some((mb(500), mb(512))));
            Pretended
        };
        let large = |parts: usize| {
            move || {
                beside(parts, |_| {
                    let _question = borrow(mb(2));
                    let _pretended = nearly_full();
                    (0..100 / parts).for_each(|_| spend(mb(1)));
                });
                Ok(())
            }
        };
        let short = |r: &ApiResult<()>| matches!(r, Err(ApiError::BadRequest(m)) if m == SHORT);
        let busy = |r: &ApiResult<()>| matches!(r, Err(ApiError::Busy(m)) if m == BUSY);
        // Another test can have something for a moment.
        let becomes = |right: &dyn Fn(&ApiResult<()>) -> bool, ask: &mut dyn FnMut() -> ApiResult<()>| {
            let end = Instant::now() + Duration::from_secs(20);
            let mut r = ask();
            while !right(&r) && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(20));
                r = ask();
            }
            assert!(right(&r), "{r:?}");
        };
        let time = Some(Duration::from_millis(300));
        // What a request does in several threads is its own.
        for parts in [1, 4] {
            becomes(&short, &mut || run(true, large(parts)).0);
            becomes(&short, &mut || run_patiently(true, time, large(parts)).0);
            // So is a part that this process has itself.
            becomes(&short, &mut || {
                let whole = || {
                    let _kept = borrow(mb(3));
                    run(true, large(parts)).0
                };
                run(true, whole).0
            });
        }
        becomes(&short, &mut || {
            let _pretended = nearly_full();
            let ask = || {
                drop(borrow(mb(2)));
                Ok(())
            };
            run(true, ask).0
        });
        // Somebody else has an answer that is still being sent.
        let answer = || {
            spend(mb(5));
            Ok(())
        };
        let ((_, mut held), (_, other)) = (run(true, answer), run(true, answer));
        for parts in [1, 4] {
            becomes(&busy, &mut || run_patiently(true, time, large(parts)).0);
        }
        // The rest of an answer is counted at its end, with the same words.
        let mut end = || {
            let _pretended = nearly_full();
            held.size += mb(1);
            held.whole()
        };
        assert!(busy(&end()));
        drop(other);
        becomes(&short, &mut end);
        drop(held);
        assert_eq!(OWN.with_borrow(|own| own.load(Ordering::SeqCst)), 0);
    }

    /// What a change was sent is used up by the first try.
    #[test]
    fn a_change_is_never_begun_again() {
        let mut calls = 0;
        let (r, _held) = run_patiently(false, None, || -> ApiResult<()> {
            calls += 1;
            Err(ApiError::Busy(BUSY.into()))
        });
        assert!(matches!(r, Err(ApiError::Busy(_))) && calls == 1, "{calls} calls");
    }

    #[test]
    fn waiting_is_not_taken_for_a_slow_request() {
        let mut calls = 0;
        let (r, _held) = run_patiently(true, Some(Duration::from_secs(1)), || -> ApiResult<()> {
            calls += 1;
            if calls < 3 {
                std::thread::sleep(Duration::from_millis(300));
                return Err(ApiError::Busy(BUSY.into()));
            }
            loop {
                tick(1000);
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        assert!(matches!(&r, Err(ApiError::Busy(m)) if m == BUSY), "{r:?}");
        assert_eq!(calls, 3);
    }

    #[test]
    fn a_busy_cell_is_understood_in_both_versions() {
        for e in [ApiError::Busy(BUSY.into()), ApiError::BadRequest(BUSY.into())] {
            assert!(matches!(own(e), ApiError::Busy(m) if m == BUSY));
        }
        assert!(matches!(own(ApiError::BadRequest(SHORT.into())), ApiError::BadRequest(m) if m == SHORT));
    }

    #[test]
    fn a_request_makes_its_time_shorter_but_never_longer() {
        let args = |v: &str| vec![("timeout".to_string(), v.to_string())];
        assert_eq!(asked(&[]), Ok(None));
        assert_eq!(asked(&args("2")), Ok(Some(Duration::from_secs(2))));
        assert_eq!(asked(&args("3600")), Ok(Some(USUAL)));
        for wrong in ["0", "-1", "1.5", "soon", ""] {
            assert!(asked(&args(wrong)).is_err(), "{wrong}");
        }
        let begin = Instant::now();
        let work = || -> ApiResult<()> {
            loop {
                tick(1000);
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let (r, _held) = run_patiently(true, asked(&args("1")).unwrap(), work);
        assert!(matches!(&r, Err(ApiError::Late(m)) if m.contains("more than 1 second;")), "{r:?}");
        let took = begin.elapsed();
        assert!(took >= Duration::from_secs(1) && took < Duration::from_secs(10), "{took:?}");
        // More than the server gives is cut to that.
        let (r, _held) = run_for(Duration::from_secs(3600), || Ok(until().unwrap() - Instant::now()));
        assert!(r.unwrap() <= USUAL);
        // Changes have no limit, whatever they ask for.
        let (r, _held) = run_patiently(false, Some(Duration::ZERO), || {
            tick(1_000_000);
            Ok(())
        });
        assert!(r.is_ok());
    }
}
