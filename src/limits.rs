//! What one request that only reads may cost. A small request can ask for much work or a
//! huge answer, so both are counted while it runs, wherever that happens.
use crate::types::{ApiError, ApiResult};
use std::cell::Cell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const SECONDS: u64 = 30;
/// Estimated memory of one answer and of what it needs on the way.
const ONE: usize = 192 << 20;
/// The same for all answers that are being made or sent. The text that is sent takes up to
/// twice as much again.
const ALL: usize = 320 << 20;
/// Small answers do not count together.
const SMALL: usize = 4 << 20;
static USED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy)]
struct Work {
    until: Instant,
    ticks: usize,
    bytes: usize,
    /// Part of `bytes` that is in `USED`.
    held: usize,
}

thread_local! {
    static WORK: Cell<Option<Work>> = const { Cell::new(None) };
}

/// Unwinds to `run`. Locks are released on the way.
struct Stop(String);

/// Memory of an answer. To be dropped once the answer is written.
pub struct Held(usize);

impl Drop for Held {
    fn drop(&mut self) {
        USED.fetch_sub(self.0, Ordering::Relaxed);
    }
}

/// Runs `f` within the limits if it only reads. Changes always run to the end.
pub fn run<T>(reads: bool, f: impl FnOnce() -> ApiResult<T>) -> (ApiResult<T>, Held) {
    if !reads {
        return (f(), Held(0));
    }
    let until = Instant::now() + Duration::from_secs(SECONDS);
    WORK.set(Some(Work { until, ticks: 0, bytes: 0, held: 0 }));
    let done = catch_unwind(AssertUnwindSafe(f));
    let held = Held(WORK.take().map_or(0, |w| w.held));
    match done {
        Ok(r) => (r, held),
        Err(e) => match e.downcast::<Stop>() {
            Ok(s) => (Err(ApiError::BadRequest(s.0)), held),
            Err(e) => resume_unwind(e),
        },
    }
}

fn stop(why: String) -> ! {
    // No message in the log, unlike a panic.
    resume_unwind(Box::new(Stop(why)))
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
                stop(format!("the request needs more than {SECONDS} seconds; make it smaller"));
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
            stop("the answer would be too large; ask for fewer points at a time".into());
        }
        if w.bytes > SMALL && w.bytes - w.held > (1 << 20) {
            let more = w.bytes - w.held;
            w.held = w.bytes;
            cell.set(Some(w));
            if USED.fetch_add(more, Ordering::Relaxed) + more > ALL {
                stop("too many large answers at the same time; try again in a moment".into());
            }
        }
        cell.set(Some(w));
    });
    tick(1 + bytes / 1024);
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
