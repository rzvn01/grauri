//! What one request that only reads may cost. A small request can ask for much work or a
//! huge answer, so both are counted while it runs, wherever that happens.
use crate::types::{ApiError, ApiResult};
use axum::body::{Body, Bytes};
use http_body_util::BodyExt;

use std::cell::Cell;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, SemaphorePermit};

const SECONDS: u64 = 30;
/// Estimated memory of one answer and of what it needs on the way.
const ONE: usize = 192 << 20;
/// The same for all answers that are being made or sent.
const ALL: usize = 256 << 20;
/// Without this, large requests at the same time could all refuse each other. One of them
/// may always go on.
static FIRST: AtomicBool = AtomicBool::new(false);

fn is_full(more: usize, first: &mut bool) -> bool {
    let full = USED.fetch_add(more, Ordering::Relaxed) + more > ALL;
    if full && !*first {
        *first = !FIRST.swap(true, Ordering::Relaxed);
    }
    full && !*first
}
const BUSY: &str = "too many large answers at the same time; try again in a moment";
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
    first: bool,
}

thread_local! {
    static WORK: Cell<Option<Work>> = const { Cell::new(None) };
}

/// Unwinds to `run`. Locks are released on the way.
struct Stop(String);

/// Memory of an answer. To be dropped once the answer is written.
pub struct Held {
    counted: usize,
    size: usize,
    first: bool,
}

impl Held {
    /// Estimated memory of the answer.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Counts all of it, because the client may take its time.
    pub fn whole(&mut self) -> Result<(), String> {
        let more = self.size.saturating_sub(self.counted);
        self.counted += more;
        if more > 0 && is_full(more, &mut self.first) {
            return Err(BUSY.into());
        }
        Ok(())
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        USED.fetch_sub(self.counted, Ordering::Relaxed);
        if self.first {
            FIRST.store(false, Ordering::Relaxed);
        }
    }
}

/// Runs `f` within the limits if it only reads. Changes always run to the end.
pub fn run<T>(reads: bool, f: impl FnOnce() -> ApiResult<T>) -> (ApiResult<T>, Held) {
    if !reads {
        return (f(), Held { counted: 0, size: 0, first: false });
    }
    let until = Instant::now() + Duration::from_secs(SECONDS);
    WORK.set(Some(Work { until, ticks: 0, bytes: 0, held: 0, first: false }));
    let done = catch_unwind(AssertUnwindSafe(f));
    let held = WORK.take().map_or((0, 0, false), |w| (w.held, w.bytes, w.first));
    let held = Held { counted: held.0, size: held.1, first: held.2 };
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
            let full = is_full(more, &mut w.first);
            cell.set(Some(w));
            if full {
                stop(BUSY.into());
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
    let full = is_full(bytes, &mut w.first);
    // The right to go on belongs to the whole answer.
    WORK.set(Some(w));
    let held = Held { counted: bytes, size: bytes, first: false };
    if full {
        drop(held);
        stop(BUSY.into());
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

/// Bodies that are being received, in KiB. Readers have a share of their own, so that they
/// cannot hold up changes.
static READS: Semaphore = Semaphore::const_new(128 << 10);
static CHANGES: Semaphore = Semaphore::const_new(1 << 20);

/// Collects a body. Large ones take memory from the share part by part. Keep the second
/// value as long as the body is in use.
pub async fn collect(
    mut body: Body,
    limit: usize,
    reads: bool,
) -> Result<(Bytes, Option<SemaphorePermit<'static>>), String> {
    let mut all = Vec::new();
    let mut held: Option<SemaphorePermit> = None;
    while let Some(part) = body.frame().await {
        let part = part.map_err(|_| "the request is incomplete".to_string())?;
        let Ok(part) = part.into_data() else { continue };
        if all.len() + part.len() > limit {
            return Err(format!("the request is larger than {limit} bytes"));
        }
        all.extend_from_slice(&part);
        let have = held.as_ref().map_or(0, |h| h.num_permits() << 10);
        if all.len() > (256 << 10) + have {
            let more = if reads { &READS } else { &CHANGES }.try_acquire_many(1024);
            let more = more.map_err(|_| "too many large requests at the same time; try again in a moment")?;
            match &mut held {
                Some(h) => h.merge(more),
                None => held = Some(more),
            }
        }
    }
    Ok((all.into(), held))
}

/// Number of fields in a message of gRPC, at most `most`. Without the types, everything that
/// can be a message is counted as one, which numbers and texts hardly ever are.
pub fn fields(raw: &[u8], most: usize) -> usize {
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
    fn walk(raw: &[u8], level: usize, left: &mut usize) -> Option<usize> {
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
                    if level < 100 {
                        n += walk(inner, level + 1, left).unwrap_or(0);
                    }
                    at += len;
                }
                _ => return None,
            }
        }
        (at == raw.len()).then_some(n)
    }
    let (mut at, mut n) = (0, 0);
    // Each message has a flag and its length in front.
    while let Some(head) = raw.get(at..at + 5) {
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let Some(message) = raw.get(at + 5..(at + 5).saturating_add(len)) else { break };
        n += walk(message, 0, &mut most.saturating_mul(4)).unwrap_or(0);
        at += 5 + len;
    }
    n.min(most)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_the_fields_of_messages() {
        let framed = |m: &[u8]| [&[0][..], &(m.len() as u32).to_be_bytes(), m].concat();
        // Field 1 with an empty message, many times.
        assert_eq!(fields(&framed(&[0x0a, 0].repeat(5000)), 1 << 20), 5000);
        // The same inside of another message.
        let inner = [0x0a, 0].repeat(50);
        let outer = [&[0x12, 100][..], &inner].concat();
        assert_eq!(fields(&framed(&outer), 1 << 20), 51);
        // A vector counts as one field, whatever its numbers are.
        for x in [0.0f32, 1.0, -0.37, 1e-9, 123.456] {
            let numbers: Vec<u8> = x.to_le_bytes().repeat(16);
            let v = [&[0x0a, 64][..], &numbers].concat();
            assert!(fields(&framed(&v), 1 << 20) <= 33, "{x}");
        }
        assert_eq!(fields(b"", 10) + fields(&[0, 0, 0], 10) + fields(&framed(&[0xff; 9]), 10), 0);
        assert_eq!(fields(&framed(&[0x0a, 0].repeat(5000)), 100), 100);
    }

    #[test]
    fn a_large_answer_stops_and_gives_its_share_back() {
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
        assert!(matches!(r.unwrap(), Err(ApiError::BadRequest(m)) if m == BUSY));
        drop(held);
    }
}
