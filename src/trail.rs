//! The logs between two backups, copied in parts, so that any moment can be restored.
//!
//! * `logs/<log>/<from>-<to>-<until>-<exact|blind>[-<next log>]` a part of a log, never changed
//! * `logs/<log>/until` a later moment at which nothing had been added
//!
//! A log is named by its random number, so logs of different histories cannot be confused.
//! Only what was acknowledged is copied. That belongs to every later history too, so it does
//! no harm when a leader that was replaced copies the rest of its log late.
use crate::backup::{Backup, Bad, Index};
use crate::db::Db;
use crate::engine::{Logged, Op, Status};
use crate::frame;
use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, String>;

/// A log and a length of it.
pub type Place = (u64, u64);

/// Marks the start of a part.
const PART: u64 = 0x5653_4c4f_4701;
/// Larger parts hold a single batch.
const SIZE: u64 = 16 << 20;
/// So many finished logs are not left waiting for the next round.
const MANY: usize = 3;

/// What the name of a part says.
#[derive(Clone, Debug, PartialEq)]
pub struct Part {
    pub log: u64,
    pub from: u64,
    pub to: u64,
    /// At this time (Unix time in ms), nothing else had been acknowledged.
    pub until: u64,
    /// False if all that is known of the time is that it was before `until`.
    pub exact: bool,
    /// The log that follows. This one ends here.
    pub next: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Head {
    key: String,
    /// (Unix time in ms, length of the log)
    marks: Vec<(u64, u64)>,
}

#[derive(Serialize, Deserialize)]
struct Until {
    at: u64,
    time: u64,
}

impl Part {
    /// The name of this piece of a log in the bucket.
    pub fn key(&self) -> String {
        let kind = if self.exact { "exact" } else { "blind" };
        let next = self.next.map(|n| format!("-{n:016x}")).unwrap_or_default();
        format!("logs/{:016x}/{:013}-{:013}-{:013}-{kind}{next}", self.log, self.from, self.to, self.until)
    }

    /// Reads the name of a piece.
    pub fn parse(key: &str) -> Option<Part> {
        let (log, name) = key.strip_prefix("logs/")?.split_once('/')?;
        let p: Vec<&str> = name.split('-').collect();
        let hex = |s: &str| u64::from_str_radix(s, 16).ok();
        let part = Part {
            log: hex(log)?,
            from: p.first()?.parse().ok()?,
            to: p.get(1)?.parse().ok()?,
            until: p.get(2)?.parse().ok()?,
            exact: *p.get(3)? == "exact",
            next: p.get(4).map(|n| hex(n).ok_or(())).transpose().ok()?,
        };
        (part.key() == key).then_some(part)
    }
}

pub type Parts = BTreeMap<u64, Vec<Part>>;

/// The pieces in a list of objects, for every log.
pub fn parts_of(objects: &[crate::s3::Object]) -> Parts {
    let mut parts = Parts::new();
    for p in objects.iter().filter_map(|o| Part::parse(&o.key)) {
        parts.entry(p.log).or_default().push(p);
    }
    parts
}

/// The parts that continue the history from `at`, each with the place where it is needed
/// from, and the place where they end.
pub fn walk(parts: &Parts, mut at: Place) -> (Vec<(Part, u64)>, Place) {
    let (mut steps, mut seen) = (Vec::new(), HashSet::from([at.0]));
    loop {
        let here = parts.get(&at.0).map_or(&[][..], Vec::as_slice);
        let more = here.iter().filter(|p| p.from <= at.1 && p.to > at.1);
        // Two leaders can have copied the same part, but only one knew the times.
        if let Some(p) = more.max_by_key(|p| (p.exact, p.to, p.next.is_some())) {
            steps.push((p.clone(), at.1));
            at.1 = p.to;
            continue;
        }
        let end = here.iter().find(|p| p.to == at.1 && p.next.is_some());
        match end.and_then(|p| Some((p, p.next?))) {
            Some((p, next)) if seen.insert(next) => {
                steps.push((p.clone(), at.1));
                at = (next, 0);
            }
            _ => return (steps, at),
        }
    }
}

/// The complete batches at the start of `raw`, as (end in the log, contents).
fn batches(raw: &[u8], log: u64, from: u64) -> Vec<(u64, &[u8])> {
    let (mut out, mut at) = (Vec::new(), 0);
    while let Some((durable, payload, next)) = frame::decode(raw, at) {
        let place = from + at as u64;
        // Each batch says how long its log was, combined with the number of the log.
        let fits = if place == 0 { durable == log } else { durable ^ log <= place };
        if !fits {
            break;
        }
        at = next;
        out.push((from + at as u64, payload));
    }
    out
}

/// Whole batches of a log from `from` on, up to `end`.
fn cut(file: &File, log: u64, from: u64, end: u64) -> Result<Vec<u8>> {
    let mut size = (end - from).min(SIZE);
    for _ in 0..2 {
        let mut raw = vec![0; size as usize];
        file.read_exact_at(&mut raw, from).map_err(|e| e.to_string())?;
        if let Some((to, _)) = batches(&raw, log, from).last() {
            raw.truncate((to - from) as usize);
            return Ok(raw);
        }
        let len = raw.get(..frame::HEADER).and_then(frame::payload_len);
        size = len.map_or(u64::MAX, |n| (n + frame::HEADER) as u64);
        if size > end - from {
            break;
        }
    }
    Err(format!("the log cannot be read at byte {from}"))
}

/// The number in the first frame of a log.
pub(crate) fn seed_of(path: &Path) -> Result<u64> {
    let mut start = [0; frame::HEADER];
    let read = File::open(path).and_then(|f| f.read_exact_at(&mut start, 0));
    read.map_err(|e| format!("{}: {e}", path.display()))?;
    frame::seed_of(&start).ok_or_else(|| format!("{} has no number", path.display()))
}

/// A time in milliseconds as text.
pub fn time_text(ms: u64) -> String {
    let t = chrono::DateTime::from_timestamp_millis(ms as i64).unwrap_or_default();
    t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Marks for the part of a log. None if the time of some batch is unknown.
fn marks_of(log: &Logged, from: u64, to: u64) -> Option<Vec<(u64, u64)>> {
    let mut marks: Vec<_> = log.marks.iter().filter(|m| m.1 > from && m.1 <= to).copied().collect();
    if marks.last().is_none_or(|m| m.1 < to) {
        // The part ends within writes that were synced together.
        marks.push((log.marks.iter().find(|m| m.1 > to)?.0, to));
    }
    Some(marks)
}

/// How far this leader has copied, so that a check knows what must be there.
#[derive(Default)]
pub(crate) struct Progress {
    /// Name, length and number of the log. The copy has no gap up to here.
    at: Option<(String, u64, u64)>,
    /// Name and length of the log at the newest backup, if this leader made it.
    made: Option<(String, u64)>,
    /// The copy began anew, and no backup was made since.
    broken: bool,
    /// How often that happened.
    breaks: u64,
}

impl Progress {
    /// Before a backup: whether the logs lead to it from the last one, and `breaks`.
    pub fn start(&self) -> (bool, u64) {
        (self.at.is_some() && !self.broken, self.breaks)
    }

    /// Notes the log at a new backup. `breaks`: how many gaps there were when it began.
    pub fn made(&mut self, log: (String, u64), breaks: u64) {
        self.made = Some(log);
        self.broken &= self.breaks != breaks;
    }

    /// What was copied after the newest backup. None if that is not known or not so far.
    fn place(&self) -> Option<Place> {
        let (name, end, log) = self.at.as_ref()?;
        let after = self.made.as_ref().is_none_or(|m| (name, end) >= (&m.0, &m.1));
        (after && !self.broken).then_some((*log, *end))
    }
}

/// Whether a walk goes through a place.
fn passes(steps: &[(Part, u64)], end: Place, at: Place) -> bool {
    end.0 == at.0 && end.1 >= at.1 || steps.iter().any(|(p, _)| p.log == at.0 && p.to >= at.1)
}

/// Copies the logs of the current leader.
#[derive(Default)]
struct Copier {
    status: Option<Arc<Status>>,
    /// Everything before this is in the backup storage.
    at: Option<(String, u64)>,
    due: Option<Instant>,
    pause: Option<Instant>,
}

impl Copier {
    fn round(&mut self, b: &Backup, db: &Db) -> Result<()> {
        let now = db.status();
        let same = match (&self.status, &now) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            if let Some(old) = self.status.take() {
                // The next leader does not know when these writes were made.
                let rest = async {
                    if self.at.is_none() {
                        self.at = b.resume(db.dir(), &old).await?;
                    }
                    match &mut self.at {
                        Some(at) => b.copy(db, &old, at, false).await,
                        None => Ok(()),
                    }
                };
                if let Err(e) = b.runtime.block_on(rest) {
                    eprintln!("backup: the end of the log was not copied: {e}");
                }
            }
            // The last leader may still be doing just that.
            let settle = if db.ha.is_some() { 10 } else { 0 };
            *self = Copier { status: now, ..Copier::default() };
            b.log_last.store(0, Ordering::Relaxed);
            let breaks = b.progress.lock().breaks;
            *b.progress.lock() = Progress { breaks, ..Progress::default() };
            self.due = Some(Instant::now() + Duration::from_secs(settle));
        }
        let Some(status) = self.status.clone() else { return Ok(()) };
        if status.waiting().is_none() {
            if self.at.take().is_some() {
                eprintln!("backup: the logs could not be copied fast enough; a new backup is needed");
            }
            db.record().map_err(|e| e.to_string())?;
        }
        let early = |t: &Option<Instant>| t.is_some_and(|t| Instant::now() < t);
        let (logs, marks) = status.waiting().unwrap_or_default();
        if early(&self.pause) || (early(&self.due) && logs <= MANY && marks < 50_000) {
            return Ok(());
        }
        if self.at.is_none() {
            self.at = b.runtime.block_on(b.resume(db.dir(), &status))?;
        }
        if let Some(at) = &mut self.at {
            b.runtime.block_on(b.copy(db, &status, at, true))?;
        }
        self.due = Some(Instant::now() + b.plan.logs);
        self.pause = None;
        Ok(())
    }
}

impl Backup {
    /// Whether logs are copied to the bucket between backups.
    pub fn copies_logs(&self) -> bool {
        !self.plan.logs.is_zero()
    }

    /// The pieces of all logs in the bucket.
    pub(crate) async fn parts(&self) -> Result<Parts> {
        Ok(parts_of(&self.s3.list("logs/").await?))
    }

    /// Where the copy of the last leader ends. If it does not lead to a log that still
    /// exists, a new backup is needed, and copying starts again.
    async fn resume(&self, dir: &Path, status: &Status) -> Result<Option<(String, u64)>> {
        let Some((trail, _)) = status.trail() else { return Ok(None) };
        let (parts, mut found) = (self.parts().await?, None);
        // If a backup was made since the lead changed, the logs before it are still needed.
        for n in self.names().await?.iter().rev().take(2) {
            let Some(place) = self.index(n).await?.place() else { continue };
            let (_, end) = walk(&parts, place);
            for (i, log) in trail.logs.iter().enumerate() {
                // A longer copy would belong to a history that this directory does not have.
                if seed_of(&dir.join(&log.name)).is_ok_and(|s| s == end.0) && end.1 <= log.end {
                    found = Some(found.map_or((i, end), |f: (usize, Place)| f.min((i, end))));
                }
            }
        }
        if let Some((i, end)) = found {
            let name = trail.logs[i].name.clone();
            self.progress.lock().at = Some((name.clone(), end.1, end.0));
            return Ok(Some((name, end.1)));
        }
        println!("backup: the copied logs do not reach the current one; making a new backup");
        let mut progress = self.progress.lock();
        (progress.at, progress.broken, progress.breaks) = (None, true, progress.breaks + 1);
        drop(progress);
        self.wanted.store(true, Ordering::SeqCst);
        Ok(trail.logs.last().map(|l| (l.name.clone(), 0)))
    }

    /// Copies everything after `at`. `current` is false once another instance leads.
    async fn copy(&self, db: &Db, status: &Status, at: &mut (String, u64), current: bool) -> Result<()> {
        let Some((trail, now)) = status.trail() else { return Ok(()) };
        // Another leader could have acknowledged something before `now`.
        let sure = current && db.still_leads();
        let first = trail.logs.iter().position(|l| l.name == at.0).ok_or("a log is missing")?;
        let mut told = false;
        for (n, log) in trail.logs.iter().enumerate().skip(first) {
            let path = db.dir().join(&log.name);
            let number = seed_of(&path)?;
            let file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            let follows = if log.done { trail.logs.get(n + 1) } else { None };
            let next = follows.map(|l| seed_of(&db.dir().join(&l.name))).transpose()?;
            loop {
                let from = at.1;
                if from >= log.end && next.is_none() {
                    break;
                }
                let end = if from < log.blind { log.blind } else { log.end };
                let raw = if from < end { cut(&file, number, from, end)? } else { Vec::new() };
                let to = from + raw.len() as u64;
                let empty = batches(&raw, number, from).iter().all(|b| b.1.is_empty());
                let marks = if from < log.blind { None } else { marks_of(log, from, to) };
                let exact = empty || marks.is_some();
                let marks = marks.unwrap_or_default();
                let tip = to == log.end;
                let newest = exact && tip && !log.done && sure;
                let until = match exact {
                    true if newest => now,
                    true => marks.last().map_or(0, |m| m.0),
                    false => trail.since,
                };
                told |= newest;
                let part = Part { log: number, from, to, until, exact, next: next.filter(|_| tip) };
                self.put_part(&part, marks, &raw).await?;
                if current {
                    self.progress.lock().at = Some(match (follows, part.next) {
                        (Some(l), Some(next)) => (l.name.clone(), 0, next),
                        _ => (log.name.clone(), to, number),
                    });
                }
                match (follows, tip) {
                    (Some(l), true) => {
                        *at = (l.name.clone(), 0);
                        status.copied(&at.0, 0);
                        break;
                    }
                    _ => at.1 = to,
                }
                status.copied(&at.0, at.1);
            }
            if sure && !told && !log.done {
                let until = serde_json::to_vec(&Until { at: log.end, time: now }).unwrap();
                self.s3.put(&format!("logs/{number:016x}/until"), until).await?;
            }
        }
        if sure {
            self.log_last.store(now as i64 / 1000, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn put_part(&self, part: &Part, marks: Vec<(u64, u64)>, raw: &[u8]) -> Result<()> {
        let head = serde_json::to_vec(&Head { key: part.key(), marks }).map_err(|e| e.to_string())?;
        let mut body = Vec::with_capacity(raw.len() + head.len() + frame::HEADER);
        frame::encode(&mut body, PART, &head).map_err(|e| e.to_string())?;
        body.extend_from_slice(raw);
        let hash = digest(&SHA256, &body);
        self.s3.put(&part.key(), body).await?;
        // Read back what was stored.
        if digest(&SHA256, &self.read(&part.key()).await?).as_ref() != hash.as_ref() {
            return Err(format!("{} was not stored correctly", part.key()));
        }
        Ok(())
    }

    /// Moment up to which the parts from `place` on lead, and where that is.
    pub(crate) async fn reach(
        &self,
        parts: &Parts,
        place: Place,
        ends: &mut HashMap<u64, Option<Place>>,
    ) -> Result<u64> {
        let (steps, end) = walk(parts, place);
        let known = steps.iter().map(|s| s.0.until).max().unwrap_or(0);
        if let Entry::Vacant(e) = ends.entry(end.0) {
            let until = if parts.contains_key(&end.0) { self.until(end.0).await? } else { None };
            e.insert(until);
        }
        Ok(ends[&end.0].filter(|u| u.0 == end.1).map_or(known, |u| known.max(u.1)))
    }

    /// Finds logs that are missing at the end of the chain that starts at a backup. The
    /// chain has to lead to the later backups and to what this leader has copied.
    pub(crate) async fn complete(&self, name: &str, place: Place) -> std::result::Result<(), Bad> {
        // Asked first, so that it is not newer than the list.
        let copied = self.progress.lock().place();
        let names = self.names().await?;
        let (steps, end) = walk(&self.parts().await?, place);
        let (mut last, mut unbroken) = (name, true);
        for n in names.iter().filter(|n| n.as_str() > name) {
            let i = self.index(n).await?;
            if i.follows.as_deref() != Some(last) {
                unbroken = false;
                break;
            }
            // The logs may not have been copied up to the newest one.
            let due = names.last() != Some(n) || copied.is_some();
            if due && i.place().is_some_and(|p| !passes(&steps, end, p)) {
                return Err(Bad::Damaged(format!("a part of the log before the backup {n} is missing")));
            }
            last = n;
        }
        if unbroken && copied.is_some_and(|p| !passes(&steps, end, p)) {
            return Err(Bad::Damaged("a part of the log that was copied is missing".into()));
        }
        Ok(())
    }

    /// (length, time): the log was that long at that time.
    async fn until(&self, log: u64) -> Result<Option<Place>> {
        match self.read(&format!("logs/{log:016x}/until")).await {
            Ok(raw) => Ok(serde_json::from_slice::<Until>(&raw).ok().map(|u| (u.at, u.time))),
            Err(e) if crate::backup::gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Hands all changes after a backup to `each`, up to and including the time `to`.
    /// Without a time, everything there is. Returns the moment that was reached.
    pub(crate) async fn changes(
        &self,
        base: &Index,
        to: Option<u64>,
        each: &mut dyn FnMut(Vec<Op>) -> std::result::Result<(), Bad>,
    ) -> std::result::Result<u64, Bad> {
        let (Some(place), Some(mut known)) = (base.place(), base.moment) else {
            let old =
                "this backup was made by an older version, so no logs follow it. Restore it by its name";
            return Err(Bad::Refused(old.into()));
        };
        let parts = self.parts().await?;
        let (steps, end) = walk(&parts, place);
        let limit = to.unwrap_or(u64::MAX);
        for (part, start) in &steps {
            if known > limit {
                return Ok(known);
            }
            if part.to == *start {
                // Only says which log comes next.
                known = known.max(part.until);
                continue;
            }
            let (marks, raw) = self.get_part(part).await?;
            let all = batches(&raw, part.log, part.from);
            if all.last().is_none_or(|b| b.0 != part.to)
                || !all.iter().any(|b| b.0 == *start) && *start != part.from
            {
                return Err(Bad::Damaged(format!("{} in the backup storage is damaged", part.key())));
            }
            let mut left = all.into_iter().filter(|b| b.0 > *start && !b.1.is_empty()).peekable();
            let marks = if part.exact { marks } else { vec![(part.until, part.to)] };
            if !part.exact && left.peek().is_some() && limit < part.until {
                if limit <= known {
                    return Ok(known);
                }
                return Err(Bad::Refused(format!(
                    "the lead changed, and for the writes between {} and {} it is not known when they were made. Choose one of these two times",
                    time_text(known),
                    time_text(part.until)
                )));
            }
            for (time, end) in marks.into_iter().filter(|m| m.1 > *start) {
                if time > limit {
                    return Ok(known.max(limit));
                }
                while let Some((_, raw)) = left.next_if(|b| b.0 <= end) {
                    let ops = frame::decode_ops(raw);
                    each(ops.ok_or_else(|| Bad::Damaged(format!("{} is damaged", part.key())))?)?;
                }
                known = known.max(time);
            }
            if left.next().is_some() {
                return Err(Bad::Damaged(format!("{} has no times for some writes", part.key())));
            }
            known = known.max(part.until);
        }
        let until = if parts.contains_key(&end.0) { self.until(end.0).await? } else { None };
        known = until.filter(|u| u.0 == end.1).map_or(known, |u| known.max(u.1));
        let hole = parts.get(&end.0).is_some_and(|p| p.iter().any(|p| p.from > end.1));
        match to {
            None if hole => {
                Err(Bad::Damaged(format!("a part of the log after {} is missing", time_text(known))))
            }
            Some(t) if t > known => {
                let why = if hole {
                    "a part of the log is missing after that"
                } else {
                    "later changes are not stored"
                };
                Err(Bad::Refused(format!(
                    "from this backup, the newest moment that can be restored is {}: {why}",
                    time_text(known)
                )))
            }
            _ => Ok(known),
        }
    }

    async fn get_part(&self, part: &Part) -> std::result::Result<(Vec<(u64, u64)>, Vec<u8>), Bad> {
        let mut raw = self.read(&part.key()).await.map_err(|e| Bad::reading(&part.key(), e))?;
        let read = || {
            let (kind, head, at) = frame::decode(&raw, 0)?;
            let head: Head = serde_json::from_slice(head).ok()?;
            let whole =
                kind == PART && head.key == part.key() && (raw.len() - at) as u64 == part.to - part.from;
            whole.then_some((head.marks, at))
        };
        let Some((marks, at)) = read() else {
            return Err(Bad::Damaged(format!("{} in the backup storage is damaged", part.key())));
        };
        raw.drain(..at);
        Ok((marks, raw))
    }

    /// Copies the logs while this instance leads.
    pub(crate) fn follow(self: &Arc<Backup>, db: Weak<Db>) {
        let me = self.clone();
        let work = move || {
            let mut copier = Copier::default();
            loop {
                std::thread::sleep(Duration::from_millis(500));
                let Some(db) = db.upgrade() else { return };
                if let Err(e) = copier.round(&me, &db) {
                    me.log_failures.fetch_add(1, Ordering::Relaxed);
                    eprintln!("backup: the log was not copied: {e}");
                    copier.pause = Some(Instant::now() + Duration::from_secs(20));
                }
            }
        };
        std::thread::Builder::new().name("backup-log".into()).spawn(work).expect("thread starts");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn part(log: u64, from: u64, to: u64, exact: bool, next: Option<u64>) -> Part {
        Part { log, from, to, until: 5, exact, next }
    }

    fn all(list: &[Part]) -> Parts {
        let mut parts = Parts::new();
        list.iter().for_each(|p| parts.entry(p.log).or_default().push(p.clone()));
        parts
    }

    #[test]
    fn names_of_parts() {
        for p in [part(1 << 63 | 7, 0, 20, true, None), part(9, 20, 99, false, Some(1 << 63))] {
            assert_eq!(Part::parse(&p.key()), Some(p));
        }
        for other in ["logs/1/2", "logs/0000000000000001/until", "files/1", "logs/zz/1-2-3-exact"] {
            assert_eq!(Part::parse(other), None, "{other}");
        }
    }

    #[test]
    fn a_walk_follows_one_history() {
        let mut list = vec![
            part(1, 0, 50, true, None),
            // The old leader knew the times, the new one copied the same again.
            part(1, 50, 90, true, None),
            part(1, 50, 90, false, Some(2)),
            part(2, 0, 30, true, None),
            // Another history.
            part(3, 0, 30, true, Some(1)),
        ];
        let (steps, end) = walk(&all(&list), (1, 20));
        assert_eq!(end, (2, 30));
        let got: Vec<_> = steps.iter().map(|(p, at)| (p.log, *at, p.exact)).collect();
        assert_eq!(got, [(1, 20, true), (1, 50, true), (1, 90, false), (2, 0, true)]);
        // Without the part in the middle it ends there.
        list.retain(|p| p.from != 50);
        assert_eq!(walk(&all(&list), (1, 20)).1, (1, 50));
        assert_eq!(walk(&all(&list), (4, 0)), (Vec::new(), (4, 0)));
        let circle = [part(1, 0, 9, true, Some(2)), part(2, 0, 9, true, Some(1))];
        assert_eq!(walk(&all(&circle), (1, 0)).1, (2, 9));
    }
}
