//! Single-writer storage engine for network file systems.
//!
//! * `manifest-<version>` lists the live segments and the live log. The highest
//!   version wins and a version can be published only once.
//! * `OWNER` holds the claim token of the current writer. It is read back from
//!   the server after every log sync and before the write is acknowledged.
//! * Segments are immutable. Logs are append-only and never reopened for
//!   writing after a restart.
use crate::follow::Follower;
use crate::frame;
use crate::fsio::{self, crash_point};
use crate::memory;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[derive(Debug, Clone)]
pub enum Error {
    Io(String),
    Corrupt(String),
    /// The data has a format that this version does not know.
    Newer(u64),
    /// Another process owns the data now.
    Fenced,
    /// A standby has missed changes and must load everything again.
    Behind,
    /// An earlier write failed. Reopen to continue.
    Stopped(String),
    TooLarge,
    /// So little room is left that new data is refused. The number is what is free.
    Full(u64),
    /// The same for memory: what is used, and the limit.
    Memory(usize, usize),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(e) => write!(f, "i/o error: {e}"),
            Error::Corrupt(e) => write!(f, "damaged data: {e}"),
            Error::Newer(format) => write!(
                f,
                "a newer version of Grauri wrote this data (format {format}); start that version or a later one, nothing was changed"
            ),
            Error::Behind => write!(f, "changes were missed; the data must be loaded again"),
            Error::Fenced => write!(f, "another process took over this data directory"),
            Error::Stopped(e) => write!(f, "writes stopped after an earlier failure: {e}"),
            Error::TooLarge => write!(f, "write is too large"),
            Error::Full(free) => write!(
                f,
                "the disk is almost full ({} MB left), so new data is refused. Searches and deletions still work; enlarge the volume or delete data",
                free >> 20
            ),
            Error::Memory(used, limit) => write!(
                f,
                "the memory is almost full ({} of {} MB used, or needed soon for the search index), so new data is refused. Searches and deletions still work; raise the memory limit or delete data",
                used >> 20,
                limit >> 20
            ),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone)]
pub struct Options {
    /// Log size that triggers writing a segment.
    pub flush_bytes: u64,
    /// Segment count that triggers a merge into one.
    pub max_segments: usize,
    /// Upper bound for the data synced together.
    pub group_bytes: usize,
    /// Refuse a directory that has been used before.
    pub only_new: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options { flush_bytes: 64 << 20, max_segments: 8, group_bytes: 8 << 20, only_new: false }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    format: u32,
    pub version: u64,
    /// Version at which the current owner claimed the directory.
    pub epoch: u64,
    token: String,
    pub segments: Vec<String>,
    pub log: Option<String>,
    /// Finished logs with their valid length, oldest first, kept for standbys.
    #[serde(default)]
    pub before: Vec<(String, u64)>,
}

#[derive(Serialize, Deserialize)]
struct Checked {
    crc: u32,
    manifest: String,
}

pub type Map = BTreeMap<Vec<u8>, Vec<u8>>;
pub type Delta = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// Segments that together hold everything up to one moment. They are not
/// removed while this exists.
pub struct Frozen {
    pub segments: Vec<String>,
    /// Everything later is in this log from this length on, and in the logs after it.
    pub log: (String, u64),
    /// Unix time in ms.
    pub time: u64,
    status: Arc<Status>,
}

impl Drop for Frozen {
    fn drop(&mut self) {
        self.status.pins.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Logs that still have to be copied to the backup storage. They stay on disk until then.
#[derive(Clone)]
pub struct Trail {
    /// When this began, Unix time in ms.
    pub since: u64,
    /// Oldest first. The last one is being written.
    pub logs: Vec<Logged>,
}

#[derive(Clone)]
pub struct Logged {
    pub name: String,
    /// Length that has been acknowledged.
    pub end: u64,
    /// Nothing more is added.
    pub done: bool,
    /// It is not known when the part before this was written, only that it was before `since`.
    pub blind: u64,
    /// (Unix time in ms, length): the log had grown to this length when writes were acknowledged.
    pub marks: Vec<(u64, u64)>,
}

/// More times are not kept in memory.
const TRAIL_MARKS: usize = 100_000;

impl Trail {
    pub fn marks(&self) -> usize {
        self.logs.iter().map(|l| l.marks.len()).sum()
    }

    /// Notes that the current log was acknowledged up to `end`. False if there are too many
    /// times to go on, which takes more than a day without a copy.
    fn grow(&mut self, now: u64, end: u64) -> bool {
        let Some(log) = self.logs.last_mut() else { return true };
        log.end = end;
        match log.marks.last_mut() {
            Some(m) if m.0 == now => m.1 = end,
            _ => log.marks.push((now, end)),
        }
        if self.marks() <= TRAIL_MARKS {
            return true;
        }
        // The last one of each second also holds for the writes before it.
        for log in &mut self.logs {
            log.marks.dedup_by(|next, kept| {
                let same = next.0 / 1000 == kept.0 / 1000;
                if same {
                    *kept = *next;
                }
                same
            });
        }
        // With hardly any room gained, this would be done for every write.
        self.marks() <= TRAIL_MARKS / 10 * 9
    }
}

/// More finished logs are not held back for the backup storage.
const TRAIL_LOGS: usize = 16;

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

enum Msg {
    Record(Sender<Result<()>>),
    Freeze(Sender<Result<Frozen>>),
    Write(Vec<Op>, Sender<Result<()>>),
    Flush(Sender<Result<()>>),
    Tidy(Sender<Result<()>>),
}

/// What others may know about the writer.
pub struct Status {
    pub epoch: u64,
    version: AtomicU64,
    failed: AtomicBool,
    /// Readers of segments; see `Frozen`.
    pins: AtomicU64,
    at: Mutex<(String, u64)>,
    /// None unless logs are copied. Also None after they could not be held back any longer.
    trail: Mutex<Option<Trail>>,
}

impl Status {
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// Log and length after the last write.
    pub fn at(&self) -> (String, u64) {
        self.at.lock().unwrap().clone()
    }

    /// The logs to copy, and a moment at which nothing else had been acknowledged by
    /// this leader.
    pub fn trail(&self) -> Option<(Trail, u64)> {
        let trail = self.trail.lock().unwrap();
        // Writes that are acknowledged within this millisecond come later.
        Some((trail.clone()?, now_ms() - 1))
    }

    /// Number of logs in the trail, and of the times that are kept for them.
    pub fn waiting(&self) -> Option<(usize, usize)> {
        let trail = self.trail.lock().unwrap();
        trail.as_ref().map(|t| (t.logs.len(), t.marks()))
    }

    /// The logs before `name` and this one up to `to` are no longer needed.
    pub fn copied(&self, name: &str, to: u64) {
        if let Some(t) = self.trail.lock().unwrap().as_mut() {
            if let Some(at) = t.logs.iter().position(|l| l.name == name) {
                t.logs.drain(..at);
                t.logs[0].marks.retain(|m| m.1 > to);
            }
        }
    }
}

pub struct Engine {
    state: Arc<RwLock<Option<Map>>>,
    tx: Option<Sender<Msg>>,
    writer: Option<JoinHandle<Writer>>,
    status: Arc<Status>,
    dir: PathBuf,
    token: String,
}

impl Engine {
    /// Opens the directory and keeps a copy of all entries for `get`.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Engine> {
        let mut map = Map::new();
        let writer = Writer::open(dir.as_ref(), options, &mut |k, v| {
            map.insert(k, v);
            Ok(())
        })?;
        Engine::start(writer, Some(map))
    }

    /// Opens the directory and hands every entry to `visit`, in key order.
    pub fn open_with(
        dir: impl AsRef<Path>,
        options: Options,
        visit: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<Engine> {
        let writer = Writer::open(dir.as_ref(), options, visit)?;
        Engine::start(writer, None)
    }

    pub(crate) fn start(writer: Writer, map: Option<Map>) -> Result<Engine> {
        let state = Arc::new(RwLock::new(map));
        let (tx, rx) = channel();
        let shared = state.clone();
        let (status, dir, token) = (writer.status.clone(), writer.dir.clone(), writer.manifest.token.clone());
        let handle =
            std::thread::Builder::new().name("log-writer".into()).spawn(move || writer.run(rx, shared))?;
        Ok(Engine { state, tx: Some(tx), writer: Some(handle), status, dir, token })
    }

    pub fn status(&self) -> Arc<Status> {
        self.status.clone()
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    /// False once another process has taken over.
    pub fn is_owner(&self) -> bool {
        owned_by(&self.dir, &self.token)
    }

    /// Stops writing. None if the contents of the log are uncertain.
    pub(crate) fn release(mut self) -> Option<Follower> {
        self.tx.take();
        let w = self.writer.take()?.join().ok()?;
        let log = w.manifest.log.clone()?;
        w.failed
            .is_none()
            .then(|| Follower::resume(w.dir.clone(), w.manifest.clone(), log, w.log_len, w.delta))
    }

    /// Applies all operations atomically. Returns once they are durable.
    pub fn write(&self, ops: Vec<Op>) -> Result<()> {
        // Found out later, it would stop the writer for everybody.
        if ops_size(&ops) > 3 << 30 {
            return Err(Error::TooLarge);
        }
        self.send(|done| Msg::Write(ops, done))
    }

    pub fn freeze(&self) -> Result<Frozen> {
        self.ask(Msg::Freeze)
    }

    /// From now on, logs are held back until they are copied; see `Status::trail`.
    pub fn record(&self) -> Result<()> {
        self.send(Msg::Record)
    }

    /// Moves the log contents into a segment.
    pub fn flush(&self) -> Result<()> {
        self.send(Msg::Flush)
    }

    /// Writes all files anew without what was deleted, if there is room for that.
    pub fn tidy(&self) -> Result<()> {
        self.send(Msg::Tidy)
    }

    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.state.read().unwrap().as_ref()?.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.state.read().unwrap().as_ref().map_or(0, Map::len)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Hands the contents to the caller. The engine keeps no copy afterwards, so
    /// `get` and `len` see nothing from then on.
    pub fn take_values(&self) -> Map {
        self.state.write().unwrap().take().unwrap_or_default()
    }

    fn send(&self, msg: impl FnOnce(Sender<Result<()>>) -> Msg) -> Result<()> {
        self.ask(msg)
    }

    fn ask<T>(&self, msg: impl FnOnce(Sender<Result<T>>) -> Msg) -> Result<T> {
        let gone = || Error::Stopped("the writer thread ended".into());
        let (done, wait) = channel();
        self.tx.as_ref().ok_or_else(gone)?.send(msg(done)).map_err(|_| gone())?;
        wait.recv().map_err(|_| gone())?
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(h) = self.writer.take() {
            let _ = h.join();
        }
    }
}

/// Smallest log that is written as a segment when memory is short.
const EARLY: u64 = 8 << 20;
/// Finished logs that stay available for standbys.
const KEEP_LOGS: usize = 3;

pub struct Writer {
    dir: PathBuf,
    options: Options,
    manifest: Manifest,
    log: File,
    log_len: u64,
    /// Number that belongs to this log, see `frame`.
    seed: u64,
    delta: Delta,
    next_file: u64,
    failed: Option<Error>,
    status: Arc<Status>,
    /// Files to remove once nobody reads them.
    unused: Vec<String>,
}

impl Writer {
    fn open(
        dir: &Path,
        options: Options,
        visit: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<Writer> {
        let (claimed, token) = Writer::claim(dir, options.only_new)?;

        // The previous owner can no longer acknowledge anything, so the log is final.
        let mut delta = Delta::new();
        let mut end = 0;
        if let Some(name) = &claimed.log {
            let (batches, valid) = frame::read_log(&fsio::read_fresh(&dir.join(name))?, name)?;
            end = valid;
            for ops in batches {
                for op in &ops {
                    remember(&mut delta, op);
                }
            }
        }
        merged(dir, &claimed.segments, &delta, &mut |k, v| match v {
            Some(v) => visit(k, v),
            None => Ok(()),
        })?;
        Writer::begin(dir, options, claimed, token, delta, end)
    }

    /// Makes this process the only one that can have writes acknowledged.
    /// With `only_new`, a directory that somebody has used is left alone.
    pub(crate) fn claim(dir: &Path, only_new: bool) -> Result<(Manifest, String)> {
        fs::create_dir_all(dir)?;
        let token = new_token()?;
        let claimed = claim(dir, &token, only_new)?;
        crash_point("claimed");
        write_owner(dir, &token)?;
        crash_point("owner-written");
        Ok((claimed, token))
    }

    /// Starts a log of its own. `delta` holds the changes of the last log, which
    /// is valid up to `end`.
    pub(crate) fn begin(
        dir: &Path,
        options: Options,
        claimed: Manifest,
        token: String,
        delta: Delta,
        end: u64,
    ) -> Result<Writer> {
        debug_assert_eq!(claimed.token, token);
        let first_log = format!("log-{:020}-{:010}", claimed.epoch, 0);
        let (log, log_len, seed) = new_log(&dir.join(&first_log))?;
        let status = Arc::new(Status {
            epoch: claimed.epoch,
            version: AtomicU64::new(claimed.version),
            failed: AtomicBool::new(false),
            pins: AtomicU64::new(0),
            at: Mutex::new((first_log.clone(), 0)),
            trail: Mutex::new(None),
        });
        let mut w = Writer {
            status,
            unused: Vec::new(),
            dir: dir.to_path_buf(),
            options,
            manifest: claimed,
            log,
            log_len,
            seed,
            delta,
            next_file: 1,
            failed: None,
        };
        // Serving starts only if this second commit wins as well.
        w.rotate(first_log, end, false)?;
        w.remove_leftovers();
        Ok(w)
    }

    fn run(mut self, rx: Receiver<Msg>, state: Arc<RwLock<Option<Map>>>) -> Writer {
        let mut held = None;
        while let Some(msg) = held.take().or_else(|| rx.recv().ok()) {
            let (first, done) = match msg {
                Msg::Freeze(done) => {
                    self.status.pins.fetch_add(1, Ordering::SeqCst);
                    let status = self.status.clone();
                    let mut frozen =
                        Frozen { segments: Vec::new(), log: Default::default(), time: 0, status };
                    let r = self.guarded(Self::flush);
                    frozen.segments = self.manifest.segments.clone();
                    frozen.log = (self.manifest.log.clone().unwrap_or_default(), self.log_len);
                    frozen.time = now_ms();
                    let _ = done.send(r.map(|()| frozen));
                    continue;
                }
                Msg::Record(done) => {
                    self.record();
                    let _ = done.send(Ok(()));
                    continue;
                }
                Msg::Flush(done) => {
                    let r = self.guarded(Self::flush);
                    memory::give_back();
                    let _ = done.send(r);
                    continue;
                }
                Msg::Tidy(done) => {
                    let r = self.guarded(Self::tidy);
                    let _ = done.send(r);
                    continue;
                }
                Msg::Write(ops, done) => (ops, done),
            };
            let mut size = ops_size(&first);
            let mut group = vec![(first, done)];
            while size < self.options.group_bytes {
                match rx.try_recv() {
                    Ok(Msg::Write(ops, done)) => {
                        size += ops_size(&ops);
                        group.push((ops, done));
                    }
                    Ok(other) => {
                        held = Some(other);
                        break;
                    }
                    Err(_) => break,
                }
            }
            let result = self.guarded(|w| w.append(&group));
            let ok = result.is_ok();
            let mut waiting = Vec::with_capacity(group.len());
            {
                let mut map = state.write().unwrap();
                for (ops, done) in group {
                    if ok {
                        for op in &ops {
                            remember(&mut self.delta, op);
                        }
                        if let Some(map) = map.as_mut() {
                            apply(map, ops);
                        }
                    }
                    waiting.push(done);
                }
            }
            for done in waiting {
                let _ = done.send(result.clone());
            }
            let full = self.log_len >= self.options.flush_bytes;
            // Pending changes are in memory. If that is short, they are written earlier.
            if ok && (full || self.log_len >= self.options.flush_bytes.min(EARLY) && memory::pressed()) {
                // These writes are already durable; a failure stops later ones.
                let _ = self.guarded(Self::flush);
                memory::give_back();
            }
        }
        self
    }

    /// After any failure the state of the file is unknown, so nothing more is
    /// written until the directory is reopened and recovered.
    fn guarded(&mut self, f: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        if let Some(e) = &self.failed {
            return Err(match e {
                Error::Fenced => Error::Fenced,
                other => Error::Stopped(other.to_string()),
            });
        }
        let mut r = f(self);
        // A new owner removes the old log, which can surface here as a stale
        // file handle. Report the reason instead of the symptom.
        if matches!(r, Err(Error::Io(_))) && matches!(self.check_owner(), Err(Error::Fenced)) {
            r = Err(Error::Fenced);
        }
        if let Err(e) = &r {
            self.failed = Some(e.clone());
            self.status.failed.store(true, Ordering::SeqCst);
        }
        r
    }

    fn append(&mut self, group: &[(Vec<Op>, Sender<Result<()>>)]) -> Result<()> {
        let mut buf = Vec::new();
        for (ops, _) in group {
            frame::encode(&mut buf, self.log_len ^ self.seed, &frame::encode_ops(ops)?)?;
        }
        let half = buf.len() / 2;
        self.log.write_all(&buf[..half])?;
        crash_point("log-half-written");
        self.log.write_all(&buf[half..])?;
        crash_point("log-before-sync");
        self.log.sync_data()?;
        crash_point("log-after-sync");
        self.check_owner()?;
        self.log_len += buf.len() as u64;
        self.status.at.lock().unwrap().1 = self.log_len;
        let mut trail = self.status.trail.lock().unwrap();
        // The time is taken before anybody gets the answer.
        if trail.as_mut().is_some_and(|t| !t.grow(now_ms(), self.log_len)) {
            *trail = None;
        }
        Ok(())
    }

    fn record(&mut self) {
        let old = |(name, end): &(String, u64)| Logged {
            name: name.clone(),
            end: *end,
            done: true,
            blind: *end,
            marks: Vec::new(),
        };
        let mut logs: Vec<Logged> = self.manifest.before.iter().map(old).collect();
        // The start of a log is no change.
        let blind = if self.log_len > frame::HEADER as u64 { self.log_len } else { 0 };
        let name = self.manifest.log.clone().unwrap_or_default();
        logs.push(Logged { name, end: self.log_len, done: false, blind, marks: Vec::new() });
        *self.status.trail.lock().unwrap() = Some(Trail { since: now_ms(), logs });
    }

    /// Goes on with a new log in the trail. Gives the logs that must stay.
    fn follow_trail(&self) -> Vec<String> {
        let mut trail = self.status.trail.lock().unwrap();
        let Some(t) = trail.as_mut() else { return Vec::new() };
        // A backup storage that cannot be reached must not fill the disk.
        let tight = fsio::room(&self.dir).is_ok_and(|(free, all)| free < 2 * fsio::reserve(all));
        if t.logs.len() > TRAIL_LOGS || tight {
            *trail = None;
            return Vec::new();
        }
        if let Some(last) = t.logs.last_mut() {
            last.done = true;
        }
        let name = self.manifest.log.clone().unwrap_or_default();
        t.logs.push(Logged { name, end: self.log_len, done: false, blind: 0, marks: Vec::new() });
        t.logs.iter().map(|l| l.name.clone()).collect()
    }

    fn check_owner(&self) -> Result<()> {
        let (path, token) = (self.dir.join("OWNER"), self.manifest.token.as_bytes());
        // Giving up is final, so that needs the thorough way of reading.
        if fsio::read_small(&path)? == token || fsio::read_fresh(&path)? == token {
            Ok(())
        } else {
            Err(Error::Fenced)
        }
    }

    fn flush(&mut self) -> Result<()> {
        if self.delta.is_empty() {
            return Ok(());
        }
        let (name, end) = self.next_log()?;
        self.rotate(name, end, false)
    }

    /// Writes everything into one segment without what was deleted, if that fits.
    fn tidy(&mut self) -> Result<()> {
        let mut need = 0;
        merged(&self.dir, &self.manifest.segments, &self.delta, &mut |k, v| {
            need += v.map_or(0, |v| k.len() + v.len() + 64) as u64;
            Ok(())
        })?;
        if self.manifest.segments.is_empty() || need + need / 8 > fsio::room(&self.dir)?.0 {
            return self.flush();
        }
        let (name, end) = self.next_log()?;
        self.rotate(name, end, true)
    }

    /// Goes on in a new log. Returns its name and the end of the last one.
    fn next_log(&mut self) -> Result<(String, u64)> {
        let name = self.new_name("log");
        let end = self.log_len;
        (self.log, self.log_len, self.seed) = new_log(&self.dir.join(&name))?;
        Ok((name, end))
    }

    /// Writes the pending changes as a segment and publishes it together with
    /// the new, empty log.
    fn rotate(&mut self, log_name: String, end: u64, all: bool) -> Result<()> {
        self.log.sync_all()?;
        let mut next = self.manifest.clone();
        next.before.extend(next.log.replace(log_name).map(|old| (old, end)));
        let extra = next.before.len().saturating_sub(KEEP_LOGS);
        let mut obsolete: Vec<String> = next.before.drain(..extra).map(|b| b.0).collect();
        if all || !self.delta.is_empty() {
            let name = self.new_name("seg");
            let from = if all { 0 } else { self.merge_from(&next.segments)? };
            if from < next.segments.len() {
                let mut out = SegmentWriter::create(&self.dir, &name)?;
                // Deletions matter only while an older segment can hold the key.
                merged(&self.dir, &next.segments[from..], &self.delta, &mut |k, v| match v {
                    None if from == 0 => Ok(()),
                    v => out.add(k, v),
                })?;
                out.finish()?;
                obsolete.extend(next.segments.drain(from..));
            } else {
                let mut out = SegmentWriter::create(&self.dir, &name)?;
                for (k, v) in &self.delta {
                    out.add(k.clone(), v.clone())?;
                }
                out.finish()?;
            }
            next.segments.push(name);
        }
        fsio::sync_dir(&self.dir)?;
        crash_point("files-before-commit");
        next.version += 1;
        if !commit(&self.dir, &next)? {
            return Err(Error::Fenced);
        }
        self.manifest = next;
        self.delta.clear();
        self.check_owner()?;
        *self.status.at.lock().unwrap() = (self.manifest.log.clone().unwrap_or_default(), self.log_len);
        self.status.version.store(self.manifest.version, Ordering::SeqCst);
        crash_point("committed-before-cleanup");
        self.unused.append(&mut obsolete);
        let held = self.follow_trail();
        if self.status.pins.load(Ordering::SeqCst) == 0 {
            let all = std::mem::take(&mut self.unused);
            let (stay, gone): (Vec<_>, Vec<_>) = all.into_iter().partition(|n| held.contains(n));
            self.unused = stay;
            for name in gone {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
        if let Some(old) = self.manifest.version.checked_sub(8) {
            let _ = fs::remove_file(self.dir.join(manifest_name(old)));
        }
        Ok(())
    }

    /// Index of the first segment to merge with the pending changes. Merging only
    /// newer segments of similar size keeps large old ones from being rewritten.
    fn merge_from(&self, segments: &[String]) -> Result<usize> {
        let mut size: usize = self.delta.iter().map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len)).sum();
        let mut from = segments.len();
        while from > 0 {
            let older = fs::metadata(self.dir.join(&segments[from - 1]))?.len() as usize;
            if older > size.saturating_mul(2) {
                break;
            }
            size += older;
            from -= 1;
        }
        // Old and new files exist side by side until the end. Without room for that, more
        // segments are better than a failure.
        if (size + size / 8) as u64 > fsio::room(&self.dir)?.0 {
            return Ok(segments.len());
        }
        let full = segments.len() >= self.options.max_segments;
        Ok(match segments.len() - from {
            _ if full => from.min(segments.len() - 1),
            0..=2 => segments.len(),
            _ => from,
        })
    }

    /// Only files from earlier owners are candidates, so a stalled cleanup can
    /// never touch files of a later owner.
    fn remove_leftovers(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        for name in entries.flatten().filter_map(|e| e.file_name().into_string().ok()) {
            let mut parts = name.splitn(3, '-');
            let kind = parts.next().unwrap_or("");
            let number = parts.next().and_then(|n| n.parse::<u64>().ok());
            let stale = match (kind, number) {
                ("seg" | "log", Some(epoch)) => {
                    epoch < self.manifest.epoch
                        && !self.manifest.segments.contains(&name)
                        && self.manifest.log.as_ref() != Some(&name)
                        && !self.manifest.before.iter().any(|b| b.0 == name)
                }
                ("manifest", Some(version)) => version + 8 < self.manifest.version,
                _ => false,
            };
            if stale {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }

    fn new_name(&mut self, kind: &str) -> String {
        let n = self.next_file;
        self.next_file += 1;
        format!("{kind}-{:020}-{n:010}", self.manifest.epoch)
    }
}

fn manifest_name(version: u64) -> String {
    format!("manifest-{version:020}")
}

/// The given version, or the latest one.
pub(crate) fn read_manifest(dir: &Path, version: Option<u64>) -> Result<Option<Manifest>> {
    let mut latest = version;
    for entry in version.is_none().then(|| fs::read_dir(dir)).transpose()?.into_iter().flatten() {
        let name = entry?.file_name();
        let version = name.to_str().and_then(|n| n.strip_prefix("manifest-")?.parse::<u64>().ok());
        latest = latest.max(version);
    }
    let Some(version) = latest else {
        return Ok(None);
    };
    let name = manifest_name(version);
    let damaged = || Error::Corrupt(name.clone());
    let raw = fsio::read_fresh(&dir.join(&name))?;
    let checked: Checked = serde_json::from_slice(&raw).map_err(|_| damaged())?;
    if crc32fast::hash(checked.manifest.as_bytes()) != checked.crc {
        return Err(damaged());
    }
    // Other fields may have changed as well, so this comes first.
    let format = serde_json::from_str::<Format>(&checked.manifest).map_err(|_| damaged())?.format;
    if format > 1 {
        return Err(Error::Newer(format));
    }
    let m: Manifest = serde_json::from_str(&checked.manifest).map_err(|_| damaged())?;
    if m.format != 1 || m.version != version {
        return Err(damaged());
    }
    Ok(Some(m))
}

#[derive(Deserialize)]
struct Format {
    format: u64,
}

/// Publishes a manifest, unless its version or a later one exists.
pub(crate) fn commit(dir: &Path, m: &Manifest) -> Result<bool> {
    let json = |e: serde_json::Error| Error::Io(e.to_string());
    let manifest = serde_json::to_string(m).map_err(json)?;
    let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
    let bytes = serde_json::to_vec(&checked).map_err(json)?;
    let tmp = dir.join(format!("tmp-{}", m.token));
    let name = manifest_name(m.version);
    if !fsio::publish_exclusive(&tmp, &dir.join(&name), &bytes)? {
        return Ok(false);
    }
    // Old versions are removed, so the name is free again for a process that stood still for
    // long. It must not win: what it knows is out of date.
    for entry in fs::read_dir(dir)? {
        let other = entry?.file_name();
        if other.to_str().is_some_and(|o| o.starts_with("manifest-") && *o > *name) {
            let _ = fs::remove_file(dir.join(&name));
            return Ok(false);
        }
    }
    Ok(true)
}

impl Manifest {
    /// The next version, owned by `token`.
    pub(crate) fn claimed_by(&self, token: &str) -> Manifest {
        let version = self.version + 1;
        Manifest { version, epoch: version, token: token.to_string(), ..self.clone() }
    }
}

pub(crate) fn owned_by(dir: &Path, token: &str) -> bool {
    fsio::read_small(&dir.join("OWNER")).is_ok_and(|t| t == token.as_bytes())
}

fn claim(dir: &Path, token: &str, only_new: bool) -> Result<Manifest> {
    for _ in 0..100 {
        let m = read_manifest(dir, None)?.unwrap_or(Manifest {
            format: 1,
            version: 0,
            epoch: 0,
            token: String::new(),
            segments: Vec::new(),
            log: None,
            before: Vec::new(),
        });
        if only_new && m.version > 0 {
            return Err(Error::Fenced);
        }
        let m = m.claimed_by(token);
        if commit(dir, &m)? {
            return Ok(m);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    Err(Error::Fenced)
}

/// Overwritten in place on purpose: tokens have a fixed length, and keeping the
/// same file lets NFS clients revalidate it with a plain open.
pub(crate) fn write_owner(dir: &Path, token: &str) -> Result<()> {
    let path = dir.join("OWNER");
    let mut f = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
    f.write_all(token.as_bytes())?;
    f.sync_all()?;
    fsio::sync_dir(dir)?;
    Ok(())
}

pub(crate) fn new_token() -> Result<String> {
    let mut random = [0u8; 16];
    io::Read::read_exact(&mut File::open("/dev/urandom")?, &mut random)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    Ok(format!("{now:016x}{:032x}", u128::from_le_bytes(random)))
}

/// Creates a log. Returns its length and number as well.
fn new_log(path: &Path) -> Result<(File, u64, u64)> {
    let (start, seed) = frame::log_start()?;
    let mut log = fsio::create_new(path)?;
    log.write_all(&start)?;
    Ok((log, start.len() as u64, seed))
}

struct SegmentWriter {
    out: io::BufWriter<File>,
    chunk: Vec<Op>,
    size: usize,
    frames: u64,
}

impl SegmentWriter {
    fn create(dir: &Path, name: &str) -> Result<SegmentWriter> {
        let out = io::BufWriter::with_capacity(1 << 20, fsio::create_new(&dir.join(name))?);
        Ok(SegmentWriter { out, chunk: Vec::new(), size: 0, frames: 0 })
    }

    /// Keys must be added in ascending order.
    fn add(&mut self, k: Vec<u8>, v: Option<Vec<u8>>) -> Result<()> {
        self.chunk.push(match v {
            Some(v) => Op::Put(k, v),
            None => Op::Delete(k),
        });
        self.size += ops_size(&self.chunk[self.chunk.len() - 1..]);
        if self.size > 1 << 20 || self.chunk.len() == 256 {
            self.frame()
        } else {
            Ok(())
        }
    }

    fn frame(&mut self) -> Result<()> {
        if !self.chunk.is_empty() {
            let mut buf = Vec::new();
            frame::encode(&mut buf, 0, &frame::encode_ops(&self.chunk)?)?;
            self.out.write_all(&buf)?;
            self.frames += 1;
            self.chunk.clear();
            self.size = 0;
        }
        Ok(())
    }

    /// The footer proves that the segment is complete.
    fn finish(mut self) -> Result<()> {
        self.frame()?;
        crash_point("segment-half-written");
        let mut footer = Vec::new();
        frame::encode(&mut footer, self.frames, b"end")?;
        self.out.write_all(&footer)?;
        self.out.into_inner().map_err(|e| Error::Io(e.to_string()))?.sync_all()?;
        Ok(())
    }
}

/// Writes a segment from older ones and changes to them. Deletions are kept.
pub(crate) fn write_segment(dir: &Path, name: &str, older: &[String], delta: &Delta) -> Result<()> {
    let mut out = SegmentWriter::create(dir, name)?;
    merged(dir, older, delta, &mut |k, v| out.add(k, v))?;
    out.finish()
}

/// Reads a segment frame by frame.
struct SegmentReader {
    name: String,
    file: io::BufReader<File>,
    left: u64,
    ops: std::vec::IntoIter<Op>,
    frames: u64,
    done: bool,
}

impl SegmentReader {
    fn open(dir: &Path, name: &str) -> Result<SegmentReader> {
        let file = File::open(dir.join(name))?;
        let left = file.metadata()?.len();
        // A merge reads all segments at the same time.
        let ahead = if memory::pressed() { 128 << 10 } else { 1 << 20 };
        let file = io::BufReader::with_capacity(ahead, file);
        Ok(SegmentReader {
            name: name.into(),
            file,
            left,
            ops: Vec::new().into_iter(),
            frames: 0,
            done: false,
        })
    }

    fn next(&mut self) -> Result<Option<Op>> {
        loop {
            if let Some(op) = self.ops.next() {
                return Ok(Some(op));
            }
            if self.done {
                return Ok(None);
            }
            let damaged = || Error::Corrupt(self.name.clone());
            let mut buf = vec![0; frame::HEADER];
            let rest = self.left.checked_sub(buf.len() as u64).ok_or_else(damaged)?;
            io::Read::read_exact(&mut self.file, &mut buf)?;
            let len = frame::payload_len(&buf).filter(|n| *n as u64 <= rest).ok_or_else(damaged)?;
            buf.resize(frame::HEADER + len, 0);
            io::Read::read_exact(&mut self.file, &mut buf[frame::HEADER..])?;
            let (count, payload, _) = frame::decode(&buf, 0).ok_or_else(damaged)?;
            self.left = rest - len as u64;
            if self.left == 0 {
                if payload != b"end" || count != self.frames {
                    return Err(damaged());
                }
                self.done = true;
            } else {
                self.ops = frame::decode_ops(payload).ok_or_else(damaged)?.into_iter();
                self.frames += 1;
            }
        }
    }
}

/// Joins segments (oldest first) and the pending changes in key order. The
/// newest entry of a key wins; deletions are passed on as None.
pub(crate) fn merged(
    dir: &Path,
    segments: &[String],
    delta: &Delta,
    out: &mut dyn FnMut(Vec<u8>, Option<Vec<u8>>) -> Result<()>,
) -> Result<()> {
    let split = |op: Op| match op {
        Op::Put(k, v) => (k, Some(v)),
        Op::Delete(k) => (k, None),
    };
    let mut readers = segments.iter().map(|n| SegmentReader::open(dir, n)).collect::<Result<Vec<_>>>()?;
    let mut heads = readers.iter_mut().map(|r| Ok(r.next()?.map(split))).collect::<Result<Vec<_>>>()?;
    let mut pending = delta.iter().peekable();
    loop {
        let oldest = heads.iter().flatten().map(|h| &h.0);
        let Some(key) = oldest.chain(pending.peek().map(|p| p.0)).min().cloned() else {
            return Ok(());
        };
        let mut value = None;
        for (head, reader) in heads.iter_mut().zip(&mut readers) {
            if head.as_ref().is_some_and(|h| h.0 == key) {
                value = head.take().and_then(|h| h.1);
                *head = reader.next()?.map(split);
            }
        }
        if let Some((_, v)) = pending.next_if(|p| *p.0 == key) {
            value = v.clone();
        }
        out(key, value)?;
    }
}

fn apply(map: &mut Map, ops: Vec<Op>) {
    for op in ops {
        match op {
            Op::Put(k, v) => map.insert(k, v),
            Op::Delete(k) => map.remove(&k),
        };
    }
}

pub(crate) fn remember(delta: &mut Delta, op: &Op) {
    match op {
        Op::Put(k, v) => delta.insert(k.clone(), Some(v.clone())),
        Op::Delete(k) => delta.insert(k.clone(), None),
    };
}

fn ops_size(ops: &[Op]) -> usize {
    ops.iter()
        .map(|op| match op {
            Op::Put(k, v) => 9 + k.len() + v.len(),
            Op::Delete(k) => 9 + k.len(),
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_removed_version_cannot_be_published_again() {
        let dir = tempfile::tempdir().unwrap();
        let version = |v: u64| Manifest {
            format: 1,
            version: v,
            epoch: v,
            token: format!("{v}"),
            segments: Vec::new(),
            log: None,
            before: Vec::new(),
        };
        for v in 1..=12 {
            assert!(commit(dir.path(), &version(v)).unwrap());
        }
        let old = dir.path().join(manifest_name(3));
        fs::remove_file(&old).unwrap();
        assert!(!commit(dir.path(), &version(3)).unwrap() && !old.exists());
        assert_eq!(read_manifest(dir.path(), None).unwrap().unwrap().version, 12);
        assert!(commit(dir.path(), &version(13)).unwrap());
    }

    #[test]
    fn data_of_a_newer_version_is_not_called_damaged() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = r#"{"format":2,"version":7,"something":[]}"#.to_string();
        let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
        fs::write(dir.path().join(manifest_name(7)), serde_json::to_vec(&checked).unwrap()).unwrap();
        assert!(matches!(read_manifest(dir.path(), None), Err(Error::Newer(2))));
        assert!(matches!(Engine::open(dir.path(), Options::default()), Err(Error::Newer(2))));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn the_times_of_writes_are_limited() {
        let log = |name: &str| Logged { name: name.into(), end: 0, done: false, blind: 0, marks: Vec::new() };
        let mut t = Trail { since: 0, logs: vec![log("a")] };
        // 500 writes per second, for more than an hour.
        for n in 1..=2_000_000u64 {
            if n == 1_000_000 {
                t.logs.push(log("b"));
            }
            assert!(t.grow(n * 2, n * 100));
            assert!(t.marks() <= TRAIL_MARKS);
        }
        for (log, last) in t.logs.iter().zip([999_999u64, 2_000_000]) {
            assert_eq!((log.end, log.marks.last()), (last * 100, Some(&(last * 2, last * 100))));
            assert!(log.marks.windows(2).all(|m| m[0].0 < m[1].0 && m[0].1 < m[1].1));
            // No write gets a time that is too early, or more than a second too late.
            for m in log.marks.windows(2) {
                let first = (m[0].1 / 100 + 1) * 2;
                assert!(m[1].0 == m[1].1 / 50 && m[1].0 - first < 1000);
            }
        }
        // One write per second cannot be thinned out, so it ends at some point.
        let mut t = Trail { since: 0, logs: vec![log("a")] };
        let end = (1..200_000u64).find(|n| !t.grow(n * 1000, *n));
        assert_eq!(end, Some(TRAIL_MARKS as u64 + 1));
    }
}
