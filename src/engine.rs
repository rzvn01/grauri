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
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
    /// The data has an entry of a kind that this version does not know.
    Unknown(String),
    /// The data is intact, but does not go with the settings of the server.
    Unfit(String),
    /// A setting is wrong, and going on with it would harm the data.
    Setting(String),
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
            Error::Unknown(entry) => write!(
                f,
                "a newer version of Grauri wrote this data (the entry {entry} is not known here); start that version or a later one, nothing was deleted"
            ),
            Error::Unfit(e) | Error::Setting(e) => write!(f, "{e}"),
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
    /// More segments than this are always merged.
    pub max_segments: usize,
    /// Upper bound for the data synced together.
    pub group_bytes: usize,
    /// Refuse a directory that has been used before.
    pub only_new: bool,
    /// Nobody else can take over, so the log says what helps once a file turns out damaged.
    pub alone: bool,
}

/// What helps once an instance without standbys finds that a start would not find everything.
pub const AFTER_DAMAGE: &str = "The contents in memory are complete, but a start would not find them all: a file is damaged, missing or cannot be read. Copy all collections to another server with `grauri copy` before any restart, those that are divided over cells from their front; a snapshot cannot be made in this state";

impl Default for Options {
    fn default() -> Self {
        // Tests make logs small, so that they see many of them.
        static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
        let given = GIVEN.get_or_init(|| std::env::var("GRAURI_FLUSH_BYTES").ok()?.parse().ok());
        let flush_bytes = given.unwrap_or(64 << 20);
        Options { flush_bytes, max_segments: 8, group_bytes: 8 << 20, only_new: false, alone: false }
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
    Adopt(String, Sender<Result<()>>),
}

/// What others may know about the writer.
pub struct Status {
    pub epoch: u64,
    version: AtomicU64,
    /// When the writer failed.
    failed: OnceLock<Instant>,
    files: Mutex<Files>,
    /// The engine is about to end.
    ending: AtomicBool,
    /// Somebody else keeps the changes until they are in a segment, so the log is not synced.
    kept_elsewhere: AtomicBool,
    /// Readers of segments; see `Frozen`.
    pins: AtomicU64,
    at: Mutex<(String, u64)>,
    /// None unless logs are copied. Also None after they could not be held back any longer.
    trail: Mutex<Option<Trail>>,
}

/// What a single instance knows about the files since its writer failed.
#[derive(Default)]
struct Files {
    /// One is damaged, missing or cannot be read.
    lost: bool,
    /// When a start would have found everything last.
    whole: Option<Instant>,
}

impl Status {
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    pub fn failed(&self) -> bool {
        self.failed.get().is_some()
    }

    /// How long ago the writer failed.
    pub fn failed_for(&self) -> Option<Duration> {
        self.failed.get().map(|f| f.elapsed())
    }

    /// Whether a start would not find everything that a single instance has in memory.
    pub fn found_damage(&self) -> bool {
        self.files.lock().unwrap().lost
    }

    /// Whether a start would find everything, as of a moment ago. Only known after a failure.
    pub fn can_start(&self) -> bool {
        self.files.lock().unwrap().whole.is_some_and(|at| at.elapsed() < 3 * AGAIN)
    }

    fn saw(&self, found: &Result<()>) {
        let mut files = self.files.lock().unwrap();
        if let (Err(e), false) = (found, files.lost) {
            eprintln!("{e}. {AFTER_DAMAGE}");
        }
        *files = Files { lost: found.is_err(), whole: found.is_ok().then(Instant::now) };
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

/// Whoever has to agree before a change is final, see `group`.
pub trait Lead: Send + Sync {
    fn propose(self: Arc<Self>, ops: Vec<Op>) -> Result<Pending>;
    fn leads(&self) -> bool;
    /// Higher for every later leader.
    fn number(&self) -> (u64, u64);
}

/// The way that changes take.
enum Way {
    /// Straight into the own log.
    Own,
    /// Through a group. None while another member leads.
    Group(Option<Arc<dyn Lead>>),
}

pub struct Engine {
    way: RwLock<Way>,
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
        let ended = Ended { status: status.clone(), dir: dir.clone(), alone: writer.options.alone };
        let work = move || {
            let _ended = ended;
            writer.run(rx, shared)
        };
        let handle = std::thread::Builder::new().name("log-writer".into()).spawn(work)?;
        let way = RwLock::new(Way::Own);
        Ok(Engine { way, state, tx: Some(tx), writer: Some(handle), status, dir, token })
    }

    pub fn status(&self) -> Arc<Status> {
        self.status.clone()
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    /// False once another process has taken over.
    pub fn is_owner(&self) -> bool {
        let agreed = match &*self.way.read().unwrap() {
            Way::Own => true,
            Way::Group(lead) => lead.as_ref().is_some_and(|l| l.leads()),
        };
        agreed && owned_by(&self.dir, &self.token)
    }

    /// A number that is higher for every later leader.
    pub(crate) fn term(&self) -> Result<(u64, u64)> {
        match &*self.way.read().unwrap() {
            Way::Own => Ok((self.status.epoch, 0)),
            Way::Group(lead) => lead.as_ref().map(|l| l.number()).ok_or(Error::Fenced),
        }
    }

    /// From now on, changes need the group, and are refused without `lead`. After a crash, the last
    /// ones can be missing: the common log of the group still has them.
    pub(crate) fn follow_group(&self, lead: Option<Arc<dyn Lead>>) {
        self.status.kept_elsewhere.store(true, Ordering::SeqCst);
        *self.way.write().unwrap() = Way::Group(lead);
    }

    /// Stops writing. None if the contents of the log are uncertain.
    pub(crate) fn release(mut self) -> Option<Follower> {
        self.status.ending.store(true, Ordering::SeqCst);
        self.tx.take();
        let w = self.writer.take()?.join().ok()?;
        let log = w.manifest.log.clone()?;
        w.failed
            .is_none()
            .then(|| Follower::resume(w.dir.clone(), w.manifest.clone(), log, w.log_len, w.delta))
    }

    /// Applies all operations atomically. Returns once they are durable.
    pub fn write(&self, ops: Vec<Op>) -> Result<()> {
        self.hand_over(ops)?.wait()
    }

    /// The same without asking the group: what it has agreed on.
    pub(crate) fn write_final(&self, ops: Vec<Op>) -> Result<()> {
        self.tell(|done| Msg::Write(ops, done)).map(Pending::Own)?.wait()
    }

    /// Replaces everything by the contents of a segment that `Incoming` has made.
    pub(crate) fn adopt(&self, name: String) -> Result<()> {
        self.send(|done| Msg::Adopt(name, done))
    }

    /// Gives the operations to the writer. They come into the log in the order of these calls,
    /// and those that are there together are synced together. After an error here, nothing was
    /// written.
    pub fn hand_over(&self, ops: Vec<Op>) -> Result<Pending> {
        // Found out later, it would stop the writer for everybody.
        if ops_size(&ops) > 3 << 30 {
            return Err(Error::TooLarge);
        }
        let lead = match &*self.way.read().unwrap() {
            Way::Own => None,
            Way::Group(lead) => Some(lead.clone().ok_or(Error::Fenced)?),
        };
        match lead {
            Some(l) => l.propose(ops),
            None => self.tell(|done| Msg::Write(ops, done)).map(Pending::Own),
        }
    }

    pub fn freeze(&self) -> Result<Frozen> {
        self.ask(Msg::Freeze)
    }

    /// The same, but gives up after some time. What comes later is let go.
    pub fn freeze_within(&self, time: Duration) -> Result<Frozen> {
        self.tell(Msg::Freeze)?.recv_timeout(time).map_err(|e| match e {
            RecvTimeoutError::Timeout => Error::Io(format!("the storage took longer than {time:.1?}")),
            RecvTimeoutError::Disconnected => gone(),
        })?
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
        self.tell(msg)?.recv().map_err(|_| gone())?
    }

    fn tell<T>(&self, msg: impl FnOnce(Sender<Result<T>>) -> Msg) -> Result<Receiver<Result<T>>> {
        let (done, wait) = channel();
        self.tx.as_ref().ok_or_else(gone)?.send(msg(done)).map_err(|_| gone())?;
        Ok(wait)
    }
}

fn gone() -> Error {
    Error::Stopped("the writer thread ended".into())
}

/// A write that was handed over. Once one of them fails, all later ones fail too.
#[must_use = "nobody knows yet whether it is durable"]
pub enum Pending {
    Own(Receiver<Result<()>>),
    Group(Box<dyn FnOnce() -> Result<()> + Send>),
}

impl Pending {
    /// Returns once the write is durable and nobody else owned the directory after that.
    pub fn wait(self) -> Result<()> {
        match self {
            Pending::Own(done) => done.recv().map_err(|_| gone())?,
            Pending::Group(wait) => wait(),
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.status.ending.store(true, Ordering::SeqCst);
        self.tx.take();
        if let Some(h) = self.writer.take() {
            let _ = h.join();
        }
    }
}

/// Notes that the log-writer ended by a panic, after which nothing is written either.
struct Ended {
    status: Arc<Status>,
    dir: PathBuf,
    alone: bool,
}

impl Drop for Ended {
    fn drop(&mut self) {
        if std::thread::panicking() && self.status.failed.set(Instant::now()).is_ok() && self.alone {
            watch_files(&self.dir, &self.status);
        }
    }
}

/// Fails if a start would not find what this process has: a manifest that is not older, and all
/// files that it names. With `whole`, they are read to the end as well, like at a start.
fn find_files(dir: &Path, version: u64, whole: bool) -> Result<()> {
    let latest = read_manifest(dir, None)?.filter(|m| m.version >= version);
    let m = latest.ok_or_else(|| Error::Io("the manifest is missing".into()))?;
    for name in m.segments.iter().chain(&m.log) {
        File::open(dir.join(name)).map_err(|e| unread(name, e))?;
    }
    if whole {
        if let Some(log) = &m.log {
            frame::read_log(&fsio::read_fresh(&dir.join(log)).map_err(|e| unread(log, e))?, log)?;
        }
        merged(dir, &m.segments, &Delta::new(), &mut |_, _| Ok(()))?;
        memory::give_back();
    }
    Ok(())
}

fn unread(name: &str, e: io::Error) -> Error {
    Error::Io(format!("{name}: {e}"))
}

/// Looks again and again whether a start would find everything, after the writer of a single
/// instance has failed. Until it would, this process may have the last complete copy. All files
/// are read once. The storage can hang, so nobody waits for this.
fn watch_files(dir: &Path, status: &Arc<Status>) {
    let (dir, version, status) = (dir.to_path_buf(), status.version(), Arc::downgrade(status));
    let work = move || {
        let mut read = false;
        loop {
            let began = Instant::now();
            let found = find_files(&dir, version, !read);
            let Some(status) = status.upgrade() else { return };
            status.saw(&found);
            drop(status);
            let pause = match found {
                Ok(()) => AGAIN,
                // That does not get better.
                Err(Error::Corrupt(_)) => return,
                Err(_) => AGAIN.max(5 * began.elapsed()),
            };
            read |= found.is_ok();
            std::thread::sleep(pause);
        }
    };
    // Without the thread nothing asks for a restart.
    let _ = std::thread::Builder::new().name("files".into()).spawn(work);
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
    /// As much of the log is on the disk for certain.
    synced: u64,
    /// Number that belongs to this log, see `frame`.
    seed: u64,
    delta: Delta,
    next_file: u64,
    failed: Option<Error>,
    status: Arc<Status>,
    /// Files to remove once nobody reads them.
    unused: Vec<String>,
    merge: Option<Merge>,
    /// The segments have changed, or a merge was not possible: look again at this time.
    look: Option<Instant>,
}

/// Segments that are being joined into a new one while writes go on. Segments never change, so
/// that needs no lock. The writer replaces them when the new one is complete.
struct Merge {
    name: String,
    from: Vec<String>,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Result<()>>,
}

/// Without a limit, writes that are quicker than the merges could pile up segments.
const MOST_SEGMENTS: usize = 32;
/// A merge that failed is tried again after this time.
const AGAIN: Duration = Duration::from_secs(30);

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
            failed: OnceLock::new(),
            files: Mutex::default(),
            ending: AtomicBool::new(false),
            kept_elsewhere: AtomicBool::new(false),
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
            synced: 0,
            seed,
            delta,
            next_file: 1,
            failed: None,
            merge: None,
            look: Some(Instant::now()),
        };
        // Serving starts only if this second commit wins as well.
        w.rotate(first_log, end, false)?;
        w.remove_leftovers();
        Ok(w)
    }

    fn run(mut self, rx: Receiver<Msg>, state: Arc<RwLock<Option<Map>>>) -> Writer {
        let mut held = None;
        while let Some(msg) = held.take().or_else(|| self.wait(&rx)) {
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
                Msg::Adopt(name, done) => {
                    let r = self.guarded(|w| w.adopt(name));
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
        self.end_merge(false);
        self
    }

    /// The next message. Takes care of merges meanwhile.
    fn wait(&mut self, rx: &Receiver<Msg>) -> Option<Msg> {
        loop {
            self.care();
            let busy = self.merge.is_some() || self.look.is_some();
            if !busy && self.unused.is_empty() {
                return rx.recv().ok();
            }
            match rx.recv_timeout(Duration::from_millis(if busy { 50 } else { 500 })) {
                Ok(msg) => return Some(msg),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return None,
            }
        }
    }

    /// Publishes a merge that is complete, and starts the next one.
    fn care(&mut self) {
        if self.failed.is_some() {
            self.end_merge(false);
            self.look = None;
            self.unused.clear();
            return;
        }
        self.clear(&self.held_logs());
        if let Some(m) = self.merge.take_if(|m| m.thread.is_finished()) {
            let done = m.thread.join().unwrap_or_else(|_| Err(Error::Io("the merge ended early".into())));
            match done {
                Ok(()) => drop(self.guarded(|w| w.replace(m.from, m.name))),
                // Damage has to be known as soon as possible, so it stops the writes.
                Err(e @ Error::Corrupt(_)) => drop(self.guarded(|_| Err(e))),
                Err(e) => {
                    if self.guarded(|w| w.check_owner()).is_ok() {
                        eprintln!("merging files: {e}; trying again later");
                    }
                    self.look = Some(Instant::now() + AGAIN);
                }
            }
        }
        if self.failed.is_none() && self.merge.is_none() && self.look.is_some_and(|at| at <= Instant::now()) {
            self.look = match self.begin_merge() {
                Ok(true) => None,
                // There is no room.
                Ok(false) => Some(Instant::now() + AGAIN),
                Err(e) => {
                    eprintln!("merging files: {e}; trying again later");
                    Some(Instant::now() + AGAIN)
                }
            };
        }
    }

    /// Starts to join the newest segments if there are many of similar size. False if that has
    /// to wait.
    fn begin_merge(&mut self) -> Result<bool> {
        let all = &self.manifest.segments;
        let mut sizes = Vec::new();
        for name in all {
            sizes.push(fs::metadata(self.dir.join(name)).map_err(|e| unread(name, e))?.len());
        }
        // Old and new files exist side by side until the end, and writes go on meanwhile. With
        // less than twice the reserve, logs are no longer held for the backup storage.
        let (free, total) = fsio::room(&self.dir)?;
        let reserve = fsio::reserve(total) * if self.status.waiting().is_some() { 2 } else { 1 };
        let spare = free.saturating_sub(reserve + 2 * self.options.flush_bytes);
        let from = match merge_from(&sizes, self.options.max_segments) {
            _ if is_last_chance(&sizes, spare, self.options.flush_bytes) => 0,
            // A few of them are better than none.
            Some(from) => match (from..sizes.len() - 1).find(|from| cost(&sizes[*from..]) <= spare) {
                Some(from) => from,
                None => return Ok(false),
            },
            None => return Ok(true),
        };
        let from_start = from == 0;
        let from = all[from..].to_vec();
        let name = self.new_name("seg");
        let stop = Arc::new(AtomicBool::new(false));
        let (dir, to, parts, halt) = (self.dir.clone(), name.clone(), from.clone(), stop.clone());
        let work = move || {
            #[cfg(test)]
            tests::pause(&halt);
            let file = dir.join(&to);
            let (mut out, mut written) = (SegmentWriter::create(&dir, &to)?, 0);
            let done = merged(&dir, &parts, &Delta::new(), &mut |k, v| {
                if halt.load(Ordering::Relaxed) {
                    return Err(Error::Stopped("the merge is not needed".into()));
                }
                written += v.as_ref().map_or(0, |v| k.len() + v.len()) as u64;
                if written >= 8 << 20 {
                    written = 0;
                    let (free, total) = fsio::room(&dir)?;
                    // Writes need what is left more than this does.
                    if free < fsio::reserve(total) / 2 {
                        return Err(Error::Io("there is too little room".into()));
                    }
                }
                match v {
                    // Deletions matter only while an older segment can hold the key.
                    None if from_start => Ok(()),
                    v => out.add(k, v),
                }
            });
            let done = done.and_then(|()| out.finish());
            if done.is_err() || halt.load(Ordering::Relaxed) {
                // No manifest will name it.
                let _ = fs::remove_file(file);
            }
            done
        };
        let thread = std::thread::Builder::new().name("merge".into()).spawn(work)?;
        self.merge = Some(Merge { name, from, stop, thread });
        Ok(true)
    }

    /// Publishes a manifest with `name` in place of the segments that it was made from.
    fn replace(&mut self, from: Vec<String>, name: String) -> Result<()> {
        let mut next = self.manifest.clone();
        let at = next.segments.windows(from.len()).position(|w| *w == from[..]);
        let at = at.ok_or_else(|| Error::Io("the merged files are not in use".into()))?;
        next.segments.splice(at..at + from.len(), [name]);
        fsio::sync_dir(&self.dir)?;
        crash_point("merged-before-commit");
        self.publish(next, from, false)
    }

    /// Gives up a merge. It may still be syncing its file, which nobody has to wait for unless
    /// the room is needed.
    fn end_merge(&mut self, wait: bool) {
        if let Some(m) = self.merge.take() {
            m.stop.store(true, Ordering::Relaxed);
            if wait {
                let _ = m.thread.join();
                // It may have been complete already. No manifest names it.
                let _ = fs::remove_file(self.dir.join(&m.name));
            }
            self.look = Some(Instant::now());
        }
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
        // A new owner removes the old files, which can surface here as a stale
        // file handle. Report the reason instead of the symptom.
        let missing = self.options.alone && matches!(r, Err(Error::Corrupt(_)));
        if (missing || matches!(r, Err(Error::Io(_)))) && matches!(self.check_owner(), Err(Error::Fenced)) {
            r = Err(Error::Fenced);
        }
        if let Err(e) = &r {
            // The writes only learn that they failed, and with standbys not even that.
            if !matches!(e, Error::Fenced) {
                eprintln!("writing has ended: {e}");
            }
            self.failed = Some(e.clone());
            let _ = self.status.failed.set(Instant::now());
            if self.options.alone && !matches!(e, Error::Fenced) {
                // The first answer already says what helps.
                let found = match e {
                    Error::Corrupt(_) => Err(e.clone()),
                    _ => find_files(&self.dir, self.manifest.version, false),
                };
                if found.is_err() {
                    self.status.saw(&found);
                }
                watch_files(&self.dir, &self.status);
            }
        }
        r
    }

    fn append(&mut self, group: &[(Vec<Op>, Sender<Result<()>>)]) -> Result<()> {
        let mut buf = Vec::new();
        for (ops, _) in group {
            frame::encode(&mut buf, self.synced ^ self.seed, &frame::encode_ops(ops)?)?;
        }
        let half = buf.len() / 2;
        self.log.write_all(&buf[..half])?;
        crash_point("log-half-written");
        self.log.write_all(&buf[half..])?;
        crash_point("log-before-sync");
        #[cfg(test)]
        fsio::tests::before_sync(&self.dir)?;
        if !self.status.kept_elsewhere.load(Ordering::SeqCst) {
            fsio::sync_log(&self.log)?;
            self.synced = self.log_len + buf.len() as u64;
        }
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

    /// Removes files that are no longer in use, unless somebody still reads segments.
    fn clear(&mut self, held: &[String]) {
        if !self.unused.is_empty() && self.status.pins.load(Ordering::SeqCst) == 0 {
            let all = std::mem::take(&mut self.unused);
            let (stay, gone): (Vec<_>, Vec<_>) = all.into_iter().partition(|n| held.contains(n));
            self.unused = stay;
            for name in gone {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }

    /// Logs that must stay because they were not copied to the backup storage.
    fn held_logs(&self) -> Vec<String> {
        let trail = self.status.trail.lock().unwrap();
        trail.iter().flat_map(|t| &t.logs).map(|l| l.name.clone()).collect()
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
        self.end_merge(true);
        let mut need = 0;
        let read = merged(&self.dir, &self.manifest.segments, &self.delta, &mut |k, v| {
            need += v.map_or(0, |v| k.len() + v.len() + 64) as u64;
            Ok(())
        });
        // Nothing was written, so it is a file that a start could not read either.
        read.map_err(|e| match e {
            Error::Io(e) if self.options.alone => Error::Corrupt(e),
            e => e,
        })?;
        if self.manifest.segments.is_empty() || need + need / 8 > fsio::room(&self.dir)?.0 {
            return self.flush();
        }
        let (name, end) = self.next_log()?;
        self.rotate(name, end, true)
    }

    /// Goes on with one segment that holds everything. Standbys have to load it again.
    fn adopt(&mut self, name: String) -> Result<()> {
        self.end_merge(true);
        let (log, _) = self.next_log()?;
        self.log.sync_all()?;
        self.synced = self.log_len;
        let mut next = self.manifest.clone();
        let mut obsolete = std::mem::replace(&mut next.segments, vec![name]);
        obsolete.extend(next.log.replace(log));
        obsolete.extend(next.before.drain(..).map(|b| b.0));
        fsio::sync_dir(&self.dir)?;
        crash_point("adopt-before-commit");
        self.publish(next, obsolete, true)
    }

    /// Goes on in a new log. Returns its name and the end of the last one.
    fn next_log(&mut self) -> Result<(String, u64)> {
        let name = self.new_name("log");
        let end = self.log_len;
        (self.log, self.log_len, self.seed) = new_log(&self.dir.join(&name))?;
        self.synced = 0;
        Ok((name, end))
    }

    /// Writes the pending changes as a segment and publishes it together with
    /// the new, empty log.
    fn rotate(&mut self, log_name: String, end: u64, all: bool) -> Result<()> {
        self.log.sync_all()?;
        self.synced = self.log_len;
        let mut next = self.manifest.clone();
        next.before.extend(next.log.replace(log_name).map(|old| (old, end)));
        let extra = next.before.len().saturating_sub(KEEP_LOGS);
        let mut obsolete: Vec<String> = next.before.drain(..extra).map(|b| b.0).collect();
        if all || !self.delta.is_empty() {
            let name = self.new_name("seg");
            let mut out = SegmentWriter::create(&self.dir, &name)?;
            if all {
                merged(&self.dir, &next.segments, &self.delta, &mut |k, v| match v {
                    None => Ok(()),
                    v => out.add(k, v),
                })?;
                obsolete.append(&mut next.segments);
            } else {
                // Merges go on beside the writes, see `Merge`.
                for (k, v) in &self.delta {
                    out.add(k.clone(), v.clone())?;
                }
            }
            out.finish()?;
            next.segments.push(name);
        }
        fsio::sync_dir(&self.dir)?;
        crash_point("files-before-commit");
        self.publish(next, obsolete, true)?;
        while self.merge.is_some()
            && self.manifest.segments.len() > MOST_SEGMENTS
            && !self.status.ending.load(Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_millis(20));
            self.care();
        }
        Ok(())
    }

    /// Makes `next` the present state. `rotated` if it has a new log.
    fn publish(&mut self, mut next: Manifest, mut obsolete: Vec<String>, rotated: bool) -> Result<()> {
        next.version += 1;
        if !commit(&self.dir, &next)? {
            return Err(Error::Fenced);
        }
        self.manifest = next;
        if rotated {
            self.delta.clear();
        }
        self.check_owner()?;
        *self.status.at.lock().unwrap() = (self.manifest.log.clone().unwrap_or_default(), self.log_len);
        self.status.version.store(self.manifest.version, Ordering::SeqCst);
        crash_point("committed-before-cleanup");
        self.unused.append(&mut obsolete);
        let held = if rotated { self.follow_trail() } else { self.held_logs() };
        self.look = Some(Instant::now());
        self.clear(&held);
        if let Some(old) = self.manifest.version.checked_sub(8) {
            let _ = fs::remove_file(self.dir.join(manifest_name(old)));
        }
        Ok(())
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
                ("tmp", _) => self.is_old_draft(&name),
                _ => false,
            };
            if stale {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }

    /// Whether the draft of a manifest was left behind. Nobody can publish it any more once its
    /// version is taken. Later owners have higher ones, and still need theirs. A draft that was
    /// cut off does not say its version, but nobody needs a day to write one.
    fn is_old_draft(&self, name: &str) -> bool {
        let path = self.dir.join(name);
        let read = || {
            let checked: Checked = serde_json::from_slice(&fs::read(&path).ok()?).ok()?;
            let whole = crc32fast::hash(checked.manifest.as_bytes()) == checked.crc;
            serde_json::from_str::<Manifest>(&checked.manifest).ok().filter(|_| whole)
        };
        let age = || fs::metadata(&path).ok()?.modified().ok()?.elapsed().ok();
        match read() {
            Some(draft) => draft.version <= self.manifest.epoch,
            None => age().is_some_and(|age| age > Duration::from_secs(24 * 3600)),
        }
    }

    fn new_name(&mut self, kind: &str) -> String {
        let n = self.next_file;
        self.next_file += 1;
        format!("{kind}-{:020}-{n:010}", self.manifest.epoch)
    }
}

/// Room for merging these segments.
fn cost(sizes: &[u64]) -> u64 {
    sizes.iter().map(|s| s + s / 8).sum()
}

/// Whether merging all segments fits now, but soon not any more. Points that are written again
/// and again would then fill the disk with their old versions, which only that removes. It has
/// to be worth it: something must have been written since the oldest segment was made.
fn is_last_chance(sizes: &[u64], spare: u64, flush: u64) -> bool {
    let [oldest, newer @ ..] = sizes else { return false };
    let all = cost(sizes);
    // Merges take longer with more data, and this has to wait for the one that runs.
    let soon = (5 * flush).max(all / 4);
    newer.iter().sum::<u64>() > oldest / 8 && all <= spare && all + soon > spare
}

/// Index of the first segment to merge, up to the newest one. Merging only newer segments of
/// similar size keeps large old ones from being written again and again.
fn merge_from(sizes: &[u64], most: usize) -> Option<usize> {
    let mut from = sizes.len().checked_sub(1)?;
    let mut size = sizes[from];
    while from > 0 && sizes[from - 1] <= size.saturating_mul(2) {
        from -= 1;
        size += sizes[from];
    }
    if sizes.len() > most.max(1) {
        from = from.min(sizes.len() - 2);
    }
    let few = if sizes.len() > most.max(1) { 2 } else { 4 };
    (sizes.len() - from >= few).then_some(from)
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

/// A segment that comes from another member, in the directory where it is needed. It is removed
/// unless it is adopted.
pub struct Incoming {
    out: Option<SegmentWriter>,
    path: PathBuf,
    name: String,
}

impl Incoming {
    pub(crate) fn new(dir: &Path, epoch: u64) -> Result<Incoming> {
        // Named like others of this owner, so that the next one removes what a crash left behind.
        let name = format!("seg-{epoch:020}-in-{}", new_token()?);
        let out = Some(SegmentWriter::create(dir, &name)?);
        Ok(Incoming { out, path: dir.join(&name), name })
    }

    /// Keys must come in ascending order.
    pub(crate) fn add(&mut self, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
        self.out.as_mut().ok_or_else(gone)?.add(k, Some(v))
    }

    /// Syncs the file. Nothing can be added after that.
    pub(crate) fn finish(&mut self) -> Result<()> {
        self.out.take().ok_or_else(gone)?.finish()
    }

    pub(crate) fn hand_to(mut self, engine: &Engine) -> Result<()> {
        if self.out.is_some() {
            return Err(Error::Io("the contents are not complete".into()));
        }
        engine.adopt(std::mem::take(&mut self.name))
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        if !self.name.is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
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
    /// `many` are read at the same time.
    fn open(dir: &Path, name: &str, many: usize) -> Result<SegmentReader> {
        let file = File::open(dir.join(name)).map_err(|e| unread(name, e))?;
        let left = file.metadata()?.len();
        let ahead = if memory::pressed() || many > 12 { 128 << 10 } else { 1 << 20 };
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
            io::Read::read_exact(&mut self.file, &mut buf).map_err(|e| unread(&self.name, e))?;
            let len = frame::payload_len(&buf).filter(|n| *n as u64 <= rest).ok_or_else(damaged)?;
            buf.resize(frame::HEADER + len, 0);
            io::Read::read_exact(&mut self.file, &mut buf[frame::HEADER..])
                .map_err(|e| unread(&self.name, e))?;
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
    let open = |n: &String| SegmentReader::open(dir, n, segments.len());
    let mut readers = segments.iter().map(open).collect::<Result<Vec<_>>>()?;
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

    /// How long a merge waits before it begins, in ms.
    static PAUSE: AtomicU64 = AtomicU64::new(0);
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

    pub fn pause(stop: &AtomicBool) {
        let end = Instant::now() + Duration::from_millis(PAUSE.load(Ordering::SeqCst));
        while Instant::now() < end && !stop.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn segments(dir: &Path) -> Vec<String> {
        read_manifest(dir, None).unwrap().unwrap().segments
    }

    /// Four segments of the same size, which are merged.
    fn four(e: &Engine, from: u32) {
        for n in from..from + 4 {
            let ops = (0..100u32).map(|k| Op::Put((n * 60 + k).to_be_bytes().into(), n.to_be_bytes().into()));
            e.write(ops.chain([Op::Delete(n.to_be_bytes().into())]).collect()).unwrap();
            e.flush().unwrap();
        }
    }

    fn until(what: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(20);
        while !what() {
            assert!(Instant::now() < end, "takes too long");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn writes_go_on_while_segments_are_merged() {
        let _one = ONE_AT_A_TIME.lock();
        let dir = tempfile::tempdir().unwrap();
        PAUSE.store(1500, Ordering::SeqCst);
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        let start = Instant::now();
        four(&e, 0);
        // The merge waits. Deletions and new values that come meanwhile must win over it.
        e.write(vec![Op::Delete(70u32.to_be_bytes().into()), Op::Put(b"new".into(), b"1".into())]).unwrap();
        e.flush().unwrap();
        e.write(vec![Op::Put(b"log".into(), b"1".into())]).unwrap();
        assert!(start.elapsed() < Duration::from_millis(1400), "a write waited for the merge");
        assert_eq!(segments(dir.path()).len(), 5);
        until(|| segments(dir.path()).len() == 2);
        PAUSE.store(0, Ordering::SeqCst);
        let want = e.take_values();
        drop(e);
        let mut found = Map::new();
        let again = Engine::open_with(dir.path(), Options::default(), &mut |k, v| {
            found.insert(k, v);
            Ok(())
        });
        assert!(again.is_ok() && found == want && !found.contains_key(&70u32.to_be_bytes()[..]));
        assert!(found.contains_key(&b"new"[..]) && found.contains_key(&b"log"[..]));
    }

    #[test]
    fn a_merge_ends_with_the_engine_and_leaves_nothing() {
        let _one = ONE_AT_A_TIME.lock();
        let dir = tempfile::tempdir().unwrap();
        PAUSE.store(60_000, Ordering::SeqCst);
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        four(&e, 0);
        std::thread::sleep(Duration::from_millis(200));
        let start = Instant::now();
        // Everything anew: that needs the room of the merge.
        e.tidy().unwrap();
        assert_eq!(segments(dir.path()).len(), 1);
        four(&e, 9);
        drop(e);
        assert!(start.elapsed() < Duration::from_secs(10));
        PAUSE.store(0, Ordering::SeqCst);
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        until(|| {
            let there =
                fs::read_dir(dir.path()).unwrap().map(|f| f.unwrap().file_name().into_string().unwrap());
            let there: std::collections::BTreeSet<_> = there.filter(|n| n.starts_with("seg-")).collect();
            there == segments(dir.path()).into_iter().collect()
        });
        assert_eq!(e.get(&(9u32 * 60 + 99).to_be_bytes()), Some(10u32.to_be_bytes().into()));
    }

    #[test]
    fn files_go_when_nobody_reads_them_any_more() {
        let _one = ONE_AT_A_TIME.lock();
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        PAUSE.store(500, Ordering::SeqCst);
        four(&e, 0);
        let frozen = e.freeze().unwrap();
        until(|| segments(dir.path()).len() == 1);
        PAUSE.store(0, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(700));
        assert!(frozen.segments.len() == 4 && frozen.segments.iter().all(|s| dir.path().join(s).exists()));
        let names = frozen.segments.clone();
        drop(frozen);
        // Without another write.
        until(|| names.iter().all(|s| !dir.path().join(s).exists()));
    }

    #[test]
    fn a_merge_of_a_replaced_leader_changes_nothing() {
        let _one = ONE_AT_A_TIME.lock();
        let dir = tempfile::tempdir().unwrap();
        PAUSE.store(500, Ordering::SeqCst);
        let old = Engine::open(dir.path(), Options::default()).unwrap();
        four(&old, 0);
        std::thread::sleep(Duration::from_millis(100));
        PAUSE.store(60_000, Ordering::SeqCst);
        let new = Engine::open(dir.path(), Options::default()).unwrap();
        let before = segments(dir.path());
        until(|| old.status().failed());
        assert_eq!(segments(dir.path()), before);
        new.write(vec![Op::Put(b"x".into(), b"1".into())]).unwrap();
        PAUSE.store(0, Ordering::SeqCst);
        assert_eq!(old.write(vec![]).unwrap_err().to_string(), Error::Fenced.to_string());
    }

    #[test]
    fn segments_of_similar_size_are_merged() {
        for (sizes, most, want) in [
            (&[][..], 8, None),
            (&[64, 64, 64], 8, None),
            (&[64, 64, 64, 64], 8, Some(0)),
            (&[900, 64, 64, 64, 64], 8, Some(1)),
            // Old ones that are much larger stay, until there are too many.
            (&[90_000, 9000, 900, 64], 8, None),
            (&[90_000, 9000, 900, 64], 3, Some(2)),
            (&[64, 64], 1, Some(0)),
            (&[64], 0, None),
        ] {
            assert_eq!(merge_from(sizes, most), want, "{sizes:?}");
        }
        // While there is much room, and when it is too late, nothing special happens.
        for (sizes, spare, want) in [
            (&[100, 64][..], 1000, false),
            (&[100, 64], 400, true),
            (&[100, 64], 150, false),
            // Hardly anything is new.
            (&[1000, 64], 1300, false),
            (&[1000, 200], 1500, true),
            (&[1000, 200], 2000, false),
            (&[100], 150, false),
            (&[], 0, false),
        ] {
            assert_eq!(is_last_chance(sizes, spare, 64), want, "{sizes:?} {spare}");
        }
    }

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

    /// A crash while a manifest is published leaves its draft behind. The next owner removes
    /// those that nobody can publish any more, and no others.
    #[test]
    fn drafts_of_earlier_owners_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        e.write(vec![Op::Put(b"k".into(), b"v".into())]).unwrap();
        drop(e);
        let old = read_manifest(dir.path(), None).unwrap().unwrap();
        let draft = |name: &str, m: Manifest| {
            let manifest = serde_json::to_string(&m).unwrap();
            let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
            fs::write(dir.path().join(name), serde_json::to_vec(&checked).unwrap()).unwrap();
        };
        let next = old.version + 1;
        draft("tmp-earlier", Manifest { version: next, ..old.clone() });
        // Somebody who wanted to claim the directory and did not get to it.
        draft("tmp-claim", Manifest { version: next, epoch: next, ..old.clone() });
        // Somebody who claims it after the next owner.
        draft("tmp-later", Manifest { version: next + 1, epoch: next + 1, ..old.clone() });
        for name in ["tmp-cut", "tmp-cut-long-ago"] {
            fs::write(dir.path().join(name), b"{\"crc\":1,\"mani").unwrap();
        }
        let long_ago = SystemTime::now() - Duration::from_secs(25 * 3600);
        let cut = OpenOptions::new().write(true).open(dir.path().join("tmp-cut-long-ago")).unwrap();
        cut.set_modified(long_ago).unwrap();
        let e = Engine::open(dir.path(), Options::default()).unwrap();
        assert_eq!(e.status().epoch, next);
        let there = |name: &str| dir.path().join(name).exists();
        assert!(!there("tmp-earlier") && !there("tmp-claim") && !there("tmp-cut-long-ago"));
        // The second one may just be being written.
        assert!(there("tmp-later") && there("tmp-cut"));
        assert!(!there(&format!("tmp-{}", e.token())));
        assert_eq!(e.take_values().get(b"k".as_slice()), Some(&b"v".to_vec()));
    }

    /// Two want the same version, and the faster one removes the draft of the other before that
    /// one publishes it. It has lost then, which is no failure of the storage.
    #[test]
    fn whoever_loses_its_draft_to_a_faster_owner_tries_the_next_version() {
        let dir = tempfile::tempdir().unwrap();
        let (path, first) = (dir.path().to_path_buf(), Arc::new(Mutex::new(None)));
        let faster = first.clone();
        fsio::tests::stand_still("manifest-before-link", move || {
            let drafts = || {
                let names = fs::read_dir(&path).unwrap().map(|f| f.unwrap().file_name());
                names.filter(|n| n.to_string_lossy().starts_with("tmp-")).count()
            };
            assert_eq!(drafts(), 1);
            *faster.lock().unwrap() = Some(Engine::open(&path, Options::default()).unwrap());
            assert_eq!(drafts(), 0);
        });
        let second = Engine::open(dir.path(), Options::default()).unwrap();
        let first = first.lock().unwrap().take().unwrap();
        assert!(second.status().epoch > first.status().epoch);
        assert!(second.is_owner() && !first.is_owner());
        assert!(matches!(first.write(vec![Op::Put(b"k".into(), b"v".into())]), Err(Error::Fenced)));
    }
}
