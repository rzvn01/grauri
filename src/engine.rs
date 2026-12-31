//! Single-writer storage engine for network file systems.
//!
//! * `manifest-<version>` lists the live segments and the live log. The highest
//!   version wins and a version can be published only once.
//! * `OWNER` holds the claim token of the current writer. It is read back from
//!   the server after every log sync and before the write is acknowledged.
//! * Segments are immutable. Logs are append-only and never reopened for
//!   writing after a restart.
mod manifest;
mod segment;
mod status;
mod writer;

pub use manifest::Manifest;
use manifest::{claim, manifest_name};
pub(crate) use manifest::{commit, new_token, owned_by, read_manifest, write_owner};
pub use segment::Incoming;
use segment::{apply, SegmentWriter};
pub(crate) use segment::{merged, remember, write_segment};
use status::{find_files, unread, watch_files, TRAIL_LOGS};
pub use status::{Logged, Status, Trail};
pub use writer::Writer;
use writer::{ops_size, Checked, Ended};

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

/// Milliseconds since 1970.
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

    /// Starts the thread that writes. `map`: the entries, if they are to be kept in memory.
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

    /// What is known about the writer.
    pub fn status(&self) -> Arc<Status> {
        self.status.clone()
    }

    /// The name under which this instance owns the directory.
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

    /// A moment of all data whose files stay until it is dropped.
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

    /// An entry, if all of them are kept in memory.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.state.read().unwrap().as_ref()?.get(key).cloned()
    }

    /// How many entries are kept in memory.
    pub fn len(&self) -> usize {
        self.state.read().unwrap().as_ref().map_or(0, Map::len)
    }

    /// Whether no entry is kept in memory.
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

/// A merge that failed is tried again after this time.
const AGAIN: Duration = Duration::from_secs(30);

#[cfg(test)]
mod tests;
