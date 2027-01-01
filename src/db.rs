//! Collections on top of the storage engine.
mod cells;
mod follow;
mod indexer;
mod loaded;
mod manage;
mod restore;
mod role;
mod snapshots;
mod update;
mod write;

pub use loaded::payloads_on_disk;
use loaded::{
    change_setting, check_payload_settings, current_name, is_small, parse_config, parts_wanted,
    payload_cache, point_key, versions_of, write_soon,
};
use restore::Restore;
pub use restore::{Moment, Restored, Scratch};
use role::{known, read_front};
use update::check_path;
pub use update::{remove_at, Mode, Own, Selector, Update};
pub use write::{meant_for, Meant};
use write::{Kept, OnTheWay, Room};

use crate::accounts::{self, Accounts, Save};
use crate::backup::{Backup, Holds};
pub use crate::collection::Change;
use crate::collection::{self, Inner, Params};
use crate::engine::{merged, read_manifest, Engine, Error, Frozen, Op, Options, Pending};
use crate::far::{self, Cells, Far, Moving, Placed, Term, HIDDEN};
use crate::filter::Filter;
use crate::follow::Follower;
use crate::frame;
use crate::fsio::crash_point;
use crate::gate::{Entry, Gate, Quiet, Ready};
use crate::group::state::{self, At};
use crate::ha::Ha;
use crate::index::{Field, FieldIndex};
use crate::limits;
use crate::memory;
use crate::parts::{self, part_of, Parts};
use crate::stored;
use crate::types::{check_depth, read_json, ApiError, ApiResult, Point, PointId, Vector};
use crate::wire::{put_text, Wire};
use parking_lot::{Mutex, RwLock, RwLockWriteGuard};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

pub(crate) const ALIASES: &[u8] = b"m/aliases";
pub(crate) const META: &str = "m/collection/";
/// In a cell with parts: whose parts they are, and the highest number of a leader of the front that
/// was seen.
const FRONT: &[u8] = b"m/front";
const POINTS: &[u8] = b"p/";
/// Marks frames of a snapshot, version 1.
const SNAPSHOT: u64 = 0x5653_4e41_5001;
/// Starts a collection in a snapshot of several.
const SECTION: u64 = 0x5653_4e41_5002;
/// Names and aliases, at the start of a snapshot of several.
const CONTENTS: u64 = 0x5653_4e41_5003;

pub struct Collection {
    number: u64,
    /// The settings as the client sent them.
    pub config: RwLock<Value>,
    /// The points, see `parts`. Whoever takes several of these locks takes them at once and in
    /// this order. The locks of the collection come before them.
    /// If they are in other cells (`placed`), a single one is here, without points.
    pub parts: Box<[RwLock<Inner>]>,
    pub placed: Option<Arc<Placed>>,
    /// This collection is one of so many parts of a collection in another cell.
    share: usize,
    /// How often a vector name was added later. Points keep the vectors of names
    /// that were removed, so a name that returns is stored under a new version.
    versions: RwLock<BTreeMap<String, u64>>,
    /// `on_disk` has the present meaning, see `parse_params`.
    pub small: AtomicBool,
    /// The order of the changes. It is closed once the collection is deleted.
    gate: Gate<Durable>,
    operations: AtomicU64,
    /// `Inner::expected` when it was looked at last.
    expected: AtomicUsize,
    pub recall: crate::recall::Counts,
}

/// What such directories are made for.
const SCRATCH: [&str; 3] = ["restore", "check", "upload"];

/// Whether nobody knows after this error if a new entry is stored.
fn is_unsure(e: &ApiError) -> bool {
    matches!(e, ApiError::Storage(Error::Io(_) | Error::Stopped(_) | Error::Fenced))
}

pub struct Db {
    /// None while another instance leads.
    engine: RwLock<Option<Arc<Engine>>>,
    dir: PathBuf,
    checked: Mutex<Room>,
    /// When memory was made free last because there was too little.
    relieved: Mutex<Option<Instant>>,
    /// Settings that need memory are checked and carried out one after the other. Others see
    /// here what the present one needs.
    turn: Mutex<()>,
    promised: AtomicUsize,
    /// Held while somebody looks whether his points fit, and adds them to the next number.
    admitting: Mutex<()>,
    /// Memory for points that were handed over to the log and are not visible yet.
    on_the_way: Arc<AtomicUsize>,
    /// Changes that were begun and are not visible yet.
    changing: Arc<AtomicUsize>,
    /// Something was deleted since the files were last written anew.
    untidy: AtomicBool,
    /// Bytes of points that were written since then, maybe in place of older ones.
    aged: AtomicUsize,
    /// Points of collections whose settings have not arrived: restores in
    /// progress, or interrupted ones.
    early: Mutex<Early>,
    pub ha: Option<Arc<Ha>>,
    pub backup: OnceLock<Arc<Backup>>,
    /// All cells, if collections can be divided over several.
    pub cells: OnceLock<Arc<Cells>>,
    /// See `accept`.
    front: RwLock<Front>,
    naming: Mutex<()>,
    /// Shared by the changes of collections in several cells, from the first message until the last
    /// answer. A backup of all cells takes it alone for a moment, so that none is on its way. It comes
    /// before all other locks.
    pub(crate) hold: RwLock<()>,
    /// How often everything was loaded. Meanwhile, collections seem to be missing.
    pub(crate) loads: AtomicUsize,
    /// Parts in a cell that seem to belong to nothing there, and since when.
    orphans: Mutex<BTreeMap<(usize, String), Instant>>,
    /// Restores that are running, and how many have ended.
    restoring: AtomicUsize,
    restores: AtomicUsize,
    pub snapshots: PathBuf,
    /// Unfinished snapshots of earlier runs are removed once, before this process writes one
    /// itself.
    swept: std::sync::Once,
    /// A snapshot found damage in the files of the data, which the writer has not seen.
    damage: AtomicBool,
    /// In a group: the writer of this member, also while another one leads.
    pub(crate) member: OnceLock<Arc<crate::engine::Status>>,
    cache: PathBuf,
    collections: RwLock<BTreeMap<String, Arc<Collection>>>,
    aliases: RwLock<BTreeMap<String, String>>,
    admin: Mutex<u64>,
    pub accounts: RwLock<Accounts>,
    /// In a group: how far these contents are.
    pub(crate) at: Mutex<At>,
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

/// Appends a frame of a kind to a snapshot.
type PutFrame<'a> = &'a mut dyn FnMut(u64, &[u8]) -> Result<(), Error>;

/// The right to carry out settings that need memory. None if there is no limit.
type Turn<'a> = Option<parking_lot::MutexGuard<'a, ()>>;

/// Points on their way take up memory for a moment only. If they are too much together, a write
/// waits so long before it is refused.
const MOMENT: Duration = Duration::from_secs(5);

/// More is not written without another look at the free room.
const LOOK_AGAIN: u64 = 16 << 20;

/// Changes that are in the log, for each part its own. Their memory counts until they are
/// visible.
struct Durable {
    changes: Vec<Vec<Change>>,
    _memory: OnTheWay,
}

/// What is known about a change before it is worked out.
struct Kind {
    /// The result is the same whatever is stored now.
    plain: bool,
    /// It can need more memory.
    grows: bool,
    /// It may be carried out twice.
    again: bool,
}

/// Searches wait while changes become visible, so not many more points than this at once.
const AT_ONCE: usize = 2000;

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Front {
    /// Different for every installation. Empty if this server has no parts.
    front: String,
    term: Term,
    /// The place of this server in the list of cells. The front itself is 0.
    cell: usize,
}

fn too_long() -> ApiError {
    let seconds = far::move_time().as_secs();
    let m = format!("writes would have to wait for more than {seconds} seconds (GRAURI_MOVE_SECONDS)");
    ApiError::Outside(m)
}

/// A step of a move, if there is time for it before `end`.
fn within<T>(end: Instant, f: impl FnOnce() -> ApiResult<T>) -> ApiResult<T> {
    match end.saturating_duration_since(Instant::now()) {
        Duration::ZERO => Err(too_long()),
        left => limits::run_for(left, f).0,
    }
}

/// A part that belongs to no collection is removed after this time. Tests do not wait so long.
fn grace() -> Duration {
    static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
    let given = GIVEN.get_or_init(|| std::env::var("GRAURI_ORPHAN_SECONDS").ok()?.parse().ok());
    Duration::from_secs(given.unwrap_or(900))
}

/// Asked once a collection is free for a change of its settings, whether it is still wanted.
type Still<'a> = &'a dyn Fn() -> ApiResult<()>;

/// Adds what a question to another cell needs.
type Put<'a> = &'a dyn Fn(&mut Vec<u8>);

/// A change of points in a part waits so long for the collection. Meanwhile it holds up all changes
/// with a higher number.
const SHORTLY: Duration = Duration::from_secs(3);

type Early = BTreeMap<u64, BTreeMap<Vec<u8>, Vec<u8>>>;

fn check_name(name: &str) -> ApiResult<()> {
    if name.is_empty() || name.len() > 255 || name.contains(['/', '\\', '\0']) || [".", ".."].contains(&name)
    {
        return Err(bad(format!("invalid collection name `{name}`")));
    }
    Ok(())
}

/// How long a snapshot waits for another one of the same collection in several cells, or for a
/// change of its settings.
const TURN: Duration = Duration::from_secs(if cfg!(test) { 5 } else { 60 });

/// The answer to a snapshot if its collection was gone before all parts were read.
fn replaced(name: &str) -> ApiError {
    ApiError::NotFound(format!(
        "Not found: Collection `{name}` was deleted or replaced while it was read. Make the snapshot again"
    ))
}

/// The error for a stored entry that cannot be read.
pub(crate) fn damaged(k: &[u8]) -> Error {
    Error::Corrupt(format!("entry {}", String::from_utf8_lossy(k)))
}

/// The number of the collection in the name of a stored entry.
pub(crate) fn number_of(k: &[u8]) -> Result<u64, Error> {
    let raw = k.get(2..10).ok_or_else(|| damaged(k))?;
    Ok(u64::from_be_bytes(raw.try_into().unwrap()))
}

type Names = (BTreeMap<String, Params>, BTreeMap<String, bool>);
/// The index of one payload field in every part, None where there is none.
type Indexes = Vec<Option<(Arc<Field>, FieldIndex)>>;

/// The cache is emptied at every start, so it must not be a place where data is.
fn check_cache(dir: &Path, cache: &Path) -> Result<(), Error> {
    let real = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let of_data =
        |name: &str| name == "OWNER" || name.starts_with("manifest-") || name.ends_with(".snapshot");
    let mut names = std::fs::read_dir(cache).into_iter().flatten().flatten().map(|f| f.file_name());
    let why = if real(dir) == real(cache) {
        "is the data directory"
    } else if names.any(|n| n.to_str().is_some_and(of_data)) {
        "holds the files of a data directory"
    } else {
        return Ok(());
    };
    Err(Error::Setting(format!(
        "the cache directory {} {why}, and a start removes every file of the cache; set GRAURI_CACHE to a directory of its own",
        cache.display()
    )))
}

impl Db {
    fn new(dir: &Path, ha: Option<Arc<Ha>>, own: &str) -> Result<Arc<Db>, Error> {
        let cache = std::env::var_os("GRAURI_CACHE").map_or_else(|| dir.join("cache"), PathBuf::from);
        Db::with_cache(dir, ha, own, cache)
    }

    fn with_cache(dir: &Path, ha: Option<Arc<Ha>>, own: &str, cache: PathBuf) -> Result<Arc<Db>, Error> {
        // Instances that share the directory must not touch each other's files.
        let cache = if own.is_empty() { cache } else { cache.join(own.replace(['/', ':', '.'], "-")) };
        check_cache(dir, &cache)?;
        // Left behind by the last run.
        for old in std::fs::read_dir(&cache).into_iter().flatten().flatten() {
            let name = old.file_name().to_string_lossy().into_owned();
            let scratch = SCRATCH.iter().any(|s| name.strip_prefix(s).is_some_and(|n| n.starts_with('-')));
            let _ =
                if scratch { std::fs::remove_dir_all(old.path()) } else { std::fs::remove_file(old.path()) };
        }
        Ok(Arc::new(Db {
            engine: RwLock::new(None),
            dir: dir.to_path_buf(),
            checked: Mutex::default(),
            relieved: Mutex::default(),
            turn: Mutex::default(),
            promised: AtomicUsize::new(0),
            admitting: Mutex::default(),
            on_the_way: Arc::default(),
            changing: Arc::default(),
            untidy: AtomicBool::new(true),
            aged: AtomicUsize::new(0),
            early: Mutex::default(),
            ha,
            backup: OnceLock::new(),
            cells: OnceLock::new(),
            front: RwLock::default(),
            naming: Mutex::default(),
            hold: RwLock::default(),
            loads: AtomicUsize::new(0),
            orphans: Mutex::default(),
            restores: AtomicUsize::new(0),
            restoring: AtomicUsize::new(0),
            snapshots: dir.join("snapshots"),
            swept: std::sync::Once::new(),
            damage: AtomicBool::new(false),
            member: OnceLock::new(),
            cache,
            collections: RwLock::default(),
            aliases: RwLock::default(),
            admin: Mutex::new(0),
            accounts: RwLock::default(),
            at: Mutex::default(),
        }))
    }

    /// Opens the directory for this process alone.
    pub fn open(dir: &Path) -> Result<Arc<Db>, Error> {
        crate::fsio::make_folder(dir)?;
        let db = Db::new(dir, None, "")?;
        let engine = db.load_as_leader(false)?;
        db.start_leading(Arc::new(engine))?;
        db.start_indexing()?;
        Ok(db)
    }

    /// Joins the instances that share the directory. Returns when all data is loaded.
    pub fn join(dir: &Path, ha: Arc<Ha>, own: &str) -> Result<Arc<Db>, Error> {
        crate::fsio::make_folder(dir)?;
        let db = Db::new(dir, Some(ha.clone()), own)?;
        let (tx, ready) = std::sync::mpsc::sync_channel(1);
        let shared = db.clone();
        // Without this thread, the instance would answer with old data for ever and never lead.
        // What it left behind is unknown, so another process begins from the files.
        let end = || {
            eprintln!("the thread that decides about the role failed; stopping");
            std::process::exit(5);
        };
        let run = move || crate::ha::or_else(|| ha.run(&shared, tx), end);
        std::thread::Builder::new().name("role".into()).spawn(run)?;
        ready.recv().map_err(|_| Error::Stopped("the role thread ended".into()))?;
        db.start_indexing()?;
        Ok(db)
    }

    /// The data directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Changes accounts: `f` decides from the current state what to store.
    pub fn change_accounts<T>(&self, f: impl FnOnce(&Accounts) -> ApiResult<(T, Save)>) -> ApiResult<T> {
        let _admin = self.admin.lock();
        // Passwords take a while; nobody waits for the lock meanwhile.
        let current = self.accounts.read().clone();
        let (told, save) = f(&current)?;
        let ops = save.iter().map(|(k, v)| {
            let k = format!("{}{k}", accounts::PREFIX).into_bytes();
            match v {
                Some(v) => Op::Put(k, v.clone()),
                None => Op::Delete(k),
            }
        });
        let _kept = self.write(ops.collect())?;
        let mut now = self.accounts.write();
        for (k, v) in &save {
            now.apply(k, v.as_deref());
        }
        Ok(told)
    }

    /// The names of all collections, without parts for other cells.
    pub fn names(&self) -> Vec<String> {
        self.collections.read().keys().filter(|n| !n.starts_with(HIDDEN)).cloned().collect()
    }

    /// Parts of collections of other cells count, and so do collections whose points are in other cells.
    pub fn holds(&self) -> Holds {
        // The list is not locked while a part is waited for.
        let all: Vec<Arc<Collection>> = self.collections.read().values().cloned().collect();
        let full = |c: &Arc<Collection>| c.placed.is_some() || c.parts.iter().any(|p| !p.read().is_empty());
        match all.is_empty() {
            true => Holds::Nothing,
            false if all.iter().any(full) => Holds::Points,
            false => Holds::Collections,
        }
    }

    /// Whether there is a collection, or a part, with this name.
    pub fn has(&self, name: &str) -> bool {
        self.collections.read().contains_key(name)
    }

    /// The number of the newest collection. It grows with each one that is begun.
    pub fn begun(&self) -> u64 {
        *self.admin.lock()
    }

    /// The other names of collections.
    pub fn aliases(&self) -> BTreeMap<String, String> {
        self.aliases.read().clone()
    }

    /// The collection for a request. Its rules for documents, if there are any, apply from now on.
    pub fn get(&self, name: &str) -> ApiResult<Arc<Collection>> {
        let c = self.find(name)?;
        crate::rights::note(self, name, &c)?;
        Ok(c)
    }

    /// Only to compare collections: whoever reads points needs `get`.
    pub fn find(&self, name: &str) -> ApiResult<Arc<Collection>> {
        let real = self.aliases.read().get(name).cloned().unwrap_or_else(|| name.to_string());
        let found = self.collections.read().get(&real).filter(|_| !real.starts_with(HIDDEN)).cloned();
        let c = found
            .ok_or_else(|| ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")))?;
        if let Some(placed) = &c.placed {
            placed.link(self.cells.get())?;
        }
        Ok(c)
    }

    /// A part of a collection of another cell.
    pub fn hidden(&self, name: &str) -> ApiResult<Arc<Collection>> {
        let found = self.collections.read().get(name).filter(|_| name.starts_with(HIDDEN)).cloned();
        found.ok_or_else(|| ApiError::NotFound(format!("Not found: there is no `{name}` in this cell")))
    }
}

#[cfg(test)]
mod tests;
