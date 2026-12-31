//! Collections on top of the storage engine.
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

/// A consistent state of all collections on disk.
pub struct Moment {
    /// Oldest first.
    pub segments: Vec<String>,
    /// Where the log goes on after that; see `Frozen`.
    pub log: (String, u64),
    pub time: u64,
    _frozen: Frozen,
}

pub struct Scratch(PathBuf);

/// What such directories are made for.
const SCRATCH: [&str; 3] = ["restore", "check", "upload"];

impl Scratch {
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A collection that is being filled. It becomes visible when complete.
struct Restore {
    name: String,
    collection: Collection,
    ops: Vec<Op>,
    /// The same if they go to parts in other cells.
    points: Vec<Point>,
    size: usize,
    /// It comes from a backup, so the parts in other cells come from backups as well.
    own: bool,
}

impl Restore {
    /// `raw` is the point in encoded form.
    fn add(&mut self, db: &Db, mut p: Point, raw: Vec<u8>) -> ApiResult<()> {
        self.collection.part(p.id).read().check_point(&p)?;
        check_depth(&p.payload.values().collect::<Vec<_>>())?;
        self.size += raw.len();
        if self.made().is_some() {
            // Here, vectors of unknown names are ignored. A part would refuse them.
            let inner = self.collection.parts[0].read();
            p.vectors.retain(|(name, _)| inner.has_vector_name(name));
            self.points.push(p);
        } else {
            self.ops.push(Op::Put(point_key(self.collection.number, p.id), raw));
            self.collection.part(p.id).write().apply(Change::Put(p));
        }
        if self.ops.len() + self.points.len() >= 1000 || self.size > 4 << 20 {
            self.size = 0;
            if self.made().is_some() {
                return self.send(db);
            }
            // Nobody else knows about the index that this collection will need.
            let more = self.collection.expected();
            drop(db.write_with(std::mem::take(&mut self.ops), Some(more))?);
        }
        Ok(())
    }

    /// The parts in other cells that were made for this.
    fn made(&self) -> Option<&Arc<Placed>> {
        self.collection.placed.as_ref().filter(|_| !self.own)
    }

    /// Gives the points that came together to the parts in other cells.
    fn send(&mut self, db: &Db) -> ApiResult<()> {
        let points = std::mem::take(&mut self.points);
        let Some(placed) = self.made().filter(|_| !points.is_empty()) else { return Ok(()) };
        let mut update = Update::Upsert { points, mode: Mode::Upsert, only: None };
        let own = update.split(placed.count());
        db.tell(placed, far::STORED, |i, q| {
            update.put_for(&own[i], q);
            // Nobody else knows these points, so they can be stored twice.
            true.put(q);
        })
    }

    /// Removes what was already written.
    fn abort(self, db: &Db) {
        if let Some(placed) = self.made() {
            return db.delete_parts(&self.name, placed);
        }
        let gone = self.collection.deletions();
        for part in gone.chunks(10_000) {
            if db.write(part.to_vec()).is_err() {
                return;
            }
        }
    }

    fn finish(mut self, db: &Db) -> ApiResult<()> {
        // A backup of all cells has either everything of a new divided collection or no entry of it.
        let _on = self.made().is_some().then(|| db.hold.read());
        if let Err(e) = self.send(db) {
            self.abort(db);
            return Err(e);
        }
        let ops = std::mem::take(&mut self.ops);
        let written = if ops.is_empty() { Ok(()) } else { db.write(ops).map(drop) };
        if written.is_err() {
            self.abort(db);
            return written;
        }
        let (name, own) = (self.name.clone(), self.own);
        if self.made().is_some() {
            // The parts know their vectors only by the present names.
            self.collection.versions.write().clear();
        }
        let old = match self.show(db) {
            Ok(old) => old,
            Err(failed) => {
                let (e, me) = *failed;
                // If nobody knows whether the entry is stored, the points may be needed.
                if !is_unsure(&e) {
                    me.abort(db);
                }
                return Err(e);
            }
        };
        let Some(old) = old else { return Ok(()) };
        drop(db.write(old.deletions())?);
        // From a backup, both can have the same parts.
        if let Some(parts) = old.placed.as_ref().filter(|_| !own) {
            db.delete_parts(&name, parts);
        }
        Ok(())
    }

    /// Stores the entry, with which everybody finds the collection, and returns the one before it.
    /// After an error, the entry is not visible, and what was restored comes back. No other cell is
    /// asked here: parts in this process need `admin` as well.
    fn show(self, db: &Db) -> Result<Option<Arc<Collection>>, Box<(ApiError, Restore)>> {
        let _admin = db.admin.lock();
        let old = db.collections.read().get(&self.name).cloned();
        {
            let quiet = old.as_ref().map(|o| o.gate.quiet());
            let entry = Op::Put(format!("{META}{}", self.name).into(), self.collection.meta());
            let _kept = match db.write(vec![entry]) {
                Ok(kept) => kept,
                Err(e) => return Err(Box::new((e, self))),
            };
            let Restore { name, collection: c, .. } = self;
            db.collections.write().insert(name, Arc::new(c));
            quiet.iter().for_each(|q| q.close());
        }
        Ok(old)
    }
}

/// Whether nobody knows after this error if a new entry is stored.
fn is_unsure(e: &ApiError) -> bool {
    matches!(e, ApiError::Storage(Error::Io(_) | Error::Stopped(_) | Error::Fenced))
}

/// What a restore has brought back.
#[derive(Debug)]
pub struct Restored {
    pub collections: Vec<String>,
    /// Users and keys of the backup, also if they were left out.
    pub users: usize,
    pub keys: usize,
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
    loads: AtomicUsize,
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

/// The last look at the free room.
#[derive(Default)]
struct Room {
    at: Option<Instant>,
    /// How much there was if it was too little.
    tight: Option<u64>,
    /// So many bytes may be accepted before the next look.
    spare: u64,
}

/// Points on their way take up memory for a moment only. If they are too much together, a write
/// waits so long before it is refused.
const MOMENT: Duration = Duration::from_secs(5);

/// More is not written without another look at the free room.
const LOOK_AGAIN: u64 = 16 << 20;

/// A write that was handed over to the log.
struct Sent {
    pending: Pending,
    kept: Kept,
}

/// To be kept until a write is visible: the engine cannot end before, and the memory counts as
/// used. Otherwise this instance could follow another leader already, and the late change would
/// meet contents that are newer.
#[must_use = "the change has to become visible first"]
struct Kept {
    _engine: Arc<Engine>,
    _change: OnTheWay,
    memory: OnTheWay,
}

struct OnTheWay(Arc<AtomicUsize>, usize);

impl OnTheWay {
    fn new(sum: &Arc<AtomicUsize>, bytes: usize) -> OnTheWay {
        sum.fetch_add(bytes, Ordering::SeqCst);
        OnTheWay(sum.clone(), bytes)
    }
}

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

impl Drop for OnTheWay {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::SeqCst);
    }
}

/// Memory for settings that are being carried out.
struct Claim<'a> {
    promised: &'a AtomicUsize,
    turn: Turn<'a>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.turn.is_some() {
            self.promised.store(0, Ordering::SeqCst);
        }
    }
}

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

/// Everything read from the directory at start.
#[derive(Default)]
struct Contents {
    collections: BTreeMap<String, Arc<Collection>>,
    aliases: BTreeMap<String, String>,
    by_number: BTreeMap<u64, Arc<Collection>>,
    early: Early,
    accounts: Accounts,
    at: At,
    front: Front,
}

fn read_front(raw: &[u8]) -> Result<Front, Error> {
    serde_json::from_slice(raw).map_err(|_| damaged(FRONT))
}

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

pub(crate) fn damaged(k: &[u8]) -> Error {
    Error::Corrupt(format!("entry {}", String::from_utf8_lossy(k)))
}

fn without_accounts(a: &Accounts) -> ApiResult<()> {
    if a.users.is_empty() && a.keys.is_empty() {
        return Ok(());
    }
    let why = "this installation has users or API keys of its own, so those of the backup are not restored";
    Err(ApiError::Conflict(why.into()))
}

pub(crate) fn number_of(k: &[u8]) -> Result<u64, Error> {
    let raw = k.get(2..10).ok_or_else(|| damaged(k))?;
    Ok(u64::from_be_bytes(raw.try_into().unwrap()))
}

/// Whether this version writes entries of this kind. A new kind has to be added here. Versions
/// before it refuse the data from then on.
fn known(k: &[u8]) -> bool {
    let account = |k: &[u8]| accounts::known(&String::from_utf8_lossy(k));
    k.starts_with(POINTS)
        || k.starts_with(META.as_bytes())
        || [state::KEY, FRONT, ALIASES].contains(&k)
        || k.strip_prefix(accounts::PREFIX.as_bytes()).is_some_and(account)
}

impl Contents {
    /// Entries arrive in key order, settings before points.
    fn add(&mut self, cache: &Path, k: Vec<u8>, v: Vec<u8>) -> Result<(), Error> {
        if !known(&k) {
            // Taken for a point of a collection that is gone, it would be deleted.
            return Err(Error::Unknown(String::from_utf8_lossy(&k).into_owned()));
        }
        if k == state::KEY {
            self.at = At::read(&v)?;
        } else if k == FRONT {
            self.front = read_front(&v)?;
        } else if k == ALIASES {
            self.aliases = read_json(&v).ok_or_else(|| damaged(&k))?;
        } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
            let meta: Value = read_json(&v).ok_or_else(|| damaged(&k))?;
            // It may be from a time when dividing was off, so it is not damaged.
            if let Err(ApiError::BadRequest(m)) = parts::number(&meta["config"]) {
                return Err(Error::Unfit(format!("collection `{}`: {m}", String::from_utf8_lossy(name))));
            }
            let c = Arc::new(Collection::new(&meta, cache).map_err(|_| damaged(&k))?);
            self.by_number.insert(c.number, c.clone());
            self.collections.insert(String::from_utf8_lossy(name).into_owned(), c);
        } else if let Some(name) = k.strip_prefix(accounts::PREFIX.as_bytes()) {
            if !self.accounts.apply(&String::from_utf8_lossy(name), Some(&v)) {
                return Err(damaged(&k));
            }
        } else {
            let number = number_of(&k)?;
            match self.by_number.get(&number) {
                Some(c) => c.load(&k, &v)?,
                None => drop(self.early.entry(number).or_default().insert(k, v)),
            }
        }
        Ok(())
    }
}

type Names = (BTreeMap<String, Params>, BTreeMap<String, bool>);
/// The index of one payload field in every part, None where there is none.
type Indexes = Vec<Option<(Arc<Field>, FieldIndex)>>;

fn parse_config(c: &Value, small: bool) -> ApiResult<Names> {
    let mut dense = BTreeMap::new();
    if c["vectors"].get("size").is_some_and(|s| !s.is_object()) {
        dense.insert(String::new(), collection::parse_params(&c["vectors"], c, small)?);
    } else if let Some(named) = c["vectors"].as_object() {
        for (n, v) in named {
            dense.insert(n.clone(), collection::parse_params(v, c, small)?);
        }
    }
    let mut sparse = BTreeMap::new();
    for (n, v) in c["sparse_vectors"].as_object().into_iter().flatten() {
        let idf = match v["modifier"].as_str() {
            None | Some("none") => false,
            Some("idf") => true,
            Some(m) => return Err(bad(format!("sparse modifier `{m}` is not supported"))),
        };
        if dense.contains_key(n) {
            return Err(bad(format!("vector name `{n}` is used twice")));
        }
        sparse.insert(n.clone(), idf);
    }
    if dense.keys().chain(sparse.keys()).any(|n| n.len() > 255) {
        return Err(bad("vector name is too long"));
    }
    Ok((dense, sparse))
}

fn point_key(number: u64, id: PointId) -> Vec<u8> {
    let mut k = POINTS.to_vec();
    k.extend_from_slice(&number.to_be_bytes());
    id.key(&mut k);
    k
}

/// Whether payloads are kept in files. The newer of the two settings comes first.
pub fn payloads_on_disk(config: &Value) -> bool {
    match config["payload"]["memory"].as_str() {
        Some(place) => place == "cold",
        None => config["on_disk_payload"] == json!(true),
    }
}

/// Into how many parts a collection with these settings is divided if there are several cells.
fn parts_wanted(config: &Value) -> Option<u64> {
    Some(config["shard_number"].as_u64().unwrap_or(parts::usual() as u64)).filter(|n| *n > 1)
}

fn payload_cache(config: &Value, cache: &Path) -> Option<PathBuf> {
    payloads_on_disk(config).then(|| cache.to_path_buf())
}

impl Collection {
    fn new(meta: &Value, cache: &Path) -> ApiResult<Collection> {
        let (mut dense, sparse) = parse_config(&meta["config"], is_small(meta))?;
        dense.values_mut().for_each(|p| p.cache = cache.to_path_buf());
        let placed = Placed::read(&meta["placed"]).map(Arc::new);
        let share = meta["share"].as_u64().unwrap_or(0) as usize;
        let alone = placed.is_some() || share > 0;
        let number = if alone { 1 } else { parts::number(&meta["config"])? };
        let part = |_| {
            let mut inner = Inner::new(&dense, &sparse).part(number.max(share));
            inner.keep_payloads(payload_cache(&meta["config"], cache));
            for (k, v) in meta["schema"].as_object().into_iter().flatten() {
                inner.set_schema(k, Some(Field::new(v)?));
            }
            Ok(RwLock::new(inner))
        };
        let parts: ApiResult<Box<[_]>> = (0..number).map(part).collect();
        Ok(Collection {
            number: meta["number"].as_u64().ok_or_else(|| bad("collection has no number"))?,
            config: RwLock::new(meta["config"].clone()),
            versions: RwLock::new(versions_of(meta)),
            small: AtomicBool::new(is_small(meta)),
            parts: parts?,
            placed,
            share,
            gate: Gate::default(),
            operations: AtomicU64::new(0),
            expected: AtomicUsize::new(0),
            recall: Default::default(),
        })
    }

    /// All parts for one request that reads, wherever they are.
    pub fn read(&self) -> Parts<'_> {
        let link = self.placed.as_ref().and_then(|p| Some((p, p.link(None).ok()?)));
        let Some((placed, cells)) = link else { return self.held() };
        let rules = crate::rights::sent(&self.parts[0].read());
        Parts::far(&self.parts[0], Far::all(cells, placed, rules))
    }

    /// The parts in this process.
    pub fn held(&self) -> Parts<'_> {
        Parts::new(&self.parts)
    }

    /// Into how many parts it is divided.
    pub fn divided(&self) -> usize {
        self.placed.as_ref().map_or(self.parts.len(), |p| p.count())
    }

    /// All parts for a change that has to become visible at once.
    fn write(&self) -> Vec<RwLockWriteGuard<'_, Inner>> {
        self.parts.iter().map(|p| p.write()).collect()
    }

    fn part(&self, id: PointId) -> &RwLock<Inner> {
        &self.parts[part_of(id, self.parts.len())]
    }

    /// Names a part in files. Undivided collections have only their number, as always.
    fn owner(&self, part: usize) -> String {
        match self.parts.len() {
            1 => self.number.to_string(),
            all => format!("{}-{part}of{all}", self.number),
        }
    }

    /// Takes over a point from the files.
    fn load(&self, k: &[u8], v: &[u8]) -> Result<(), Error> {
        let p = self.point_of(k, v)?;
        self.part(p.id).write().apply(Change::Put(p));
        Ok(())
    }

    /// Makes the changes of one batch visible, for each part its own. Everybody who reads sees
    /// all of them or none: no lock is released before the last one is taken.
    fn apply(&self, changes: Vec<Vec<Change>>) {
        let own = self.parts.iter().zip(changes).filter(|(_, c)| !c.is_empty());
        let mut held: Vec<_> = own.map(|(p, c)| (p.write(), c)).collect();
        for (inner, changes) in &mut held {
            std::mem::take(changes).into_iter().for_each(|x| inner.apply(x));
        }
    }

    /// The same for durable changes that follow each other. While this waits for the locks behind
    /// a long search, more of them can get ready, so it looks what there is after that.
    fn show(&self, ready: &mut Ready<Durable>) {
        let (mut held, mut points) = (self.write(), 0);
        while points < AT_ONCE {
            let Some(one) = ready.next() else { return };
            for (inner, changes) in held.iter_mut().zip(one.changes) {
                points += changes.len();
                changes.into_iter().for_each(|x| inner.apply(x));
            }
        }
    }

    /// What removes all points from the files.
    fn deletions(&self) -> Vec<Op> {
        let mut out = Vec::new();
        for part in &self.parts {
            let inner = part.read();
            out.extend(inner.scan(None, None).map(|s| Op::Delete(point_key(self.number, inner.id(s)))));
        }
        out
    }

    /// Puts an index in the place of another one, for each part its own.
    fn put_schema(&self, field: &str, new: Indexes) -> Indexes {
        self.write().iter_mut().zip(new).map(|(inner, new)| inner.put_schema(field, new)).collect()
    }

    /// The settings of all payload indexes.
    fn specs(&self) -> Value {
        let inner = self.parts[0].read();
        Value::Object(inner.schema().iter().map(|(k, f)| (k.clone(), f.spec.clone())).collect())
    }

    fn meta(&self) -> Vec<u8> {
        self.meta_in(&self.placed.as_ref().map_or(Vec::new(), |p| p.cells()))
    }

    /// The same with its parts in these cells.
    fn meta_in(&self, cells: &[usize]) -> Vec<u8> {
        let mut out = json!({"number": self.number, "config": *self.config.read(), "schema": self.specs()});
        let versions = self.versions.read();
        if !versions.is_empty() {
            out["versions"] = json!(*versions);
        }
        if self.small.load(Ordering::Relaxed) {
            out["small"] = json!(true);
        }
        if let Some(placed) = &self.placed {
            out["placed"] = placed.json(cells);
        }
        if self.share > 0 {
            out["share"] = json!(self.share);
        }
        serde_json::to_vec(&out).unwrap()
    }

    /// Drops the room of deleted points if that is worth it. Changes have to wait. In the
    /// `background`, searches come first. Unless memory is `short`, the background does what
    /// takes long, once the search indexes are ready for it.
    fn compact(&self, short: bool, background: bool) {
        for part in &self.parts {
            // Two statements: the first one ends the time with the lock for readers.
            let plan = {
                let inner = part.read();
                let wait = if background { inner.needs_mending() } else { inner.leaves_later() };
                if wait && !short {
                    continue;
                }
                inner.plan(short)
            };
            if let Some(plan) = plan {
                let mut inner = if background { write_soon(part) } else { part.write() };
                let old = inner.leave_out(plan);
                drop(inner);
                drop(old);
                memory::freed();
            }
        }
    }

    /// Whether deleted points of a part can leave now.
    fn can_leave(&self) -> bool {
        self.parts.iter().any(|p| p.read().can_leave())
    }

    /// Whether payload indexes of a part are worth building again.
    fn outdated(&self) -> bool {
        self.parts.iter().any(|p| p.read().outdated())
    }

    /// Memory that will be needed for what is not done yet. Never waits for a change.
    fn expected(&self) -> usize {
        let all: Option<Vec<_>> = self.parts.iter().map(|p| p.try_read()).collect();
        if let Some(all) = all {
            self.expected.store(all.iter().map(|p| p.expected()).sum(), Ordering::SeqCst);
        }
        self.expected.load(Ordering::SeqCst)
    }

    /// A stored point, without vectors of names that were removed.
    fn point_of(&self, k: &[u8], v: &[u8]) -> Result<Point, Error> {
        let p = PointId::from_key(&k[10..]).and_then(|id| Point::decode(id, v));
        let mut p = p.ok_or_else(|| damaged(k))?;
        self.current(&mut p);
        Ok(p)
    }

    fn current(&self, p: &mut Point) {
        let versions = self.versions.read();
        if versions.is_empty() {
            return;
        }
        p.vectors.retain_mut(|(stored, _)| {
            let name = current_name(&versions, stored).map(String::from);
            name.map(|n| *stored = n).is_some()
        });
    }

    fn encode(&self, p: &Point) -> Vec<u8> {
        let versions = self.versions.read();
        p.encode_as(&|name| match versions.get(name) {
            Some(v) => format!("{name}\0{v}").into(),
            None => name.into(),
        })
    }
}

/// For work in the background. While somebody waits for this lock behind a long search,
/// all new searches wait too, so this only waits for moments.
fn write_soon(part: &RwLock<Inner>) -> RwLockWriteGuard<'_, Inner> {
    // New searches wait behind each try, and go on for as long after it. The tries get longer,
    // as some short searches may always run, and changes wait for this work.
    let mut patience = Duration::from_millis(5);
    loop {
        if let Some(inner) = part.try_write_for(patience) {
            return inner;
        }
        std::thread::sleep(patience);
        patience = (patience * 2).min(Duration::from_millis(100));
    }
}

fn check_payload_settings(v: &Value) -> ApiResult<()> {
    if !v["on_disk_payload"].is_null() && !v["on_disk_payload"].is_boolean() {
        return Err(bad("`on_disk_payload` must be true or false"));
    }
    let place = &v["payload"]["memory"];
    if !place.is_null() && !["cold", "cached"].contains(&place.as_str().unwrap_or_default()) {
        return Err(bad("`memory` of the payload must be `cold` or `cached`"));
    }
    Ok(())
}

/// Index settings are merged, others replaced.
fn change_setting(config: &mut Value, key: &str, new: &Value) {
    match (key, config[key].as_object_mut(), new) {
        ("hnsw_config" | "metadata", Some(have), Value::Object(new)) => {
            have.extend(new.clone().into_iter().filter(|(_, v)| !v.is_null()))
        }
        ("quantization_config", _, Value::String(s)) if s == "Disabled" => config[key] = Value::Null,
        _ => config[key] = new.clone(),
    }
}

/// The name under which a vector was stored, or None if that name was removed since.
fn current_name<'a>(versions: &BTreeMap<String, u64>, stored: &'a str) -> Option<&'a str> {
    let (name, version) = match stored.split_once('\0') {
        Some((name, v)) => (name, v.parse().unwrap_or(0)),
        None => (stored, 0),
    };
    (versions.get(name).copied().unwrap_or(0) == version).then_some(name)
}

fn is_small(meta: &Value) -> bool {
    meta["small"] == json!(true)
}

fn versions_of(meta: &Value) -> BTreeMap<String, u64> {
    let all = meta["versions"].as_object().into_iter().flatten();
    all.filter_map(|(k, v)| Some((k.clone(), v.as_u64()?))).collect()
}

pub enum Selector {
    Ids(Vec<PointId>),
    Filter(Filter),
}

impl Selector {
    pub fn parse(v: &Value) -> ApiResult<Selector> {
        if let Some(f) = Filter::parse(v.get("filter"))? {
            return Ok(Selector::Filter(f));
        }
        let ids = v["points"].as_array().ok_or_else(|| bad("`points` or `filter` is required"))?;
        Ok(Selector::Ids(ids.iter().map(PointId::parse).collect::<ApiResult<_>>()?))
    }

    /// `ids` are those of the list that belong to this part.
    fn slots(&self, ids: &[PointId], inner: &Inner) -> Vec<u32> {
        match self {
            Selector::Ids(_) => {
                let mut seen = HashSet::new();
                ids.iter().filter_map(|i| inner.slot(*i)).filter(|s| seen.insert(*s)).collect()
            }
            Selector::Filter(f) => inner.scan(None, Some(&[f])).collect(),
        }
    }
}

#[derive(PartialEq)]
pub enum Mode {
    Upsert,
    InsertOnly,
    UpdateOnly,
}

pub enum Update {
    Upsert { points: Vec<Point>, mode: Mode, only: Option<Filter> },
    Delete(Selector),
    SetPayload { payload: Map<String, Value>, at: Option<String>, replace: bool, to: Selector },
    DeletePayload(Vec<String>, Selector),
    ClearPayload(Selector),
    SetVectors(Vec<(PointId, Vec<(String, Vector)>)>, Option<Filter>),
    DeleteVectors(Vec<String>, Selector),
}

fn merge(into: &mut Map<String, Value>, from: &Map<String, Value>) {
    for (k, v) in from {
        into.insert(k.clone(), v.clone());
    }
}

/// Paths into a payload come from the client.
fn check_path(path: &str) -> ApiResult<()> {
    if path.len() > 4096 || path.split('.').count() > 64 {
        return Err(bad("a payload key may have at most 64 parts"));
    }
    Ok(())
}

fn set_at(root: &mut Map<String, Value>, path: &str, from: &Map<String, Value>) {
    let mut now = root;
    for part in path.split('.') {
        let next = now.entry(part).or_insert_with(|| json!({}));
        if !next.is_object() {
            *next = json!({});
        }
        now = next.as_object_mut().unwrap();
    }
    merge(now, from);
}

/// These lists are gone through for every point while other changes wait.
fn few(names: usize) -> ApiResult<()> {
    if names > 10_000 {
        return Err(bad("at most 10,000 names in one request"));
    }
    Ok(())
}

pub fn remove_at(root: &mut Map<String, Value>, path: &str) {
    if check_path(path).is_err() {
        return;
    }
    if root.remove(path).is_some() {
        return;
    }
    if let Some((head, rest)) = path.split_once('.') {
        match root.get_mut(head.trim_end_matches("[]")) {
            Some(Value::Object(o)) => remove_at(o, rest),
            Some(Value::Array(a)) if head.ends_with("[]") => {
                a.iter_mut().filter_map(Value::as_object_mut).for_each(|o| remove_at(o, rest))
            }
            _ => {}
        }
    }
}

/// The points of an update that belong to one part.
#[derive(Default)]
pub struct Own {
    points: Vec<Point>,
    ids: Vec<PointId>,
    vectors: Vec<(PointId, Vec<(String, Vector)>)>,
    /// Where the points were in the request, if there are several parts.
    at: Vec<usize>,
}

impl Own {
    fn is_empty(&self) -> bool {
        self.points.is_empty() && self.ids.is_empty() && self.vectors.is_empty()
    }
}

/// Updates for parts in other cells.
impl Update {
    /// Finds the mistakes that do not depend on what is stored.
    fn check(&self, inner: &Inner) -> ApiResult<()> {
        let fits = |vectors: &[(String, Vector)]| inner.prepare(&mut vectors.to_vec());
        let flat = |p: &Map<String, Value>| check_depth(&p.values().collect::<Vec<_>>());
        match self {
            Update::Upsert { points, .. } => {
                points.iter().try_for_each(|p| fits(&p.vectors))?;
                points.iter().try_for_each(|p| flat(&p.payload))
            }
            Update::SetVectors(list, _) => list.iter().try_for_each(|(_, v)| fits(v)),
            Update::SetPayload { payload, at, .. } => {
                at.as_deref().map_or(Ok(()), check_path)?;
                flat(payload)
            }
            Update::DeletePayload(keys, _) => few(keys.len()),
            Update::DeleteVectors(names, _) => {
                few(names.len())?;
                match names.iter().find(|n| !inner.has_vector_name(n)) {
                    Some(n) => Err(bad(format!("Wrong input: Not existing vector name error: {n}"))),
                    None => Ok(()),
                }
            }
            Update::Delete(_) | Update::ClearPayload(_) => Ok(()),
        }
    }

    /// Whether it names its points, instead of choosing them by a filter.
    fn names_points(&self) -> bool {
        match self {
            Update::Upsert { .. } | Update::SetVectors(..) => true,
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => matches!(to, Selector::Ids(_)),
        }
    }

    /// The update for one part, with the points that are its own.
    fn put_for(&self, own: &Own, out: &mut Vec<u8>) {
        let filter = |f: &Option<Filter>, out: &mut Vec<u8>| f.as_ref().map(|f| f.sent().clone()).put(out);
        let select = |to: &Selector, out: &mut Vec<u8>| match to {
            Selector::Ids(_) => {
                false.put(out);
                own.ids.put(out);
            }
            Selector::Filter(f) => {
                true.put(out);
                f.sent().put(out);
            }
        };
        match self {
            Update::Upsert { mode, only, .. } => {
                let mode = match mode {
                    Mode::Upsert => 0u8,
                    Mode::InsertOnly => 1,
                    Mode::UpdateOnly => 2,
                };
                (0u8, mode).put(out);
                own.points.len().put(out);
                own.points.iter().for_each(|p| p.put(out));
                filter(only, out);
            }
            Update::Delete(to) => {
                1u8.put(out);
                select(to, out);
            }
            Update::SetPayload { payload, at, replace, to } => {
                2u8.put(out);
                payload.put(out);
                at.put(out);
                replace.put(out);
                select(to, out);
            }
            Update::DeletePayload(keys, to) => {
                3u8.put(out);
                keys.put(out);
                select(to, out);
            }
            Update::ClearPayload(to) => {
                4u8.put(out);
                select(to, out);
            }
            Update::SetVectors(_, only) => {
                5u8.put(out);
                own.vectors.put(out);
                filter(only, out);
            }
            Update::DeleteVectors(names, to) => {
                6u8.put(out);
                names.put(out);
                select(to, out);
            }
        }
    }

    pub fn read(b: &mut &[u8]) -> Option<Update> {
        let parse = |v: &Value| Filter::parse(Some(v)).ok()?;
        let filter = |b: &mut &[u8]| match Option::<Value>::read(b)? {
            None => Some(None),
            Some(v) => parse(&v).map(Some),
        };
        let select = |b: &mut &[u8]| match bool::read(b)? {
            false => Some(Selector::Ids(Vec::read(b)?)),
            true => parse(&Value::read(b)?).map(Selector::Filter),
        };
        Some(match u8::read(b)? {
            0 => {
                let mode = match u8::read(b)? {
                    0 => Mode::Upsert,
                    1 => Mode::InsertOnly,
                    2 => Mode::UpdateOnly,
                    _ => return None,
                };
                Update::Upsert { points: Vec::read(b)?, mode, only: filter(b)? }
            }
            1 => Update::Delete(select(b)?),
            2 => {
                let (payload, at, replace) = Wire::read(b)?;
                Update::SetPayload { payload, at, replace, to: select(b)? }
            }
            3 => Update::DeletePayload(Vec::read(b)?, select(b)?),
            4 => Update::ClearPayload(select(b)?),
            5 => Update::SetVectors(Vec::read(b)?, filter(b)?),
            6 => Update::DeleteVectors(Vec::read(b)?, select(b)?),
            _ => return None,
        })
    }
}

impl Update {
    /// Whether the result is the same whatever is stored now.
    fn is_plain(&self) -> bool {
        matches!(self, Update::Upsert { mode: Mode::Upsert, only: None, .. })
    }

    /// Whether it may be carried out a second time, if nobody knows whether the first time was
    /// stored. Others can have changed the points in between, but the result has to be one that
    /// is possible if it was carried out once, before or after them.
    ///
    /// That holds if the request names its points: the second time does the same to them. With a
    /// filter, the first time can change which points pass, so the two times together can change
    /// points that no single one would have changed.
    pub fn repeats(&self) -> bool {
        match self {
            Update::Upsert { only, .. } | Update::SetVectors(_, only) => only.is_none(),
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => matches!(to, Selector::Ids(_)),
        }
    }

    /// The same for several that belong together. If one of them depends on what is stored, it
    /// would find what the later ones have left behind.
    pub fn all_repeat(all: &[Update]) -> bool {
        match all {
            [one] => one.repeats(),
            _ => all.iter().all(|u| u.is_plain() || matches!(u, Update::Delete(Selector::Ids(_)))),
        }
    }

    /// Takes the points out of the update and gives them to their parts. What is left says what
    /// to do with them.
    pub fn split(&mut self, parts: usize) -> Vec<Own> {
        fn share<T>(
            list: &mut Vec<T>,
            id: impl Fn(&T) -> PointId,
            put: impl Fn(&mut Own, Vec<T>),
            out: &mut [Own],
        ) {
            let list = std::mem::take(list);
            if let [one] = out {
                return put(one, list);
            }
            let mut lists: Vec<Vec<T>> = out.iter().map(|_| Vec::new()).collect();
            for (i, x) in list.into_iter().enumerate() {
                let part = part_of(id(&x), out.len());
                out[part].at.push(i);
                lists[part].push(x);
            }
            out.iter_mut().zip(lists).for_each(|(own, list)| put(own, list));
        }
        let mut out: Vec<Own> = (0..parts).map(|_| Own::default()).collect();
        match self {
            Update::Upsert { points, .. } => share(points, |p| p.id, |own, l| own.points = l, &mut out),
            Update::SetVectors(list, _) => share(list, |p| p.0, |own, l| own.vectors = l, &mut out),
            Update::Delete(to)
            | Update::SetPayload { to, .. }
            | Update::DeletePayload(_, to)
            | Update::ClearPayload(to)
            | Update::DeleteVectors(_, to) => {
                if let Selector::Ids(ids) = to {
                    share(ids, |id| *id, |own, l| own.ids = l, &mut out);
                }
            }
        }
        out
    }

    /// What this means for the points of one part. An error comes with the place of its point in
    /// the request.
    pub fn changes(&self, own: Own, inner: &Inner) -> Result<Vec<Change>, (usize, ApiError)> {
        let Own { points, ids, vectors, at } = own;
        let place = |i: usize| at.get(i).copied().unwrap_or(i);
        match self {
            Update::Upsert { mode, only, .. } => {
                let mut points = points;
                for (i, p) in points.iter_mut().enumerate() {
                    inner.prepare(&mut p.vectors).map_err(|e| (place(i), e))?;
                }
                let only = only.as_ref().map(|f| vec![f]);
                points.retain(|p| match inner.slot(p.id) {
                    Some(s) => *mode != Mode::InsertOnly && inner.matches(s, only.as_deref()),
                    None => *mode != Mode::UpdateOnly,
                });
                Ok(points.into_iter().map(Change::Put).collect())
            }
            Update::SetVectors(_, only) => {
                let only = only.as_ref().map(|f| vec![f]);
                let mut points: BTreeMap<PointId, Point> = BTreeMap::new();
                for (i, (id, mut vectors)) in vectors.into_iter().enumerate() {
                    inner.prepare(&mut vectors).map_err(|e| (place(i), e))?;
                    let slot = inner.slot(id).ok_or_else(|| {
                        let m = format!("Not found: No point with id {} found", id.json());
                        (place(i), ApiError::NotFound(m))
                    })?;
                    if !inner.matches(slot, only.as_deref()) {
                        continue;
                    }
                    let p = points.entry(id).or_insert_with(|| inner.point(slot));
                    for (n, v) in vectors {
                        p.vectors.retain(|(have, _)| *have != n);
                        p.vectors.push((n, v));
                    }
                }
                Ok(points.into_values().map(Change::Put).collect())
            }
            // Mistakes in these are the same for all parts.
            _ => self.edits(&ids, inner).map_err(|e| (0, e)),
        }
    }

    fn edits(&self, ids: &[PointId], inner: &Inner) -> ApiResult<Vec<Change>> {
        let edit = |to: &Selector, f: &dyn Fn(&mut Point)| {
            let edited = to.slots(ids, inner).into_iter().map(|s| {
                let mut p = inner.point(s);
                f(&mut p);
                Change::Payload(p)
            });
            Ok(edited.collect())
        };
        match self {
            Update::Upsert { .. } | Update::SetVectors(..) => Ok(Vec::new()),
            Update::Delete(sel) => {
                Ok(sel.slots(ids, inner).into_iter().map(|s| Change::Delete(inner.id(s))).collect())
            }
            Update::SetPayload { at: Some(path), .. } if check_path(path).is_err() => {
                check_path(path).map(|()| Vec::new())
            }
            Update::SetPayload { payload, at, replace, to } => edit(to, &|p| match at {
                _ if *replace => p.payload = payload.clone(),
                Some(path) => set_at(&mut p.payload, path, payload),
                None => merge(&mut p.payload, payload),
            }),
            Update::DeletePayload(keys, to) => {
                few(keys.len())?;
                edit(to, &|p| keys.iter().for_each(|k| remove_at(&mut p.payload, k)))
            }
            Update::ClearPayload(to) => edit(to, &|p| p.payload.clear()),
            Update::DeleteVectors(names, to) => {
                few(names.len())?;
                if let Some(n) = names.iter().find(|n| !inner.has_vector_name(n)) {
                    return Err(bad(format!("Wrong input: Not existing vector name error: {n}")));
                }
                let edited = to.slots(ids, inner).into_iter().map(|s| {
                    let mut p = inner.point(s);
                    p.vectors.retain(|(n, _)| !names.contains(n));
                    Change::Put(p)
                });
                Ok(edited.collect())
            }
        }
    }
}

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

    fn start_indexing(self: &Arc<Db>) -> Result<(), Error> {
        let weak = Arc::downgrade(self);
        std::thread::Builder::new().name("indexer".into()).spawn(move || {
            // One damaged collection must not stop the index of all others.
            let run = || index_loop(weak.clone());
            while std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).is_err() {
                eprintln!("the indexer failed; starting it again");
                std::thread::sleep(Duration::from_secs(5));
            }
        })?;
        Ok(())
    }

    /// Opens the directory for this process alone.
    pub fn open(dir: &Path) -> Result<Arc<Db>, Error> {
        std::fs::create_dir_all(dir)?;
        let db = Db::new(dir, None, "")?;
        let engine = db.load_as_leader(false)?;
        db.start_leading(Arc::new(engine))?;
        db.start_indexing()?;
        Ok(db)
    }

    /// Joins the instances that share the directory. Returns when all data is loaded.
    pub fn join(dir: &Path, ha: Arc<Ha>, own: &str) -> Result<Arc<Db>, Error> {
        std::fs::create_dir_all(dir)?;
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

    /// Whether this instance writes at all, without asking the storage.
    fn leads_now(&self) -> bool {
        self.engine.read().is_some()
    }

    /// In a group, nobody else uses this directory.
    fn is_alone_here(&self) -> bool {
        self.ha.as_ref().is_some_and(|h| h.group().is_some())
    }

    /// Whether files beside those of the engine may be changed here.
    fn owns_files(&self) -> bool {
        self.is_alone_here() || self.leads_now() && self.still_leads()
    }

    pub fn still_leads(&self) -> bool {
        self.engine.read().clone().is_some_and(|e| !e.status().failed() && e.is_owner())
    }

    pub(crate) fn status(&self) -> Option<Arc<crate::engine::Status>> {
        self.engine.read().as_ref().map(|e| e.status())
    }

    /// How long ago the writer of this process failed. None while it works, and once an instance
    /// with standbys has reacted to the failure.
    pub fn writes_stopped(&self) -> Option<Duration> {
        self.status().or_else(|| self.member.get().cloned())?.failed_for()
    }

    /// Whether a file of the data turned out damaged, missing or unreadable while this process ran.
    pub fn found_damage(&self) -> bool {
        self.damage.load(Ordering::SeqCst) || self.status().is_some_and(|s| s.found_damage())
    }

    /// Notes damage that a snapshot found. A start would fail on it as well.
    fn note_damage(&self, e: &Error) {
        if self.ha.is_none() && matches!(e, Error::Corrupt(_)) && !self.damage.swap(true, Ordering::SeqCst) {
            eprintln!("{e}. {}", crate::engine::AFTER_DAMAGE);
        }
    }

    /// Whether only a restart brings the writes back: a single instance whose writer failed
    /// longer ago than `patience`. With standbys or a group the instance reacts by itself. Unless
    /// a start would find everything, the contents in memory would be lost.
    pub fn needs_restart(&self, patience: Duration) -> bool {
        self.ha.is_none()
            && !self.found_damage()
            && self.writes_stopped().is_some_and(|t| t > patience)
            && self.status().is_some_and(|s| s.can_start())
    }

    /// What a client is told to do after a write failed for a reason that stays.
    pub fn what_now(&self) -> &'static str {
        match &self.ha {
            Some(_) => "It is unknown whether the request was carried out",
            None if self.found_damage() => crate::engine::AFTER_DAMAGE,
            None => "Reads still work; restart after fixing the storage",
        }
    }

    /// Holds the logs back from now on if they go to the backup storage.
    pub fn record(&self) -> Result<(), Error> {
        let engine = self.engine.read().clone();
        match (engine, self.backup.get()) {
            (Some(e), Some(b)) if b.copies_logs() => e.record(),
            _ => Ok(()),
        }
    }

    /// Everything up to this moment, for a backup.
    pub fn freeze(&self) -> ApiResult<Moment> {
        self.freeze_within(None)
    }

    /// With a time, it gives up after that.
    pub(crate) fn freeze_within(&self, time: Option<Duration>) -> ApiResult<Moment> {
        let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
        let frozen = time.map_or_else(|| engine.freeze(), |t| engine.freeze_within(t))?;
        let (segments, log, time) = (frozen.segments.clone(), frozen.log.clone(), frozen.time);
        Ok(Moment { segments, log, time, _frozen: frozen })
    }

    /// An empty directory that is removed after use.
    pub fn scratch(&self, what: &str) -> ApiResult<Scratch> {
        debug_assert!(SCRATCH.contains(&what), "it would stay after a crash");
        let dir = self.cache.join(format!("{what}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).map_err(Error::from)?;
        Ok(Scratch(dir))
    }

    /// For work of many writes. The relay sends a request again if its write was refused, but here
    /// others may have changed what the first writes made, and would lose that.
    fn once<T>(&self, work: impl FnOnce() -> ApiResult<T>) -> ApiResult<T> {
        if !self.leads_now() {
            return Err(ApiError::Standby);
        }
        struct Ends<'a>(&'a Db);
        impl Drop for Ends<'_> {
            fn drop(&mut self) {
                self.0.restores.fetch_add(1, Ordering::SeqCst);
                self.0.restoring.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.restoring.fetch_add(1, Ordering::SeqCst);
        let _ends = Ends(self);
        work().map_err(|e| match e {
            ApiError::Standby | ApiError::Storage(Error::Fenced | Error::Stopped(_)) if self.ha.is_some() => {
                let why =
                    "the leader changed. Collections that are complete stay; look which ones are missing";
                ApiError::Storage(Error::Io(why.into()))
            }
            e => e,
        })
    }

    /// Reads collections from the segments of a backup. With `to`, the one
    /// collection gets a new name. With `people`, users and API keys come back as well.
    pub fn restore(
        &self,
        dir: &Path,
        files: &[String],
        only: Option<&str>,
        to: Option<&str>,
        replace: bool,
        people: bool,
    ) -> ApiResult<Restored> {
        self.once(|| self.restore_all(dir, files, only, to, replace, people))
    }

    /// Users and keys of a backup come only into an installation that has none of its own.
    /// Beside others, they would bring back passwords and keys that were changed or deleted.
    pub fn takes_accounts(&self) -> ApiResult<()> {
        without_accounts(&self.accounts.read())
    }

    fn restore_all(
        &self,
        dir: &Path,
        files: &[String],
        only: Option<&str>,
        to: Option<&str>,
        replace: bool,
        people: bool,
    ) -> ApiResult<Restored> {
        if people {
            self.takes_accounts()?;
        }
        // First pass: names, settings, aliases and accounts.
        let (mut found, mut aliases) = (BTreeMap::new(), BTreeMap::new());
        let (mut known, mut users, mut keys): (Save, usize, usize) = (Vec::new(), 0, 0);
        merged(dir, files, &Default::default(), &mut |k, v| {
            let Some(v) = v else { return Ok(()) };
            if k == ALIASES {
                aliases = serde_json::from_slice::<BTreeMap<String, String>>(&v).map_err(|_| damaged(&k))?;
            } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
                let name = String::from_utf8_lossy(name).into_owned();
                if only.is_none_or(|o| o == name) {
                    let meta: Value = read_json(&v).ok_or_else(|| damaged(&k))?;
                    let number = meta["number"].as_u64().ok_or_else(|| damaged(&k))?;
                    found.insert(number, (to.map_or(name, String::from), meta));
                }
            } else if let Some(name) = k.strip_prefix(accounts::PREFIX.as_bytes()) {
                // The secret stays behind, so that no session of the old installation is valid.
                let name = String::from_utf8_lossy(name).into_owned();
                let (user, key) = (name.starts_with("user/"), name.starts_with("key/"));
                users += usize::from(user);
                keys += usize::from(key);
                if people && (user || key) {
                    if !Accounts::default().apply(&name, Some(&v)) {
                        return Err(damaged(&k));
                    }
                    known.push((name, Some(v)));
                }
            }
            Ok(())
        })?;
        // Its points are in other cells, each of which has a backup of its own.
        let divided = |f: &(String, Value)| !f.1["placed"].is_null() || !f.1["share"].is_null();
        if let Some((name, _)) = found.values().find(|f| only.is_some() && divided(f)) {
            let how = "Restore everything into new servers: first the front, then the other cells";
            return Err(bad(format!(
                "`{name}` has parts in several cells and cannot be restored alone. {how}"
            )));
        }
        let taken: Vec<&str> = found.values().map(|f| f.0.as_str()).filter(|n| self.get(n).is_ok()).collect();
        if !taken.is_empty() && !replace {
            let list = taken.join(", ");
            return Err(ApiError::Conflict(format!(
                "these collections exist: {list}. Use `replace` or `as`"
            )));
        }
        if people {
            if known.is_empty() {
                let how = "Choose an older one by its name, or restore without `accounts`";
                return Err(bad(format!("this backup holds no users and no API keys. {how}")));
            }
            // Before the collections, so that nothing is replaced if somebody has created an account
            // meanwhile. Asked again with the lock.
            self.change_accounts(|a| without_accounts(a).map(|_| ((), known)))?;
        }
        // Second pass: points, collection by collection.
        let mut open = None;
        let filled = self.restore_points(dir, files, &found, &mut open);
        if let (Err(_), Some((_, r))) = (&filled, open) {
            r.abort(self);
        }
        filled?;
        if only.is_none() {
            let actions: Vec<Value> = aliases
                .iter()
                .filter(|(a, _)| !self.collections.read().contains_key(*a))
                .map(|(a, c)| json!({"create_alias": {"alias_name": a, "collection_name": c}}))
                .collect();
            self.change_aliases(&Value::Array(actions))?;
        }
        Ok(Restored { collections: found.into_values().map(|f| f.0).collect(), users, keys })
    }

    /// Each collection becomes visible when it is complete. If this fails, `open` is the one that is not.
    fn restore_points(
        &self,
        dir: &Path,
        files: &[String],
        found: &BTreeMap<u64, (String, Value)>,
        open: &mut Option<(u64, Restore)>,
    ) -> ApiResult<()> {
        let mut failed = None;
        let mut seen = std::collections::HashSet::new();
        let mut step = |k: Vec<u8>, v: Vec<u8>| -> ApiResult<()> {
            let number = number_of(&k)?;
            let Some((name, meta)) = found.get(&number) else { return Ok(()) };
            if open.as_ref().is_none_or(|o| o.0 != number) {
                if let Some((_, r)) = open.take() {
                    r.finish(self)?;
                }
                seen.insert(number);
                *open = Some((number, self.begin(name, meta.clone(), true)?));
            }
            let (_, r) = open.as_mut().expect("just opened");
            let p = r.collection.point_of(&k, &v)?;
            r.add(self, p, v)
        };
        let read = merged(dir, files, &Default::default(), &mut |k, v| match v {
            Some(v) if k.starts_with(b"p/") => step(k, v).map_err(|e| {
                failed = Some(e);
                Error::Stopped("restore".into())
            }),
            _ => Ok(()),
        });
        if let Some(e) = failed {
            return Err(e);
        }
        read?;
        if let Some((_, r)) = open.take() {
            r.finish(self)?;
        }
        // Collections without points were not opened.
        for (_, (name, meta)) in found.iter().filter(|(number, _)| !seen.contains(number)) {
            self.begin(name, meta.clone(), true)?.finish(self)?;
        }
        Ok(())
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Frees the old contents first, so that memory is not needed twice.
    fn clear(&self) {
        self.loads.fetch_add(1, Ordering::SeqCst);
        // Not in the head of the loop: the list would stay locked while waiting for a change,
        // and that change may need the list.
        let all = std::mem::take(&mut *self.collections.write());
        for c in all.into_values() {
            c.gate.quiet().close();
        }
        self.aliases.write().clear();
        self.early.lock().clear();
    }

    fn fill(&self, new: Contents) {
        let known = new.by_number.keys().chain(new.early.keys()).max().copied();
        *self.admin.lock() = known.unwrap_or(0);
        *self.aliases.write() = new.aliases;
        *self.early.lock() = new.early;
        *self.collections.write() = new.collections;
        *self.accounts.write() = new.accounts;
        *self.at.lock() = new.at;
        *self.front.write() = new.front;
        // Reading the log and the segments needed much for a moment.
        memory::give_back();
    }

    pub(crate) fn load_as_leader(&self, only_new: bool) -> Result<Engine, Error> {
        self.clear();
        let mut new = Contents::default();
        let options = Options { only_new, alone: self.ha.is_none(), ..Options::default() };
        let engine = Engine::open_with(&self.dir, options, &mut |k, v| new.add(&self.cache, k, v))?;
        self.fill(new);
        Ok(engine)
    }

    /// None if no leader has ever used the directory.
    pub(crate) fn load_as_standby(&self) -> Result<Option<Follower>, Error> {
        if !matches!(read_manifest(&self.dir, None)?, Some(m) if m.log.is_some()) {
            return Ok(None);
        }
        self.clear();
        let mut new = Contents::default();
        let f = Follower::open(&self.dir, &mut |k, v| new.add(&self.cache, k, v))?;
        self.fill(new);
        Ok(Some(f))
    }

    pub(crate) fn start_leading(&self, engine: Arc<Engine>) -> Result<(), Error> {
        if self.backup.get().is_some_and(|b| b.copies_logs()) {
            engine.record()?;
        }
        // Nobody continues the restores of an earlier leader.
        let orphans: Vec<Op> = std::mem::take(&mut *self.early.lock())
            .into_values()
            .flat_map(|points| points.into_keys().map(Op::Delete))
            .collect();
        for chunk in orphans.chunks(10_000) {
            engine.write(chunk.to_vec())?;
        }
        *self.engine.write() = Some(engine);
        self.clean_files();
        Ok(())
    }

    /// Removes index files of collections that do not exist any more, and what unfinished
    /// snapshots of earlier runs left behind. Only for whoever leads, or has the directory alone.
    pub(crate) fn clean_files(&self) {
        self.swept.call_once(|| {
            if self.ha.is_none() || self.is_alone_here() {
                return crate::snapshot::sweep(&self.snapshots, None);
            }
            // The leader before may still finish one, and nobody needs a day without a change for
            // that. The next beat does not wait for the storage.
            let snapshots = self.snapshots.clone();
            let work = move || crate::snapshot::sweep(&snapshots, Some(Duration::from_secs(24 * 3600)));
            let _ = std::thread::Builder::new().name("sweep".into()).spawn(work);
        });
        let all: Vec<_> = self.collections.read().values().cloned().collect();
        let owners = all.iter().flat_map(|c| (0..c.parts.len()).map(|i| c.owner(i)));
        let known: HashSet<String> = owners.collect();
        stored::clean(&self.dir, &|owner| known.contains(owner));
    }

    /// Number of changes that are not visible yet.
    pub(crate) fn changing(&self) -> usize {
        self.changing.load(Ordering::SeqCst)
    }

    pub(crate) fn stop_leading(&self) {
        *self.engine.write() = None;
    }

    /// Free bytes in the data directory if they are too few for new data.
    pub fn tight(&self) -> Option<u64> {
        self.room().filter(|(free, _, reserve)| free < reserve).map(|r| r.0)
    }

    /// Free bytes in the data directory, its size, and how much stays free for emergencies.
    pub fn room(&self) -> Option<(u64, u64, u64)> {
        let (free, total) = crate::fsio::room(&self.dir).ok()?;
        Some((free, total, crate::fsio::reserve(total)))
    }

    /// Refuses new data before the disk is full, because then not even a restart works.
    fn check_room(&self, engine: &Engine, more: usize) -> ApiResult<()> {
        let mut checked = self.checked.lock();
        let recent = checked.at.is_some_and(|at| at.elapsed() < Duration::from_secs(1));
        if let (true, Some(free)) = (recent, checked.tight) {
            return Err(Error::Full(free).into());
        }
        let more = more as u64;
        if recent && more <= checked.spare {
            checked.spare -= more;
            return Ok(());
        }
        // Writes on their way are not in the files yet. Half of their memory is for the log.
        let coming = || self.on_the_way.load(Ordering::SeqCst) as u64 / 2;
        let tight = || self.room().filter(|(free, _, reserve)| *free < reserve + coming()).map(|r| r.0);
        if tight().is_some() {
            // What was deleted or replaced still takes up room in the files. Whether something was
            // replaced is only a guess, and all writes wait for this, so much must have been
            // written since the last time.
            let used = crate::fsio::room(&self.dir).map_or(u64::MAX, |(free, total)| total - free);
            let aged = self.aged.load(Ordering::SeqCst) as u64 >= used / 4;
            if self.untidy.swap(false, Ordering::SeqCst) || aged {
                self.aged.store(0, Ordering::SeqCst);
                engine.tidy()?;
            }
        }
        let spare = self
            .room()
            .map_or(LOOK_AGAIN, |(free, _, reserve)| free.saturating_sub(reserve + coming()).min(LOOK_AGAIN));
        *checked = Room { at: Some(Instant::now()), tight: tight(), spare: spare.saturating_sub(more) };
        if checked.tight.is_none() {
            // What is accepted here has to fit on the volumes of the others as well.
            checked.tight = self.ha.as_ref().and_then(|h| h.group()?.short_of_room());
        }
        checked.tight.map_or(Ok(()), |free| Err(Error::Full(free).into()))
    }

    /// Refuses new data before the process needs more memory than it may have. Changes on their
    /// way count too, and `data` is one of them if it fits. If memory is short only because of
    /// them, this waits until they are done: `settle` does that for those of the caller.
    fn check_memory(
        &self,
        engine: &Engine,
        data: usize,
        more: usize,
        settle: &dyn Fn(),
    ) -> ApiResult<OnTheWay> {
        let all: Vec<_> = self.collections.read().values().cloned().collect();
        let short = |on_the_way: usize| {
            let promised = self.promised.load(Ordering::SeqCst) + on_the_way;
            let expected = all.iter().map(|c| c.expected()).sum::<usize>() + promised;
            memory::short(data + more).or_else(|| memory::short(data + more + expected))
        };
        // Two that look at the same time must not both take the last room.
        let admit = || {
            let _one = self.admitting.lock();
            match short(self.on_the_way.load(Ordering::SeqCst)) {
                None => Ok(OnTheWay::new(&self.on_the_way, data)),
                Some((used, limit)) => Err(Error::Memory(used, limit)),
            }
        };
        if let Ok(admitted) = admit() {
            return Ok(admitted);
        }
        settle();
        let end = Instant::now() + MOMENT;
        loop {
            if let Ok(admitted) = admit() {
                return Ok(admitted);
            }
            if short(0).is_some() || Instant::now() > end {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let mut last = self.relieved.lock();
        if last.is_none_or(|at| at.elapsed() > Duration::from_secs(1)) {
            // Changes that wait to be written as a segment take up memory too.
            engine.flush()?;
            memory::give_back();
            *last = Some(Instant::now());
        }
        drop(last);
        Ok(admit()?)
    }

    /// To be taken before the lock of the collection: another one can take minutes, and changes
    /// of points must not wait for that.
    fn turn(&self) -> Turn<'_> {
        memory::limit().map(|_| self.turn.lock())
    }

    /// Checks the memory for settings before they are stored, because every start will need
    /// it: how much more it is in the end, and how much on the way. To be kept until they are
    /// carried out.
    fn claim<'a>(&'a self, turn: Turn<'a>, more: usize, meanwhile: usize) -> ApiResult<Claim<'a>> {
        let promised = &self.promised;
        if more == 0 && meanwhile == 0 || turn.is_none() {
            return Ok(Claim { promised, turn: None });
        }
        if more > 0 {
            let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
            drop(self.check_memory(&engine, 0, meanwhile.max(more), &|| {})?);
        } else if memory::lacks(meanwhile) {
            return Err(Error::Memory(memory::used(), memory::limit().unwrap_or(0)).into());
        }
        promised.store(meanwhile.max(more), Ordering::SeqCst);
        Ok(Claim { promised, turn })
    }

    /// Returns once it is durable. The caller changes the memory after that.
    fn write(&self, ops: Vec<Op>) -> ApiResult<Kept> {
        self.write_with(ops, Some(0))
    }

    /// `more` is memory that will be needed besides the data itself, None if the data gets
    /// smaller.
    fn write_with(&self, ops: Vec<Op>, more: Option<usize>) -> ApiResult<Kept> {
        let sent = self.hand_over(ops, more, &|| {})?;
        sent.pending.wait()?;
        crash_point("written-before-visible");
        Ok(sent.kept)
    }

    /// The first half of `write_with`. After an error, nothing was written. `settle` waits for
    /// what the caller has handed over before.
    fn hand_over(&self, ops: Vec<Op>, more: Option<usize>, settle: &dyn Fn()) -> ApiResult<Sent> {
        // Counted first: whoever has stopped leading waits for all who still found the engine.
        let _change = OnTheWay::new(&self.changing, 1);
        let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
        #[cfg(test)]
        for Op::Put(k, _) | Op::Delete(k) in &ops {
            assert!(known(k), "no start would accept the entry {}", String::from_utf8_lossy(k));
        }
        // Settings and accounts are small and may be needed to make room.
        if ops.iter().any(|op| matches!(op, Op::Put(k, v) if k.starts_with(b"m/") && v.len() > 4 << 20)) {
            return Err(bad("the settings would be larger than 4 MB"));
        }
        if ops.iter().any(|op| matches!(op, Op::Put(_, v) if v.len() > 1 << 30)) {
            return Err(bad("a point may have at most 1 GB"));
        }
        let data = ops.iter().map(|op| match op {
            Op::Put(k, v) if k.starts_with(b"p/") => v.len() + 100,
            _ => 0,
        });
        let data = data.sum::<usize>();
        if ops.iter().any(|op| matches!(op, Op::Put(k, v) if !k.starts_with(b"m/") || v.len() > 64 << 10)) {
            self.check_room(&engine, data)?;
        }
        // Once in the pending changes, and once in the collection.
        let memory = match (data, more) {
            (1.., Some(more)) => self.check_memory(&engine, data * 2, more, settle)?,
            _ => OnTheWay::new(&self.on_the_way, data * 2),
        };
        let deletes = ops.iter().any(|op| matches!(op, Op::Delete(_)));
        let pending = engine.hand_over(ops)?;
        // Not before: somebody who tidies up in between would take the mark away and leave these.
        self.aged.fetch_add(data, Ordering::SeqCst);
        if deletes {
            self.untidy.store(true, Ordering::SeqCst);
        }
        Ok(Sent { pending, kept: Kept { _engine: engine, _change, memory } })
    }

    /// Applies changes that the leader has written. After an error, everything has to be
    /// loaded again. An entry that is not understood is an error too: without it, answers would
    /// be wrong, and as the next leader this instance would remove points that it does not know.
    pub(crate) fn absorb(&self, batches: Vec<Vec<Op>>) -> Result<(), Error> {
        for ops in batches {
            // Neighbouring changes of one collection become visible together.
            let mut group: Option<(u64, Vec<Change>)> = None;
            for op in ops {
                let (k, v) = match op {
                    Op::Put(k, v) => (k, Some(v)),
                    Op::Delete(k) => (k, None),
                };
                if k.starts_with(b"p/") {
                    let number = number_of(&k)?;
                    if group.as_ref().is_some_and(|g| g.0 != number) {
                        self.absorb_points(group.take());
                    }
                    let Some(c) = self.by_number(number) else {
                        self.used(number);
                        let mut early = self.early.lock();
                        let points = early.entry(number).or_default();
                        match v {
                            Some(v) => drop(points.insert(k, v)),
                            None => drop(points.remove(&k)),
                        }
                        continue;
                    };
                    let change = match v {
                        Some(v) => Change::Follow(c.point_of(&k, &v)?),
                        None => Change::Delete(PointId::from_key(&k[10..]).ok_or_else(|| damaged(&k))?),
                    };
                    group.get_or_insert((number, Vec::new())).1.push(change);
                } else {
                    self.absorb_points(group.take());
                    self.absorb_settings(&k, v)?;
                }
            }
            self.absorb_points(group.take());
        }
        Ok(())
    }

    /// The next collection gets a higher number.
    fn used(&self, number: u64) {
        let mut last = self.admin.lock();
        *last = number.max(*last);
    }

    fn by_number(&self, number: u64) -> Option<Arc<Collection>> {
        self.collections.read().values().find(|c| c.number == number).cloned()
    }

    fn absorb_points(&self, group: Option<(u64, Vec<Change>)>) {
        let Some((number, changes)) = group else { return };
        let Some(c) = self.by_number(number) else { return };
        let mut own: Vec<Vec<Change>> = c.parts.iter().map(|_| Vec::new()).collect();
        for x in changes {
            let (Change::Put(Point { id, .. })
            | Change::Payload(Point { id, .. })
            | Change::Follow(Point { id, .. })
            | Change::Delete(id)) = &x;
            own[part_of(*id, c.parts.len())].push(x);
        }
        let _changes = c.gate.quiet();
        c.apply(own);
        // Here all collections and a takeover wait. The indexer builds payload indexes again.
        if !c.outdated() {
            c.compact(memory::short(0).is_some(), false);
        }
    }

    fn absorb_settings(&self, k: &[u8], v: Option<Vec<u8>>) -> Result<(), Error> {
        if !known(k) {
            return Err(Error::Unknown(String::from_utf8_lossy(k).into_owned()));
        }
        if k == state::KEY {
            // It comes last in its batch, so everything before it is there.
            *self.at.lock() = v.map(|v| At::read(&v)).transpose()?.unwrap_or_default();
            return Ok(());
        }
        if k == FRONT {
            *self.front.write() = v.map(|v| read_front(&v)).transpose()?.unwrap_or_default();
            return Ok(());
        }
        if k == ALIASES {
            let new = v.map(|v| serde_json::from_slice(&v).map_err(|_| damaged(k))).transpose()?;
            *self.aliases.write() = new.unwrap_or_default();
            return Ok(());
        }
        if let Some(name) = k.strip_prefix(accounts::PREFIX.as_bytes()) {
            let known = self.accounts.write().apply(&String::from_utf8_lossy(name), v.as_deref());
            return if known { Ok(()) } else { Err(damaged(k)) };
        }
        let Some(name) = k.strip_prefix(META.as_bytes()) else { return Err(damaged(k)) };
        let name = String::from_utf8_lossy(name).into_owned();
        let old = self.collections.read().get(&name).cloned();
        let Some(v) = v else {
            self.collections.write().remove(&name);
            old.into_iter().for_each(|c| c.gate.quiet().close());
            return Ok(());
        };
        let meta: Value = read_json(&v).ok_or_else(|| damaged(k))?;
        let number = meta["number"].as_u64().unwrap_or(0);
        self.used(number);
        let Some(c) = old.as_ref().filter(|c| c.number == number) else {
            let c = Arc::new(Collection::new(&meta, &self.cache).map_err(|_| damaged(k))?);
            for (k, v) in self.early.lock().remove(&number).unwrap_or_default() {
                c.load(&k, &v)?;
            }
            self.collections.write().insert(name, c);
            old.into_iter().for_each(|c| c.gate.quiet().close());
            return Ok(());
        };
        let _changes = c.gate.quiet();
        let (dense, sparse) = self.names_in(&meta["config"], is_small(&meta)).map_err(|_| damaged(k))?;
        // The leader has stored the setting already. Loading fills the cache again.
        let ready: Result<Vec<_>, _> = c.parts.iter().map(|p| p.read().prepare_index(&dense)).collect();
        let ready = ready.map_err(|e| {
            eprintln!("standby: {e}");
            Error::Behind
        })?;
        c.small.store(is_small(&meta), Ordering::Relaxed);
        *c.config.write() = meta["config"].clone();
        *c.versions.write() = versions_of(&meta);
        // The leader can have moved a part.
        if let (Some(placed), Some(new)) = (&c.placed, Placed::read(&meta["placed"])) {
            placed.take(&new.cells());
        }
        let new = meta["schema"].as_object().cloned().unwrap_or_default();
        for (inner, ready) in c.write().iter_mut().zip(ready) {
            inner.change_names(&dense, &sparse);
            inner.change_index(&dense, ready);
            inner.keep_payloads(payload_cache(&meta["config"], &self.cache));
            let gone: Vec<String> =
                inner.schema().keys().filter(|k| !new.contains_key(*k)).cloned().collect();
            gone.iter().for_each(|field| inner.set_schema(field, None));
            for (field, spec) in &new {
                if inner.schema().get(field).is_none_or(|f| f.spec != *spec) {
                    inner.set_schema(field, Some(Field::new(spec).map_err(|_| damaged(k))?));
                }
            }
        }
        Ok(())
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

    pub fn has(&self, name: &str) -> bool {
        self.collections.read().contains_key(name)
    }

    /// The number of the newest collection. It grows with each one that is begun.
    pub fn begun(&self) -> u64 {
        *self.admin.lock()
    }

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

    /// Asks the same change of every part in other cells, all at the same time. Making it twice
    /// must be the same as once.
    fn tell(&self, placed: &Placed, what: u8, put: impl Fn(usize, &mut Vec<u8>) + Sync) -> ApiResult<()> {
        let cells = placed.link(self.cells.get())?;
        let one = |i: usize| cells.change(placed.cell(i), &placed.name(i), what, true, &|q| put(i, q));
        crate::limits::beside(placed.count(), one).into_iter().collect()
    }

    /// Where the parts of the collection with this id are.
    pub(crate) fn placed(&self, id: &str) -> Option<Arc<Placed>> {
        self.collections.read().values().find_map(|c| c.placed.clone().filter(|p| p.id == id))
    }

    /// Who this front is, and the number of its leader.
    pub(crate) fn front_term(&self) -> ApiResult<(String, (u64, u64))> {
        let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
        let term = engine.term().map_err(|_| ApiError::Standby)?;
        if self.front.read().front.is_empty() {
            // All parts of the first collection are made at once, and there must be one name.
            let _one = self.naming.lock();
            if !self.front.read().front.is_empty() {
                return self.front_term();
            }
            // The first time. The front is a cell as well, so it is noted there.
            let new = uuid::Uuid::new_v4().simple().to_string();
            drop(self.accept(&new, (term.0, term.1, 0), 0));
        }
        let known = self.front.read().clone();
        match (known.front.is_empty(), known.cell) {
            (true, _) => Err(ApiError::Standby),
            (_, 0) => Ok((known.front, term)),
            // It would act in the name of its front.
            _ => Err(ApiError::Forbidden(
                "this server is a cell of another one, so GRAURI_CELLS must not be set here".into(),
            )),
        }
    }

    /// Lets a change of the front begin, unless something with a higher number was here before.
    /// The first one with a higher number waits for all that were begun, and is noted for the next
    /// leader of this cell. To be kept until the change is stored.
    ///
    /// A cell belongs to the first front that has changed something in it. Another one, which only
    /// has a wrong address, would remove all parts because it does not know their collections.
    pub(crate) fn accept(
        &self,
        front: &str,
        term: Term,
        cell: usize,
    ) -> ApiResult<parking_lot::RwLockReadGuard<'_, Front>> {
        // Only the leader knows what was stored last. The rest would answer as if there were
        // nothing to do.
        if !self.leads_now() {
            return Err(ApiError::Standby);
        }
        // A server that was started once as a front, but has nothing yet, can become a cell.
        let empty = || {
            let all = self.collections.read();
            all.iter().all(|(name, c)| c.placed.is_none() && !name.starts_with(HIDDEN))
        };
        let unused = |seen: &Front| seen.front.is_empty() || seen.front != front && seen.cell == 0 && empty();
        let right = |seen: &Front| {
            let why = match seen {
                seen if unused(seen) => return Ok(()),
                Front { front: known, .. } if known != front => {
                    "this server is a cell of another installation".to_string()
                }
                Front { cell: known, .. } if *known != cell => {
                    format!("this server is cell {known}, not {cell}. GRAURI_CELLS must name every cell once, always in the same order, and not the front itself")
                }
                _ => return Ok(()),
            };
            Err(ApiError::Forbidden(why))
        };
        loop {
            let seen = self.front.read();
            right(&seen)?;
            let known = if unused(&seen) { None } else { Some(seen.term) };
            match Some(term).cmp(&known) {
                std::cmp::Ordering::Less => return Err(ApiError::Outside(far::OUTDATED.into())),
                std::cmp::Ordering::Equal => return Ok(seen),
                std::cmp::Ordering::Greater => drop(seen),
            }
            let mut seen = self.front.write();
            right(&seen)?;
            if unused(&seen) || term > seen.term {
                let new = Front { front: front.to_string(), term, cell };
                let raw = serde_json::to_vec(&new).expect("a name and numbers");
                let _kept = self.write(vec![Op::Put(FRONT.into(), raw)])?;
                *seen = new;
            }
        }
    }

    /// How many parts of collections of the front are here.
    pub fn parts_held(&self) -> usize {
        self.collections.read().keys().filter(|n| n.starts_with(HIDDEN)).count()
    }

    /// Whether nothing with a higher number was here since a change was accepted. Whoever asks has a
    /// collection, and others can wait for that while they are accepted.
    pub(crate) fn still(&self, term: Term) -> ApiResult<()> {
        match self.front.read_recursive().term > term {
            true => Err(ApiError::Outside(far::OUTDATED.into())),
            false => Ok(()),
        }
    }

    /// Everything here that belongs to collections of the front.
    pub(crate) fn list_parts(&self) -> Vec<(String, Value, Value)> {
        let all = self.collections.read();
        let one = |(name, c): (&String, &Arc<Collection>)| (name.clone(), c.config.read().clone(), c.specs());
        all.iter().filter(|(name, _)| name.starts_with(HIDDEN)).map(one).collect()
    }

    /// Brings the cells in line with what the front knows, after something was interrupted:
    /// removes parts that belong to no collection, and carries settings to parts that lack them.
    /// To be called now and then.
    pub fn tend_cells(&self) {
        let loads = self.loads.load(Ordering::SeqCst);
        let restores = self.restores.load(Ordering::SeqCst);
        let Some(cells) = self.cells.get().filter(|_| self.still_leads()) else { return };
        let led = match self.front_term() {
            Ok((_, led)) => led,
            Err(ApiError::Standby) => return,
            Err(e) => return eprintln!("cells: {e:?}"),
        };
        // First all of them: a copy is only removed if the right one is there. A cell that does not
        // answer is asked again the next time.
        let lists: Vec<Option<Vec<_>>> = (0..cells.count()).map(|cell| cells.list(cell).ok()).collect();
        for (cell, parts) in lists.iter().enumerate() {
            for (name, config, schema) in parts.iter().flatten() {
                let mut path = name.split('/').skip(1);
                let (id, part) =
                    (path.next().unwrap_or(""), path.next().and_then(|p| p.parse::<usize>().ok()));
                let making = cells.making.lock().contains(id);
                let all: Vec<(String, Arc<Collection>)> =
                    self.collections.read().iter().map(|(n, c)| (n.clone(), c.clone())).collect();
                let own = all.into_iter().find(|(_, c)| c.placed.as_ref().is_some_and(|p| p.id == id));
                if self.loads.load(Ordering::SeqCst) != loads {
                    return;
                }
                // A restore makes parts visible before the collections that they belong to.
                let running = self.restoring.load(Ordering::SeqCst) > 0;
                if running || self.restores.load(Ordering::SeqCst) != restores {
                    self.orphans.lock().clear();
                    return;
                }
                let key = (cell, name.clone());
                let send = |what: u8, put: Put| cells.change_in(led, cell, name, (what, true), put);
                let Some((of, c)) = own else {
                    // Perhaps the cell was just restored, and the front will be in a moment.
                    if making || !self.overdue(&key) {
                        continue;
                    }
                    match send(far::DELETE, &|_| {}) {
                        Ok(()) => {
                            self.orphans.lock().remove(&key);
                            println!("removed `{name}`, which belonged to no collection any more");
                        }
                        Err(e) => eprintln!("`{name}` belongs to no collection, but stays: {e:?}"),
                    }
                    continue;
                };
                let placed = c.placed.clone().expect("it was just looked at");
                // Whoever changes the settings now takes care of them, and a move of its copies.
                let Some(_one) = placed.settings.try_lock() else { continue };
                // Not before: a move can have changed it.
                let right = part.filter(|i| *i < placed.count()).map(|i| placed.cell(i));
                if right == Some(cell) {
                    self.orphans.lock().remove(&key);
                    if let Err(e) = self.align(&send, &c, config, schema) {
                        eprintln!("the settings of a part of `{of}` cannot be brought up to date: {e:?}");
                    }
                    continue;
                }
                match right.map(|r| (r, lists.get(r))) {
                    Some((r, _)) if !cells.apart(r, cell) => continue,
                    // Nobody knows what is in the cell that should have it.
                    Some((_, Some(None))) => continue,
                    Some((_, Some(Some(there)))) if there.iter().any(|(n, ..)| n == name) => {}
                    // It is needed, only not found there. Whoever changed the list can change it back.
                    _ => {
                        if self.orphans.lock().insert(key, Instant::now()).is_none() {
                            eprintln!("a part of `{of}` is not in its cell; look at GRAURI_CELLS");
                        }
                        continue;
                    }
                }
                // A move has left this copy behind.
                if !self.overdue(&key) {
                    continue;
                }
                match send(far::DELETE, &|_| {}) {
                    Ok(()) => {
                        self.orphans.lock().remove(&key);
                        println!("removed a needless copy of a part of `{of}` from {}", cells.name(cell));
                    }
                    Err(e) => eprintln!("a needless copy of a part of `{of}` stays: {e:?}"),
                }
            }
        }
    }

    /// Whether something has belonged to nothing for so long that it can go. The time begins with
    /// the first question.
    fn overdue(&self, key: &(usize, String)) -> bool {
        self.orphans.lock().entry(key.clone()).or_insert_with(Instant::now).elapsed() >= grace()
    }

    /// Gives one part the settings of its collection, if it has others.
    fn align(
        &self,
        send: &dyn Fn(u8, Put) -> ApiResult<()>,
        c: &Collection,
        config: &Value,
        schema: &Value,
    ) -> ApiResult<()> {
        let (right, specs) = (c.config.read().clone(), c.specs());
        for (kind, sort) in [("vectors", "dense"), ("sparse_vectors", "sparse")] {
            let named = |v: &Value| -> Map<String, Value> {
                match v[kind].get("size").is_some_and(|s| !s.is_object()) {
                    true => Map::from_iter([(String::new(), v[kind].clone())]),
                    false => v[kind].as_object().cloned().unwrap_or_default(),
                }
            };
            let (has, wants) = (named(config), named(&right));
            for n in has.keys().filter(|n| !wants.contains_key(*n)) {
                send(far::REMOVE_VECTOR, &|q| put_text(n, q))?;
            }
            for (n, v) in wants.iter().filter(|(n, _)| !has.contains_key(*n)) {
                send(far::ADD_VECTOR, &|q| {
                    put_text(n, q);
                    json!({ sort: v }).put(q);
                })?;
            }
        }
        if *config != right {
            send(far::REPLACE, &|q| right.put(q))?;
        }
        let (has, wants) = (schema.as_object(), specs.as_object());
        for f in has.into_iter().flat_map(Map::keys).filter(|f| specs.get(*f).is_none()) {
            send(far::SCHEMA, &|q| {
                put_text(f, q);
                None::<Value>.put(q);
            })?;
        }
        for (f, spec) in wants.into_iter().flatten().filter(|(f, s)| schema.get(*f) != Some(s)) {
            send(far::SCHEMA, &|q| {
                put_text(f, q);
                Some(spec.clone()).put(q);
            })?;
        }
        Ok(())
    }

    /// Moves a part of a divided collection to another cell, and returns when that is done or given
    /// up. Changes of the collection wait while its points are copied, at most for
    /// `far::move_time`. Searches go on.
    ///
    /// The stored entry of the collection says which copy counts, and nothing else does: until it is
    /// written anew the old one, from then on the new one. The other one is removed at the end, and
    /// if this server cannot do it any more, by `tend_cells`.
    pub fn move_part(&self, name: &str, part: usize, from: usize, to: usize) -> ApiResult<()> {
        let c = self.get(name)?;
        let Some(placed) = &c.placed else {
            return Err(bad(format!("`{name}` is not divided over cells, so it has no part to move")));
        };
        let (cells, parts) = (placed.link(self.cells.get())?, placed.count());
        if part >= parts {
            return Err(bad(format!("`{name}` has {parts} parts, so `shard_id` can be 0 to {}", parts - 1)));
        }
        if to >= cells.count() || !cells.apart(from, to) {
            let most = cells.count() - 1;
            return Err(bad(format!("`to_peer_id` must be another cell, 0 to {most}, see GRAURI_CELLS")));
        }
        let Some(_one) = placed.settings.try_lock_for(SHORTLY) else {
            return Err(ApiError::Conflict(format!(
                "a part of `{name}` is being moved, or its settings are changed. Try again when that is done"
            )));
        };
        // If this server loses the lead and gets it back, this move has no right to go on.
        let led = self.front_term()?.1;
        self.name_of(&c)?;
        if placed.cell(part) != from {
            return Err(bad(format!("part {part} of `{name}` is in cell {}, not {from}", placed.cell(part))));
        }
        let (shown, copy) = (placed.show(part, from, to), placed.name(part));
        self.orphans.lock().retain(|(_, name), _| *name != copy);
        let send = |cell: usize, what: u8, put: Put| cells.change_in(led, cell, &copy, (what, true), put);
        // Stores nothing, but afterwards the cell refuses everything that was sent before: by an
        // earlier leader, or by this one if it got lost on its way.
        let first = || send(from, far::FILL, &|q| Vec::<Point>::new().put(q));
        let step = |what: &'static str| {
            shown.step(what);
            self.still_leads().then_some(()).ok_or(ApiError::Standby)
        };
        // Before anybody has to wait: a cell can take long to answer. `accept` checks the new one
        // as for a new collection.
        let prepare = || {
            step("looks for the part")?;
            first()?;
            step("makes room for the copy")?;
            send(to, far::DELETE, &|_| {})?;
            let config = c.config.read().clone();
            send(to, far::CREATE, &|q| (config.clone(), parts).put(q))?;
            self.align(&|what, put| send(to, what, put), &c, &config, &json!({}))?;
            step("waits for changes that have begun")
        };
        // An error means that the new place is not stored.
        let moved = limits::run_for(limits::USUAL, prepare).0.and_then(|()| {
            let end = Instant::now() + far::move_time();
            let _changes = placed.changes.try_write_for(far::move_time()).ok_or_else(too_long)?;
            within(end, first)?;
            let mut last: Option<PointId> = None;
            loop {
                step("copies points")?;
                let ask = || cells.ask_newest(from, &copy, far::COPY, &|q| last.put(q));
                let page: Vec<Point> = within(end, ask)?;
                let Some(p) = page.last() else { break };
                last = Some(p.id);
                within(end, || send(to, far::FILL, &|q| page.put(q)))?;
            }
            step("compares the copies")?;
            let count = |cell| within(end, || cells.ask_newest(cell, &copy, far::COUNT, &|q| false.put(q)));
            let (old, new): (usize, usize) = (count(from)?, count(to)?);
            if old != new {
                return Err(ApiError::Outside(format!("the copy has {new} points instead of {old}")));
            }
            step("stores the new place")?;
            within(end, || Ok(()))?;
            // From here on without limits: what is begun has to be finished. A backup of all cells has
            // either the old place or the new one with all points, never the new one with some.
            let _on = self.hold.read();
            let _alone = self.lock(&c, name)?;
            let real = self.name_of(&c)?;
            let mut places = placed.cells();
            places[part] = to;
            match self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta_in(&places))]) {
                Ok(_kept) => {
                    shown.step("goes on with the new copy");
                    placed.take(&places);
                    Ok(())
                }
                Err(ApiError::Storage(e @ (Error::Io(_) | Error::Stopped(_) | Error::Fenced))) => {
                    // It may be stored. Nobody may change either copy before that is known, and
                    // whoever leads next reads it.
                    eprintln!("nobody knows in which cell part {part} of `{real}` is: {e}; stopping");
                    std::process::exit(5);
                }
                Err(e) => Err(e),
            }
        });
        // Changes go on. The copy that does not count is not needed any more.
        shown.step("removes the other copy");
        let other = if moved.is_ok() { from } else { to };
        if let Err(e) = send(other, far::DELETE, &|_| {}) {
            eprintln!("a needless copy of a part of `{name}` is still in {}: {e:?}", cells.name(other));
        }
        moved.map_err(|e| match e {
            ApiError::Outside(m) => {
                ApiError::Outside(format!("{m}. Part {part} stays in cell {from}, and can be moved later"))
            }
            e => e,
        })
    }

    /// Where the parts of a collection are, in the form of Qdrant. The number of a peer is that of a
    /// cell, so 0 is this installation.
    pub fn cluster(&self, name: &str) -> ApiResult<Value> {
        let c = self.get(name)?;
        let (mut here, mut there) = (Vec::new(), Vec::new());
        for i in 0..c.divided() {
            let own = |points: usize| json!({"shard_id": i, "points_count": points, "state": "Active"});
            match c.placed.as_ref().map(|p| (p.cell(i), p.name(i))) {
                None => here.push(own(c.parts[i].read().len())),
                Some((0, part)) => {
                    let held = self.hidden(&part);
                    here.push(own(held.iter().map(|p| p.held().count(None)).sum()));
                }
                Some((cell, _)) => there.push(json!({"shard_id": i, "peer_id": cell, "state": "Active"})),
            }
        }
        let one = |m: Moving| json!({"shard_id": m.part, "from": m.from, "to": m.to, "sync": false, "method": "stream_records", "comment": m.step});
        let moves: Vec<Value> = c.placed.iter().filter_map(|p| p.moving()).map(one).collect();
        Ok(
            json!({"peer_id": 0, "shard_count": c.divided(), "local_shards": here, "remote_shards": there, "shard_transfers": moves}),
        )
    }

    pub fn create(&self, name: &str, config: Value) -> ApiResult<()> {
        check_name(name)?;
        check_depth(&[&config])?;
        check_payload_settings(&config)?;
        let (Some(parts), Some(cells)) = (parts_wanted(&config), self.cells.get()) else {
            return self.make(name, json!({"config": config}));
        };
        let taken = || self.collections.read().contains_key(name) || self.aliases.read().contains_key(name);
        if taken() {
            return Err(ApiError::Conflict(format!("Wrong input: Collection `{name}` already exists!")));
        }
        if parts > parts::MOST as u64 {
            return Err(bad(format!("`shard_number` may be at most {}, not {parts}", parts::MOST)));
        }
        // Mistakes in the settings are found before anything is made.
        parse_config(&config, true)?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let placed = Placed::new(id, cells.choose(parts as usize));
        let _on = self.hold.read();
        cells.making.lock().insert(placed.id.clone());
        let parts_made = self.tell(&placed, far::CREATE, |_, q| (config.clone(), parts as usize).put(q));
        let entry = || self.make(name, json!({"config": config, "placed": placed.json(&placed.cells())}));
        // If nobody knows whether the entry is stored, the parts may be needed. `tend_cells` decides
        // that later.
        let (made, needless) = match parts_made {
            Err(e) => (Err(e), true),
            Ok(()) => match entry() {
                Err(e) => {
                    let unsure = is_unsure(&e);
                    (Err(e), !unsure)
                }
                Ok(()) => (Ok(()), false),
            },
        };
        if needless {
            let _ = self.tell(&placed, far::DELETE, |_, _| {});
        }
        cells.making.lock().remove(&placed.id);
        made
    }

    /// Makes a part of a collection of another cell. It may be there already.
    pub(crate) fn create_part(&self, name: &str, config: Value, share: usize) -> ApiResult<()> {
        if !name.starts_with(HIDDEN) || share == 0 {
            return Err(bad("this is not the name of a part"));
        }
        if self.hidden(name).is_ok() {
            return Ok(());
        }
        self.make(name, json!({"config": config, "share": share}))
    }

    fn make(&self, name: &str, mut meta: Value) -> ApiResult<()> {
        let mut last = self.admin.lock();
        if self.collections.read().contains_key(name) || self.aliases.read().contains_key(name) {
            return Err(ApiError::Conflict(format!("Wrong input: Collection `{name}` already exists!")));
        }
        meta["number"] = json!(*last + 1);
        meta["schema"] = json!({});
        meta["small"] = json!(true);
        let c = Collection::new(&meta, &self.cache)?;
        let _kept = self.write(vec![Op::Put(format!("{META}{name}").into(), c.meta())])?;
        *last += 1;
        self.collections.write().insert(name.to_string(), Arc::new(c));
        Ok(())
    }

    /// Stores new settings, unless they cannot be carried out. The index is built again if they
    /// concern it.
    pub fn change_settings(&self, name: &str, new: &Value) -> ApiResult<()> {
        check_payload_settings(new)?;
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        if let Some(placed) = &c.placed {
            self.tell(placed, far::SETTINGS, |_, q| new.put(q))?;
        }
        self.change_settings_of(&c, name, new, false, &|| Ok(()))
    }

    /// `whole`: these are all settings, not only some that change.
    pub(crate) fn change_settings_of(
        &self,
        c: &Arc<Collection>,
        name: &str,
        new: &Value,
        whole: bool,
        still: Still,
    ) -> ApiResult<()> {
        let turn = self.turn();
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let old = c.config.read().clone();
        let mut config = if whole { new.clone() } else { old.clone() };
        let some = new.as_object().filter(|_| !whole);
        for (k, v) in some.into_iter().flatten().filter(|(k, v)| !v.is_null() && *k != "vectors") {
            change_setting(&mut config, k, v);
        }
        let single = config["vectors"].get("size").is_some_and(|s| !s.is_object());
        let named = new["vectors"].as_object().filter(|_| !whole);
        for (vector, new) in named.into_iter().flatten() {
            let one = if single && vector.is_empty() {
                Some(&mut config["vectors"])
            } else {
                config["vectors"].get_mut(vector).filter(|_| !single)
            };
            let one = one.ok_or_else(|| {
                bad(format!("Wrong input: Vector params for {vector} are not specified in config"))
            })?;
            for k in ["hnsw_config", "quantization_config", "on_disk"] {
                if !new[k].is_null() {
                    change_setting(one, k, &new[k]);
                }
            }
        }
        check_depth(&[&config])?;
        // Whoever sets `on_disk` gets what it means now.
        let set = |v: &Value| v["on_disk"] == json!(true);
        let was = c.small.load(Ordering::Relaxed);
        let small = was || new["vectors"].as_object().is_some_and(|o| o.values().any(set));
        let (dense, _) = parse_config(&config, small)?;
        let cache = payload_cache(&config, &self.cache);
        let costs = c.parts.iter().map(|p| p.read().index_cost(&dense, cache.is_none()));
        let (more, meanwhile) = costs.fold((0, 0), |sum, x| (sum.0 + x.0, sum.1 + x.1));
        let _claim = self.claim(turn, more, meanwhile)?;
        // Searches go on meanwhile. Changes wait for the lock above.
        let ready: Result<Vec<_>, _> = c.parts.iter().map(|p| p.read().prepare_index(&dense)).collect();
        let ready = ready.map_err(ApiError::Outside)?;
        *c.config.write() = config;
        c.small.store(small, Ordering::Relaxed);
        let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        let _kept = written.inspect_err(|_| {
            *c.config.write() = old;
            c.small.store(was, Ordering::Relaxed);
        })?;
        let mut all = c.write();
        for (inner, ready) in all.iter_mut().zip(ready) {
            inner.change_index(&dense, ready);
            // The payloads that exist follow in the background.
            inner.keep_payloads(cache.clone());
        }
        // Before anybody else can ask.
        c.expected.store(all.iter().map(|p| p.expected()).sum(), Ordering::SeqCst);
        Ok(())
    }

    fn names_in(&self, config: &Value, small: bool) -> ApiResult<Names> {
        let (mut dense, sparse) = parse_config(config, small)?;
        dense.values_mut().for_each(|p| p.cache = self.cache.to_path_buf());
        Ok((dense, sparse))
    }

    /// Existing points have no vector under the new name.
    pub fn add_vector(&self, name: &str, vector: &str, spec: &Value) -> ApiResult<u64> {
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        let new = !c.held().settings().has_vector_name(vector);
        if let Some(placed) = c.placed.as_ref().filter(|_| new) {
            // Vectors of an earlier name must not come back, if a cell has missed its end.
            self.tell(placed, far::REMOVE_VECTOR, |_, q| put_text(vector, q))?;
            self.tell(placed, far::ADD_VECTOR, |_, q| {
                put_text(vector, q);
                spec.put(q);
            })?;
        }
        self.add_vector_to(&c, name, vector, spec, &|| Ok(()))
    }

    pub(crate) fn add_vector_to(
        &self,
        c: &Arc<Collection>,
        name: &str,
        vector: &str,
        spec: &Value,
        still: Still,
    ) -> ApiResult<u64> {
        let odd = |c: char| c.is_control() || "<>:\"/\\|?*".contains(c);
        if vector.len() > 200 || vector.contains(odd) || [".", ".."].contains(&vector) {
            return Err(bad(format!("invalid vector name `{vector}`")));
        }
        let (kind, given) = match (&spec["dense"], &spec["sparse"]) {
            (Value::Object(d), Value::Null) => ("vectors", d),
            (Value::Null, Value::Object(s)) => ("sparse_vectors", s),
            _ => return Err(bad("either `dense` or `sparse` is required")),
        };
        let keys = ["size", "distance", "datatype", "multivector_config", "modifier"];
        let given: Map<String, Value> =
            given.clone().into_iter().filter(|(k, v)| keys.contains(&k.as_str()) && !v.is_null()).collect();
        self.change_vectors(c, name, still, |config, versions| {
            if config["vectors"].get("size").is_some_and(|s| !s.is_object()) {
                config["vectors"] = json!({"": config["vectors"]});
            }
            for k in ["vectors", "sparse_vectors"] {
                let Some(have) = config[k].get(vector) else { continue };
                if k == kind && keys.iter().all(|x| have[*x] == *given.get(*x).unwrap_or(&Value::Null)) {
                    return Ok(false);
                }
                return Err(bad(format!(
                    "Wrong input: Vector `{vector}` already exists with a different configuration"
                )));
            }
            if !config[kind].is_object() {
                config[kind] = json!({});
            }
            config[kind][vector] = Value::Object(given);
            *versions.entry(vector.to_string()).or_default() += 1;
            Ok(true)
        })
    }

    pub fn remove_vector(&self, name: &str, vector: &str) -> ApiResult<u64> {
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        // Here first: whoever finds only a part of it removed goes on, see `align`.
        let done = self.remove_vector_from(&c, name, vector, &|| Ok(()))?;
        if let Some(placed) = &c.placed {
            self.tell(placed, far::REMOVE_VECTOR, |_, q| put_text(vector, q))?;
        }
        Ok(done)
    }

    pub(crate) fn remove_vector_from(
        &self,
        c: &Arc<Collection>,
        name: &str,
        vector: &str,
        still: Still,
    ) -> ApiResult<u64> {
        self.change_vectors(c, name, still, |config, _| {
            if vector.is_empty() && config["vectors"].get("size").is_some_and(|s| !s.is_object()) {
                config["vectors"] = json!({});
                return Ok(true);
            }
            let mut lists = ["vectors", "sparse_vectors"].into_iter();
            Ok(lists.any(|k| config[k].as_object_mut().is_some_and(|o| o.remove(vector).is_some())))
        })
    }

    /// `edit` returns false if nothing changes.
    fn change_vectors(
        &self,
        c: &Arc<Collection>,
        name: &str,
        still: Still,
        edit: impl FnOnce(&mut Value, &mut BTreeMap<String, u64>) -> ApiResult<bool>,
    ) -> ApiResult<u64> {
        let turn = self.turn();
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let old = (c.config.read().clone(), c.versions.read().clone());
        let (mut config, mut versions) = old.clone();
        if edit(&mut config, &mut versions)? {
            check_depth(&[&config])?;
            let (dense, sparse) = self.names_in(&config, c.small.load(Ordering::Relaxed))?;
            let more = c.parts.iter().map(|p| p.read().names_cost(&dense, &sparse)).sum();
            let _claim = self.claim(turn, more, more)?;
            *c.config.write() = config;
            *c.versions.write() = versions;
            let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
            let _kept = written.inspect_err(|_| (*c.config.write(), *c.versions.write()) = old)?;
            c.write().iter_mut().for_each(|inner| inner.change_names(&dense, &sparse));
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    pub fn delete(&self, name: &str) -> ApiResult<bool> {
        if name.starts_with(HIDDEN) {
            return Ok(false);
        }
        let placed = self.find(name).ok().and_then(|c| c.placed.clone());
        let _on = placed.as_ref().map(|_| self.hold.read());
        let done = self.remove(name)?;
        if let Some(placed) = placed.filter(|_| done) {
            self.delete_parts(name, &placed);
        }
        Ok(done)
    }

    /// For parts that nobody finds any more. What cannot be removed now is removed later.
    fn delete_parts(&self, name: &str, placed: &Placed) {
        if let Err(e) = self.tell(placed, far::DELETE, |_, _| {}) {
            eprintln!("parts of `{name}` that nobody needs are still there: {e:?}");
        }
    }

    pub(crate) fn remove(&self, name: &str) -> ApiResult<bool> {
        let _admin = self.admin.lock();
        let Some(c) = self.collections.read().get(name).cloned() else {
            return Ok(false);
        };
        // Whoever asks for a part holds up all changes with a higher number meanwhile.
        let quiet = match c.share {
            0 => c.gate.quiet(),
            _ => match c.gate.enter_within(SHORTLY) {
                Some(entry) => entry.quiet(),
                None => return Err(ApiError::Outside(far::OCCUPIED.into())),
            },
        };
        let mut aliases = self.aliases.read().clone();
        for old in aliases.iter().filter(|(_, to)| *to == name).map(|(a, _)| a.as_str()).chain([name]) {
            if !old.starts_with(HIDDEN) {
                crate::snapshot::detach(self, old)?;
            }
        }
        aliases.retain(|_, to| to != name);
        let mut ops = c.deletions();
        ops.push(Op::Delete(format!("{META}{name}").into()));
        ops.push(Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap()));
        let _kept = self.write(ops)?;
        quiet.close();
        *self.aliases.write() = aliases;
        self.collections.write().remove(name);
        memory::freed();
        Ok(true)
    }

    /// Writes one collection, or all of them with the aliases. The contents are those
    /// of a single moment; nobody has to wait. Only collections with parts in several cells are
    /// read later, one part after the other, see `export_placed`.
    ///
    /// For each collection: checksummed frames, the settings first, then the points,
    /// then their number.
    pub fn export(&self, only: Option<&str>, out: &mut impl std::io::Write) -> ApiResult<()> {
        let mut put = |kind: u64, payload: &[u8]| -> Result<(), Error> {
            let mut raw = Vec::with_capacity(payload.len() + frame::HEADER);
            frame::encode(&mut raw, kind, payload)?;
            Ok(out.write_all(&raw)?)
        };
        // The front holds parts as well, but it knows where the others are.
        let lacks = || self.cells.get().is_none() || self.front.read().cell > 0;
        let only = match only {
            Some(name) => {
                let c = self.get(name)?;
                let real = self.aliases().get(name).cloned().unwrap_or_else(|| name.to_string());
                if c.placed.is_some() {
                    // The parts are asked for their points, so nobody has to look into all files.
                    return self.export_placed(&real, &c, false, &mut put);
                }
                Some(real)
            }
            None if self.parts_held() > 0 && lacks() => {
                return Err(bad(
                    "this server is a cell and holds only parts of some collections. Make a snapshot of everything at the first of the cells",
                ));
            }
            None => None,
        };
        let moment = self.freeze()?;
        let (mut metas, mut aliases) = (BTreeMap::new(), None);
        let mut listed = only.is_some();
        let contents = |metas: &BTreeMap<u64, (String, Vec<u8>)>, aliases: &Option<Vec<u8>>| {
            let aliases: Value = aliases.as_ref().map_or(Ok(json!({})), |a| serde_json::from_slice(a))?;
            let names: Vec<&String> = metas.values().map(|m| &m.0).collect();
            serde_json::to_vec(&json!({"collections": names, "aliases": aliases}))
        };
        // The collection that is being written, and how many points it has so far.
        let mut open: Option<(u64, u64)> = None;
        let (mut versions, mut names) = (BTreeMap::new(), Vec::new());
        let start = |put: PutFrame, name: &String, meta: &Vec<u8>| {
            if only.is_none() {
                put(SECTION, name.as_bytes())?;
            }
            put(SNAPSHOT, meta)
        };
        merged(&self.dir, &moment.segments, &Default::default(), &mut |k, v| {
            let Some(v) = v else { return Ok(()) };
            if k == ALIASES {
                aliases = Some(v);
            } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
                let name = String::from_utf8_lossy(name).into_owned();
                // A part is written with the collection that it belongs to.
                if !name.starts_with(HIDDEN) && only.as_ref().is_none_or(|o| *o == name) {
                    let meta: Value = read_json(&v).ok_or_else(|| damaged(&k))?;
                    metas.insert(meta["number"].as_u64().ok_or_else(|| damaged(&k))?, (name, v));
                }
            } else if k.starts_with(b"p/") {
                if !std::mem::replace(&mut listed, true) {
                    put(CONTENTS, &contents(&metas, &aliases).map_err(|_| damaged(ALIASES))?)?;
                }
                let number = number_of(&k)?;
                if open.is_none_or(|o| o.0 != number) {
                    // Points of a collection that is just being restored are not named yet.
                    let Some((name, meta)) = metas.remove(&number) else { return Ok(()) };
                    if let Some((_, n)) = open {
                        put(SNAPSHOT, &n.to_le_bytes())?;
                    }
                    start(&mut put, &name, &meta)?;
                    open = Some((number, 0));
                    let meta: Value = read_json(&meta).ok_or_else(|| damaged(&k))?;
                    versions = versions_of(&meta);
                    let (dense, sparse) = self.names_in(&meta["config"], false).map_err(|_| damaged(&k))?;
                    names = dense.into_keys().chain(sparse.into_keys()).collect();
                }
                let id = &k[10..];
                // Values of removed vectors stay in the files, but are not handed out.
                let known = |stored: &str| {
                    current_name(&versions, stored).is_some_and(|n| names.iter().any(|x| x == n))
                };
                let v = Point::only(&v, &known).ok_or_else(|| damaged(&k))?;
                put(SNAPSHOT, &[&[id.len() as u8], id, &v].concat())?;
                open = open.map(|(c, n)| (c, n + 1));
            }
            Ok(())
        })
        .inspect_err(|e| self.note_damage(e))?;
        if let Some((_, n)) = open {
            put(SNAPSHOT, &n.to_le_bytes())?;
        }
        if !listed {
            put(CONTENTS, &contents(&metas, &aliases).map_err(|_| damaged(ALIASES))?)?;
        }
        // The cells can take long, and they do not need the files of this server.
        drop(moment);
        for (name, meta) in metas.values() {
            if read_json::<Value>(meta).is_none_or(|m| m["placed"].is_null()) {
                start(&mut put, name, meta)?;
                put(SNAPSHOT, &0u64.to_le_bytes())?;
                continue;
            }
            let c = self.collections.read().get(name).filter(|c| c.placed.is_some()).cloned();
            self.export_placed(name, &c.ok_or_else(|| replaced(name))?, true, &mut put)?;
        }
        Ok(())
    }

    /// Writes a collection with parts in several cells like any other. A page of points is one
    /// state of its part, but pages and parts are read one after the other. A point that is there
    /// all the time is in one of them, whatever others change meanwhile.
    fn export_placed(&self, name: &str, c: &Arc<Collection>, section: bool, put: PutFrame) -> ApiResult<()> {
        let placed = c.placed.as_ref().expect("the caller has looked");
        let cells = placed.link(self.cells.get())?;
        // The settings stay the same until the last point is written, so that all points fit them.
        // Whoever waits for that keeps one of the permits for changes, so nobody waits for long.
        let _one = placed.settings.try_lock_for(TURN).ok_or_else(|| {
            ApiError::Conflict(format!(
                "another snapshot of `{name}` or a change of its settings is running. Try again when it is done"
            ))
        })?;
        let mut meta: Value = read_json(&c.meta()).expect("it was just written");
        // Where the parts are says nothing to others, and the parts give all vectors by their
        // present names.
        meta.as_object_mut().expect("it was just written").retain(|k, _| k != "placed" && k != "versions");
        let (dense, sparse) = self.names_in(&meta["config"], false)?;
        let known = |n: &str| dense.contains_key(n) || sparse.contains_key(n);
        if section {
            put(SECTION, name.as_bytes())?;
        }
        put(SNAPSHOT, &serde_json::to_vec(&meta).expect("it was just read"))?;
        let mut points = 0u64;
        for part in 0..placed.count() {
            let mut after = None;
            loop {
                let rows = cells.rows(placed, part, after, 1000).map_err(|e| {
                    let now = self.collections.read().get(name).cloned();
                    // If the collection is gone, its parts are as well.
                    now.filter(|now| Arc::ptr_eq(now, c)).map_or_else(|| replaced(name), |_| e)
                })?;
                let Some((last, _)) = rows.last() else { break };
                after = Some(*last);
                for (id, raw) in &rows {
                    let mut key = Vec::new();
                    id.key(&mut key);
                    let v = Point::only(raw, &known).ok_or_else(|| damaged(&key))?;
                    put(SNAPSHOT, &[&[key.len() as u8], &key[..], &v].concat())?;
                    points += 1;
                }
            }
        }
        // The other cells make sure of that for each page. Another leader of this one could have
        // stored points that were not found here.
        if !self.still_leads() {
            return Err(ApiError::Standby);
        }
        Ok(put(SNAPSHOT, &points.to_le_bytes())?)
    }

    /// Reads a snapshot. A collection becomes visible only when it is complete.
    /// `name` is needed for a snapshot of one collection and replaces it if it exists.
    pub fn import(
        &self,
        name: Option<&str>,
        replace: bool,
        from: &mut impl std::io::Read,
    ) -> ApiResult<Vec<String>> {
        self.once(|| {
            let mut open: Option<Restore> = None;
            let result = self.read_frames(name, replace, from, &mut open);
            if let (Err(_), Some(r)) = (&result, open) {
                r.abort(self);
            }
            result
        })
    }

    fn read_frames(
        &self,
        name: Option<&str>,
        replace: bool,
        from: &mut impl std::io::Read,
        open: &mut Option<Restore>,
    ) -> ApiResult<Vec<String>> {
        let damaged = || bad("the snapshot is damaged or of another format");
        let mut done = Vec::new();
        let mut section = name.map(String::from);
        // The last frame of a collection holds the number of points, so frames are
        // looked at when the next one is known.
        let mut last: Option<Vec<u8>> = None;
        let mut points = 0u64;
        let mut complete = |open: &mut Option<Restore>, last: &mut Option<Vec<u8>>, points: &mut u64| {
            let (Some(r), Some(count)) = (open.take(), last.take()) else { return Err(damaged()) };
            if count != points.to_le_bytes() {
                *open = Some(r);
                return Err(damaged());
            }
            *points = 0;
            done.push(r.name.clone());
            r.finish(self)
        };
        let mut contents: Option<Value> = None;
        while let Some((kind, payload)) = frame::read(from).map_err(|_| damaged())? {
            match kind {
                CONTENTS if name.is_none() && contents.is_none() => {
                    let v: Value = serde_json::from_slice(&payload).map_err(|_| damaged())?;
                    let names = v["collections"].as_array().into_iter().flatten().filter_map(Value::as_str);
                    let taken: Vec<&str> = names.filter(|n| self.get(n).is_ok()).collect();
                    if !replace && !taken.is_empty() {
                        let list = taken.join(", ");
                        return Err(ApiError::Conflict(format!(
                            "these collections exist: {list}. Use `replace` to overwrite them"
                        )));
                    }
                    contents = Some(v);
                }
                SECTION if contents.is_some() => {
                    if open.is_some() {
                        complete(open, &mut last, &mut points)?;
                    }
                    section = Some(String::from_utf8(payload).map_err(|_| damaged())?);
                }
                SNAPSHOT if open.is_none() => {
                    let to = section.take().ok_or_else(damaged)?;
                    let meta = serde_json::from_slice(&payload).map_err(|_| damaged())?;
                    *open = Some(self.begin(&to, meta, false)?);
                }
                SNAPSHOT => {
                    if let Some(row) = last.replace(payload) {
                        let (n, rest) = row.split_first().ok_or_else(damaged)?;
                        let (id, point) = rest.split_at_checked(*n as usize).ok_or_else(damaged)?;
                        let p = PointId::from_key(id).and_then(|id| Point::decode(id, point));
                        let mut p = p.ok_or_else(damaged)?;
                        let r = open.as_mut().expect("this collection is open");
                        r.collection.current(&mut p);
                        r.add(self, p, point.to_vec())?;
                        points += 1;
                    }
                }
                _ => return Err(damaged()),
            }
        }
        if open.is_some() || name.is_some() {
            complete(open, &mut last, &mut points)?;
        }
        if name.is_none() {
            let contents = contents.ok_or_else(damaged)?;
            let expected = contents["collections"].as_array().map_or(0, Vec::len);
            if done.len() != expected {
                return Err(damaged());
            }
            let aliases = contents["aliases"].as_object().into_iter().flatten();
            let new = aliases.filter(|(a, _)| !self.collections.read().contains_key(*a));
            let new = new.map(|(a, c)| json!({"create_alias": {"alias_name": a, "collection_name": c}}));
            self.change_aliases(&new.collect())?;
        }
        Ok(done)
    }

    /// `own`: it comes from a backup. Then it can be a part of a collection in several cells, with a
    /// name that clients cannot use.
    fn begin(&self, name: &str, mut meta: Value, own: bool) -> ApiResult<Restore> {
        if !own || !name.starts_with(HIDDEN) || meta["share"].is_null() {
            check_name(name)?;
        }
        if !own {
            let settings =
                meta.as_object_mut().ok_or_else(|| bad("the snapshot is damaged or of another format"))?;
            // A file does not decide which parts of other collections are read.
            settings.retain(|k, _| k != "placed" && k != "share");
            if let (Some(n), Some(cells)) = (parts_wanted(&meta["config"]), self.cells.get()) {
                // Nobody can change the number in the file.
                let parts = n.min(parts::MOST as u64) as usize;
                let id = uuid::Uuid::new_v4().simple().to_string();
                let placed = Placed::new(id, cells.choose(parts));
                meta["placed"] = placed.json(&placed.cells());
                if n != parts as u64 {
                    meta["config"]["shard_number"] = json!(parts);
                }
                // As in the new parts.
                meta["small"] = json!(true);
            }
        }
        {
            let mut number = self.admin.lock();
            if self.aliases.read().contains_key(name) {
                return Err(ApiError::Conflict(format!("Wrong input: Alias `{name}` already exists!")));
            }
            *number += 1;
            meta["number"] = json!(*number);
        }
        let collection = Collection::new(&meta, &self.cache)?;
        let (name, ops, points) = (name.to_string(), Vec::new(), Vec::new());
        let new = Restore { name, collection, ops, points, size: 0, own };
        // Not before `admin` is free: the parts in this process need it.
        if let Err(e) = new.made().map_or(Ok(()), |placed| self.make_parts(placed, &meta)) {
            new.abort(self);
            return Err(e);
        }
        Ok(new)
    }

    /// Makes the parts for a snapshot, with their indexes. They get their points later.
    fn make_parts(&self, placed: &Placed, meta: &Value) -> ApiResult<()> {
        let config = &meta["config"];
        self.tell(placed, far::CREATE, |_, q| (config.clone(), placed.count()).put(q))?;
        for (field, spec) in meta["schema"].as_object().into_iter().flatten() {
            self.tell(placed, far::SCHEMA, |_, q| {
                put_text(field, q);
                Some(spec.clone()).put(q);
            })?;
        }
        Ok(())
    }

    pub fn change_aliases(&self, actions: &Value) -> ApiResult<()> {
        let _admin = self.admin.lock();
        let mut aliases = self.aliases.read().clone();
        for a in actions.as_array().ok_or_else(|| bad("`actions` must be a list"))? {
            let text =
                |v: &Value| v.as_str().map(String::from).ok_or_else(|| bad("alias action is incomplete"));
            let missing = |n: &str| ApiError::NotFound(format!("Not found: Alias {n} does not exists!"));
            if let Some(x) = a.get("create_alias") {
                let (to, name) = (text(&x["collection_name"])?, text(&x["alias_name"])?);
                let all = self.collections.read();
                if !all.contains_key(&to) || to.starts_with(HIDDEN) {
                    return Err(ApiError::NotFound(format!("Not found: Collection `{to}` doesn't exist!")));
                }
                if all.contains_key(&name) {
                    return Err(ApiError::Conflict(format!(
                        "Wrong input: Collection `{name}` already exists!"
                    )));
                }
                check_name(&name)?;
                aliases.insert(name, to);
            } else if let Some(x) = a.get("delete_alias") {
                let name = text(&x["alias_name"])?;
                aliases.remove(&name).ok_or_else(|| missing(&name))?;
            } else if let Some(x) = a.get("rename_alias") {
                let old = text(&x["old_alias_name"])?;
                let to = aliases.remove(&old).ok_or_else(|| missing(&old))?;
                let new = text(&x["new_alias_name"])?;
                check_name(&new)?;
                aliases.insert(new, to);
            } else {
                return Err(bad("unknown alias action"));
            }
        }
        let _kept = self.write(vec![Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap())])?;
        crash_point("aliases-before-visible");
        *self.aliases.write() = aliases;
        Ok(())
    }

    /// `spec` is None to remove the entry.
    pub fn set_schema(&self, name: &str, field: &str, spec: Option<&Value>) -> ApiResult<u64> {
        check_path(field)?;
        check_depth(&spec.into_iter().collect::<Vec<_>>())?;
        spec.map(Field::new).transpose()?;
        let c = self.get(name)?;
        let _on = c.placed.as_ref().map(|_| self.hold.read());
        let _one = c.placed.as_ref().map(|p| p.settings.lock());
        if let Some(placed) = &c.placed {
            self.tell(placed, far::SCHEMA, |_, q| {
                put_text(field, q);
                spec.cloned().put(q);
            })?;
        }
        self.set_schema_of(&c, name, field, spec, &|| Ok(()))
    }

    pub(crate) fn set_schema_of(
        &self,
        c: &Arc<Collection>,
        name: &str,
        field: &str,
        spec: Option<&Value>,
        still: Still,
    ) -> ApiResult<u64> {
        let turn = if spec.is_some() { self.turn() } else { None };
        let _changes = self.lock(c, name)?;
        still()?;
        let real = self.name_of(c)?;
        let more = if spec.is_some() { c.held().slots() * 64 } else { 0 };
        let _claim = self.claim(turn, more, more)?;
        // Searches go on while the index is built. Changes wait for the lock above.
        let build = |part: &RwLock<Inner>| -> ApiResult<_> {
            let Some(new) = spec.map(Field::new).transpose()? else { return Ok(None) };
            let index = part.read().build_index(field, new);
            Ok(Some(index.map_err(|e| ApiError::Outside(format!("the index cannot be built: {e}")))?))
        };
        let new = c.parts.iter().map(build).collect::<ApiResult<_>>()?;
        let old = c.put_schema(field, new);
        let written = self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        if let Err(e) = written {
            c.put_schema(field, old);
            return Err(e);
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    /// The own name. An alias can point to another collection from one moment to the next.
    fn name_of(&self, c: &Arc<Collection>) -> ApiResult<String> {
        let all = self.collections.read();
        let own = all.iter().find(|(_, x)| Arc::ptr_eq(x, c)).map(|(n, _)| n.clone());
        own.ok_or_else(|| ApiError::NotFound("Not found: the collection was just replaced".into()))
    }

    /// The right to hand over the next change of points.
    fn enter<'a>(&self, c: &'a Collection, name: &str) -> ApiResult<Entry<'a, Durable>> {
        let entry = c.gate.enter();
        if c.gate.is_closed() {
            return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")));
        }
        Ok(entry)
    }

    /// The collection for one change alone. All changes before are visible.
    fn lock<'a>(&self, c: &'a Collection, name: &str) -> ApiResult<Quiet<'a, Durable>> {
        Ok(self.enter(c, name)?.quiet())
    }

    /// Durable first, visible second. Searches are not blocked while syncing, and other changes
    /// of the collection can join the same sync, see `gate`.
    pub fn update(&self, name: &str, update: Update) -> ApiResult<u64> {
        let again = update.repeats();
        self.update_or_ask_again(name, update, again)
    }

    /// If the write fails with standbys and may be repeated (`again`), the error lets the relay
    /// do that at the next leader. Otherwise the client has to look whether it was carried out.
    fn update_or_ask_again(&self, name: &str, update: Update, again: bool) -> ApiResult<u64> {
        let c = self.get(name)?;
        match &c.placed {
            Some(placed) => self.update_far(&c, placed, name, update, again),
            None => self.update_here(&c, name, update, again),
        }
    }

    /// A change of a part, sent by the cell that has the collection.
    pub(crate) fn change_part(&self, name: &str, update: Update, again: bool) -> ApiResult<u64> {
        self.update_here(&*self.hidden(name)?, name, update, again)
    }

    /// Sends each part its own points. The parts store them independently of each other, so after
    /// an error some may have them. Mistakes in the request are found before that.
    fn update_far(
        &self,
        c: &Collection,
        placed: &Placed,
        name: &str,
        mut update: Update,
        again: bool,
    ) -> ApiResult<u64> {
        update.check(&c.parts[0].read())?;
        // Later, this server may lead again, but others can have moved the parts meanwhile.
        let led = self.front_term()?.1;
        // A move waits for all changes that have begun, and the others wait for it.
        let _moves = placed.enter()?;
        if c.gate.is_closed() {
            return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")));
        }
        if !self.collections.read().values().any(|x| std::ptr::eq(&**x, c)) {
            return Err(ApiError::Standby);
        }
        if let Update::SetVectors(list, _) = &update {
            let ids: Vec<PointId> = list.iter().map(|p| p.0).collect();
            let find = || Ok(c.read().find(&ids).iter().position(Option::is_none));
            let missing = crate::limits::run_for(crate::limits::USUAL, find).0;
            // Without memory to look for them, this is like new data that does not fit.
            let missing = missing.map_err(|e| match (e, memory::short(0)) {
                (ApiError::BadRequest(_), Some((used, limit))) => Error::Memory(used, limit).into(),
                (e, _) => e,
            })?;
            if let Some(i) = missing {
                let m = format!("Not found: No point with id {} found", ids[i].json());
                return Err(ApiError::NotFound(m));
            }
        }
        let own = update.split(placed.count());
        let asked: Vec<usize> =
            (0..own.len()).filter(|i| !update.names_points() || !own[*i].is_empty()).collect();
        let cells = placed.link(self.cells.get())?;
        let on = self.hold.read();
        let one = |n: usize| {
            let i = asked[n];
            cells.change_in(led, placed.cell(i), &placed.name(i), (far::CHANGE, again), &|q| {
                update.put_for(&own[i], q);
                again.put(q);
            })
        };
        let done = crate::limits::beside(asked.len(), one);
        drop(on);
        let some = done.iter().any(Result::is_ok);
        // If a part says that nothing was tried, others can still have done something.
        let nothing = done.iter().all(|d| matches!(d, Err(ApiError::Standby)));
        done.into_iter().collect::<ApiResult<()>>().map_err(|e| match e {
            ApiError::Outside(m) if some => {
                ApiError::Outside(format!("{m}. Other parts of the collection have stored their points"))
            }
            // The relay would send all of it again.
            ApiError::Standby if !nothing && !again => ApiError::Outside(
                "the leader changed. Some parts of the collection have stored their points, others not"
                    .into(),
            ),
            e => e,
        })?;
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    fn update_here(&self, c: &Collection, name: &str, update: Update, again: bool) -> ApiResult<u64> {
        // These make points smaller, so they are welcome when memory is short.
        let grows = !matches!(
            update,
            Update::DeletePayload(..) | Update::ClearPayload(_) | Update::DeleteVectors(..)
        );
        let kind = Kind { plain: update.is_plain(), grows, again };
        self.carry_out(c, name, kind, || {
            let changes = c.held().changes(update)?;
            for x in changes.iter().flatten() {
                if let Change::Put(p) | Change::Payload(p) | Change::Follow(p) = x {
                    check_depth(&p.payload.values().collect::<Vec<_>>())?;
                }
            }
            Ok(changes)
        })
    }

    /// Stores points of a part that comes from another cell, exactly as they are there.
    pub(crate) fn fill_part(&self, name: &str, points: Vec<Point>) -> ApiResult<()> {
        let c = self.hidden(name)?;
        let kind = Kind { plain: true, grows: true, again: true };
        self.carry_out(&c, name, kind, || {
            let inner = c.parts[0].read();
            points.iter().try_for_each(|p| inner.check_point(p))?;
            Ok(vec![points.into_iter().map(Change::Put).collect()])
        })?;
        Ok(())
    }

    /// `changes` works out what to do, for each part its own, while no other change can begin.
    fn carry_out(
        &self,
        c: &Collection,
        name: &str,
        Kind { plain, grows, again }: Kind,
        changes: impl FnOnce() -> ApiResult<Vec<Vec<Change>>>,
    ) -> ApiResult<u64> {
        let entry = match c.share {
            0 => self.enter(c, name)?,
            _ => match c.gate.enter_within(SHORTLY) {
                None => return Err(ApiError::Outside(far::OCCUPIED.into())),
                Some(_) if c.gate.is_closed() => {
                    return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")))
                }
                Some(entry) => entry,
            },
        };
        if !plain {
            // It would be worked out from points that others are about to replace.
            entry.settle();
        }
        let changes = changes()?;
        let number = || c.operations.fetch_add(1, Ordering::Relaxed);
        if changes.iter().all(|own| own.is_empty()) {
            return Ok(number());
        }
        let ops = changes.iter().flatten().map(|x| match x {
            Change::Put(p) | Change::Payload(p) | Change::Follow(p) => {
                Op::Put(point_key(c.number, p.id), c.encode(p))
            }
            Change::Delete(id) => Op::Delete(point_key(c.number, *id)),
        });
        let ops: Vec<Op> = ops.collect();
        if grows && ops.iter().any(|op| matches!(op, Op::Put(..))) && memory::short(0).is_some() {
            // Points that were deleted before may make enough room.
            let _hold = c.gate.hold();
            c.compact(true, false);
        }
        let sent = self.hand_over(ops, grows.then_some(0), &|| entry.settle())?;
        // The numbers follow the log.
        let number = number();
        let ticket = entry.leave();
        crash_point("handed-over");
        let written = sent.pending.wait();
        crash_point("written-before-visible");
        let Kept { _engine, _change, memory } = sent.kept;
        let change = written.is_ok().then_some(Durable { changes, _memory: memory });
        // After a failure as well: the ones behind it wait for this one.
        ticket.finish(change, |ready| {
            c.show(ready);
            c.compact(memory::short(0).is_some(), false);
        });
        written.map_err(|e| match e {
            Error::Io(why) if again && self.ha.is_some() => Error::Stopped(why),
            e => e,
        })?;
        crash_point("visible-before-answer");
        Ok(number)
    }
}

impl Db {
    /// Carries out several updates, one after the other.
    pub fn update_all(&self, name: &str, all: Vec<Update>) -> ApiResult<Vec<u64>> {
        let (again, total) = (Update::all_repeat(&all), all.len());
        let mut done = Vec::new();
        for update in all {
            let one = self.update_or_ask_again(name, update, again);
            done.push(one.map_err(|e| match e {
                // The relay would begin with the first one again.
                ApiError::Standby | ApiError::Storage(Error::Fenced | Error::Stopped(_))
                    if !again && !done.is_empty() && self.ha.is_some() =>
                {
                    let n = done.len();
                    let why = format!("the leader changed after {n} of {total} operations were carried out");
                    ApiError::Storage(Error::Io(why))
                }
                e => e,
            })?);
        }
        Ok(done)
    }
}

/// Moves payloads between memory and files, and saves room. Searches and changes go on.
fn payloads(part: &RwLock<Inner>) {
    loop {
        let (job, generation) = {
            let inner = part.read();
            (inner.payload_job(), inner.generation)
        };
        let Some(job) = job else { return };
        let moved = job.run();
        let mut inner = write_soon(part);
        if inner.generation == generation {
            inner.payloads_moved(moved);
        }
    }
}

/// Parts, generations and vector names whose files were looked at.
type Tried = HashSet<(String, u64, String)>;

/// So many steps a part gets for its search index before the next part has its turn.
const STEPS: usize = 8;

/// Reads the stored search indexes of one part. The files of indexes that were given up go.
fn restore(db: &Weak<Db>, c: &Collection, number: usize, dir: &Path, tried: &mut Tried) {
    let (part, owner) = (&c.parts[number], &c.owner(number));
    let (wanted, generation, outdated) = {
        let inner = part.read();
        (inner.graphs_wanted(), inner.generation, inner.any_outdated())
    };
    if outdated {
        let names = write_soon(part).graphs_outdated();
        // Standbys read the files of the leader and leave them alone.
        if db.upgrade().is_some_and(|db| db.owns_files()) {
            names.iter().for_each(|name| stored::remove(dir, owner, name));
        }
    }
    for name in wanted {
        if tried.insert((owner.clone(), generation, name.clone())) {
            let start = std::time::Instant::now();
            if let Some((g, generation)) = stored::load(dir, owner, part, &name) {
                let (all, open) = (g.slots, g.open.len());
                let used = write_soon(part).graph_restore(&name, g, generation);
                if used {
                    println!("search index of {all} points read in {:.1?}, {open} to add", start.elapsed());
                }
                memory::give_back();
            }
        }
    }
}

/// Work on the indexes and caches of one part, with some steps for its search index. None if
/// the storage was closed, else whether more steps are left.
fn tend(
    db: &Weak<Db>,
    c: &Collection,
    number: usize,
    dir: &Path,
    tried: &mut Tried,
    threads: usize,
) -> Option<bool> {
    restore(db, c, number, dir, tried);
    let (part, owner) = (&c.parts[number], &c.owner(number));
    let grown = {
        let inner = part.read();
        // An index in the middle of its steps is stored when they are done.
        if inner.index_begun() {
            Vec::new()
        } else {
            inner.graphs_grown()
        }
    };
    for name in grown {
        let db = db.upgrade()?;
        if !db.leads_now() && !db.is_alone_here() {
            break;
        }
        if db.tight().is_some() {
            // It can be built again; the points cannot.
            write_soon(part).graph_is_left(&name);
            continue;
        }
        let leads = || db.owns_files();
        match stored::save(dir, owner, part, &name, &leads) {
            Ok(true) => write_soon(part).graph_is_stored(&name),
            Ok(false) => {}
            Err(e) => {
                eprintln!("search index: {e}; it will be built again after a restart");
                write_soon(part).graph_is_left(&name);
            }
        }
    }
    payloads(part);
    let short = memory::short(0).is_some();
    for _ in 0..STEPS {
        // Changes wait for one step at a time.
        let _hold = c.gate.hold();
        let inner = part.read();
        if short || c.gate.is_closed() || !inner.needs_mending() {
            break;
        }
        inner.mend(threads);
    }
    if number == 0 && (short || c.outdated() || c.can_leave()) {
        let _hold = c.gate.hold();
        if !c.gate.is_closed() {
            c.compact(short, true);
        }
    }
    let (begun, due) = {
        let inner = part.read();
        (inner.index_begun(), inner.index_due())
    };
    // While points are added all the time, the steps still come to an end: nodes for the next
    // ones are reserved after the index was stored.
    if !begun {
        if !due {
            return Some(false);
        }
        // Searches that overlap all the time never leave the lock free, so a try is not enough.
        write_soon(part).index_reserve();
    }
    for _ in 0..STEPS {
        // Changes would shift the slots, so hold them off for one step.
        let _hold = c.gate.hold();
        let done = part.read().index_step(threads);
        if c.gate.is_closed() || done.is_empty() {
            return Some(false);
        }
        write_soon(part).index_commit(done, threads);
    }
    Some(true)
}

/// A turn for every part of all collections. None if the storage was closed, else whether steps
/// are left for any of them.
fn round(
    db: &Weak<Db>,
    all: &[Arc<Collection>],
    dir: &Path,
    tried: &mut Tried,
    threads: usize,
) -> Option<bool> {
    // Reading a stored index takes moments, so none of them waits while another one is built.
    for c in all {
        (0..c.parts.len()).for_each(|part| restore(db, c, part, dir, tried));
    }
    let mut left = false;
    for c in all {
        for part in 0..c.parts.len() {
            left |= tend(db, c, part, dir, tried, threads)?;
        }
    }
    Some(left)
}

fn index_loop(db: Weak<Db>) {
    let threads = std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).clamp(1, 16));
    let mut tried = Tried::new();
    let mut told: Option<Instant> = None;
    while let Some(strong) = db.upgrade() {
        if let Some((used, limit)) = memory::short(0) {
            // A standby takes over every change however little is left, so somebody has to know.
            if told.is_none_or(|at| at.elapsed() > Duration::from_secs(600)) {
                eprintln!("memory is short: {} of {} MB are in use", used >> 20, limit >> 20);
                told = Some(Instant::now());
            }
        }
        let all: Vec<_> = strong.collections.read().values().cloned().collect();
        let dir = strong.dir.clone();
        drop(strong);
        match round(&db, &all, &dir, &mut tried, threads) {
            None => return,
            Some(true) => {}
            Some(false) => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::Access;
    use crate::fsio;
    use crate::ha::Settings;
    use std::os::unix::fs::FileExt;
    use std::sync::atomic::Ordering::SeqCst;

    /// The file comes from a client. If it names the parts of another collection, nothing happens
    /// to them.
    #[test]
    fn a_snapshot_gets_parts_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let _ = db.cells.set(Cells::here(&db, 3));
        db.create("c", json!({"vectors": {}, "shard_number": 3})).unwrap();
        let point = |n| Point { id: PointId::Num(n), payload: Default::default(), vectors: Vec::new() };
        let points = (0..50).map(point).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
        let mut raw = Vec::new();
        db.export(Some("c"), &mut raw).unwrap();
        let mut rest = &raw[..];
        let (kind, settings) = frame::read(&mut rest).unwrap().unwrap();
        let mut settings: Value = serde_json::from_slice(&settings).unwrap();
        assert!(settings["placed"].is_null());
        let placed = db.find("c").unwrap().placed.clone().unwrap();
        settings["placed"] = placed.json(&placed.cells());
        let forged = |settings: &Value| {
            let mut raw = Vec::new();
            frame::encode(&mut raw, kind, &serde_json::to_vec(settings).unwrap()).unwrap();
            raw.extend(rest);
            raw
        };
        let count = |name: &str| db.find(name).unwrap().read().count(None);
        db.import(Some("x"), false, &mut &forged(&settings)[..]).unwrap();
        assert_eq!((count("x"), db.parts_held()), (50, 6));
        assert!(db.delete("x").unwrap());
        assert_eq!((count("c"), db.parts_held()), (50, 3));
        // If the file asks for more parts than there can be, the settings say how many there are.
        settings["config"]["shard_number"] = json!(64);
        db.import(Some("y"), false, &mut &forged(&settings)[..]).unwrap();
        let y = db.find("y").unwrap();
        let meta: Value = read_json(&y.meta()).unwrap();
        assert_eq!((count("y"), y.placed.as_ref().unwrap().count()), (50, parts::MOST));
        assert_eq!(meta["config"]["shard_number"], json!(parts::MOST));
    }

    /// Changes of a part wait while a page for a snapshot is read, so one from files is short.
    #[test]
    fn pages_from_files_are_short() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let _ = db.cells.set(Cells::here(&db, 2));
        db.create("c", json!({"vectors": {}, "shard_number": 2, "on_disk_payload": true})).unwrap();
        let fill = json!({"fill": "x".repeat(1000)});
        let payload = fill.as_object().unwrap();
        let point = |n| Point { id: PointId::Num(n), payload: payload.clone(), vectors: Vec::new() };
        let points = (0..1500).map(point).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
        let placed = db.find("c").unwrap().placed.clone().unwrap();
        let (cells, mut found) = (db.cells.get().unwrap(), Vec::new());
        for i in 0..2 {
            let part = db.hidden(&placed.name(i)).unwrap();
            payloads(&part.parts[0]);
            assert!(part.parts[0].read().in_files());
            let mut after = None;
            loop {
                let rows = cells.rows(&placed, i, after, 1000).unwrap();
                assert!(rows.len() <= 200, "{}", rows.len());
                let Some((last, _)) = rows.last() else { break };
                after = Some(*last);
                found.extend(rows.into_iter().map(|r| r.0));
            }
        }
        found.sort_unstable();
        assert!(found == (0..1500).map(PointId::Num).collect::<Vec<_>>());
    }

    /// A second snapshot of a collection in parts does not wait for ever, and one of everything
    /// is complete also if such a collection goes away before it is read.
    #[test]
    fn a_snapshot_waits_for_its_turn_and_begins_again() {
        let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
        let [db, other] = [0, 1].map(|i| Db::open(dirs[i].path()).unwrap());
        let _ = db.cells.set(Cells::here(&db, 3));
        db.create("c", json!({"vectors": {}, "shard_number": 3})).unwrap();
        db.create("one", json!({"vectors": {}, "shard_number": 1})).unwrap();
        let placed = db.find("c").unwrap().placed.clone().unwrap();
        let held = placed.settings.lock();
        let late = db.export(Some("c"), &mut std::io::sink());
        assert!(matches!(late, Err(ApiError::Conflict(m)) if m.contains("`c`")));
        let files = || std::fs::read_dir(&db.snapshots).into_iter().flatten().flatten().count();
        let made = std::thread::scope(|s| {
            let made = s.spawn(|| crate::snapshot::create(&db, None));
            until("the file has begun", || files() > 0);
            // By now, it waits for the collection.
            std::thread::sleep(Duration::from_millis(300));
            assert!(db.delete("c").unwrap());
            drop(held);
            made.join().unwrap().unwrap()
        });
        assert_eq!(files(), 1, "nothing is left of the first try");
        let raw = std::fs::read(db.snapshots.join(made["name"].as_str().unwrap())).unwrap();
        assert_eq!(other.import(None, false, &mut &raw[..]).unwrap(), ["one"]);
    }

    fn until(what: &str, done: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < end, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    type Fault = Box<dyn FnOnce() -> std::io::Result<()> + Send>;

    /// Holds up every sync of the log until the test lets it go.
    #[derive(Default)]
    struct Storage {
        begun: AtomicUsize,
        allowed: AtomicUsize,
        /// What happens at the next sync that goes on.
        fault: Mutex<Option<Fault>>,
    }

    impl Storage {
        fn of(db: &Db) -> Arc<Storage> {
            let storage = Arc::new(Storage::default());
            let own = storage.clone();
            fsio::tests::on_sync(db.dir(), move || {
                let number = own.begun.fetch_add(1, SeqCst) + 1;
                until("nobody lets the sync go on", || own.allowed.load(SeqCst) >= number);
                own.fault.lock().take().map_or(Ok(()), |f| f())
            });
            storage
        }

        /// Waits until so many syncs have begun.
        fn begins(&self, number: usize) {
            until("no sync begins", || self.begun.load(SeqCst) >= number);
        }

        fn allow(&self, more: usize) {
            self.allowed.fetch_add(more, SeqCst);
        }
    }

    /// Many clients fill the disk together. Nothing is lost, and there is room again after some
    /// points were deleted.
    #[test]
    fn a_full_disk_is_noticed_before_many_writers_fill_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let total = 400 << 20;
        let most = Arc::new(AtomicU64::new(0));
        let seen = most.clone();
        fsio::tests::pretend_room(dir.path(), move |dir| {
            let used = fsio::tests::size(dir);
            seen.fetch_max(used, SeqCst);
            (total - used.min(total), total)
        });
        let write = |db: &Db, id: u64| {
            let points = json!([{"id": id, "vector": {}, "payload": {"by": id, "t": "x".repeat(1 << 20)}}]);
            send(db, "PUT", "collections/c/points", json!({"points": points}))
        };
        let written = Mutex::new(Vec::new());
        std::thread::scope(|s| {
            for client in 0..16 {
                let (db, write, written) = (&db, &write, &written);
                s.spawn(move || {
                    for id in (0..1000).map(|n| client * 1000 + n) {
                        match write(db, id) {
                            Ok(_) => written.lock().push(id),
                            Err(ApiError::Storage(Error::Full(_))) => return,
                            Err(e) => panic!("{e:?}"),
                        }
                    }
                    panic!("never refused");
                });
            }
        });
        let used = most.load(SeqCst);
        assert!(used < total, "{} MB were written", used >> 20);
        let written = written.into_inner();
        assert!(written.len() > 60, "refused after {} MB", written.len());
        drop(db);
        let db = opened(dir.path());
        let there: Vec<u64> = {
            let c = db.find("c").unwrap();
            let parts = c.read();
            written.iter().copied().filter(|id| parts.settings().slot(PointId::Num(*id)).is_some()).collect()
        };
        assert_eq!(there, written);
        let gone = &written[..written.len() / 10 * 9];
        send(&db, "POST", "collections/c/points/delete", json!({"points": gone})).unwrap();
        until("there is no room again", || write(&db, 1 << 40).is_ok());
    }

    /// The disk is full in the middle of a collection. What was written of it goes again.
    #[test]
    fn a_restore_that_fails_leaves_no_points_behind() {
        let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let source = opened(from.path());
        let point = |id: u64| json!({"id": id, "vector": {}, "payload": {"t": "x".repeat(2000)}});
        let points: Vec<Value> = (0..3000).map(point).collect();
        send(&source, "PUT", "collections/c/points", json!({"points": points})).unwrap();
        let backup = source.freeze().unwrap();
        let db = Db::open(to.path()).unwrap();
        let total = 10 << 30;
        let most = fsio::reserve(total) + (3 << 20);
        fsio::tests::pretend_room(to.path(), move |dir| (most - fsio::tests::size(dir).min(most), total));
        let r = db.restore(source.dir(), &backup.segments, None, None, false, false);
        assert!(matches!(r, Err(ApiError::Storage(Error::Full(_)))), "{r:?}");
        let (now, mut left) = (db.freeze().unwrap(), 0);
        let mut count = |k: Vec<u8>, v: Option<Vec<u8>>| {
            left += usize::from(k.starts_with(b"p/") && v.is_some());
            Ok(())
        };
        merged(db.dir(), &now.segments, &Default::default(), &mut count).unwrap();
        assert_eq!((left, db.names().len()), (0, 0));
    }

    /// Two collections share what is left of the memory. Each write fits, but not both.
    #[test]
    fn a_write_waits_for_memory_that_is_used_for_a_moment() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        db.create("d", json!({"vectors": {}})).unwrap();
        let storage = Storage::of(&db);
        let limit = 1 << 30;
        let used = limit - memory::reserve(limit) - (3 << 20);
        let write = |name: &'static str| {
            let db = db.clone();
            move || {
                memory::tests::PRETENDED.set(Some((used, limit)));
                // It needs 2 MB on its way.
                let body =
                    json!({"points": [{"id": 1, "vector": {}, "payload": {"t": "x".repeat(1 << 20)}}]});
                send(&db, "PUT", &format!("collections/{name}/points"), body)
            }
        };
        std::thread::scope(|s| {
            let first = s.spawn(write("c"));
            storage.begins(1);
            let others = ["c", "d"].map(|name| s.spawn(write(name)));
            std::thread::sleep(Duration::from_millis(100));
            assert!(others.iter().all(|t| !t.is_finished()), "refused, or accepted without room");
            assert!(on_the_way(&db) < 3 << 20);
            storage.allow(3);
            first.join().unwrap().unwrap();
            others.into_iter().for_each(|t| drop(t.join().unwrap().unwrap()));
        });
        assert_eq!(on_the_way(&db), 0);
    }

    /// A change that names very many points of several cells. What is in the way is the memory, and
    /// a client that is told of a mistake would drop it.
    #[test]
    fn a_change_of_many_points_is_no_mistake_when_memory_is_in_the_way() {
        use crate::limits::{borrow, run, run_patiently, ALONE};
        let _alone = ALONE.lock();
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let _ = db.cells.set(Cells::here(&db, 2));
        db.create("far", json!({"vectors": {"v": {"size": 1, "distance": "Dot"}}, "shard_number": 2}))
            .unwrap();
        // The question to each part has more than 1 MB.
        let points: Vec<Value> = (0..260_000).map(|i| json!({"id": i, "vector": {"v": [1.0]}})).collect();
        let points = json!({"points": points});
        // As a server does it: the first try uses up the body.
        let change = || {
            let mut body = Some(points.clone());
            let once = || send(&db, "PUT", "collections/far/points/vectors", body.take().unwrap_or_default());
            run_patiently(false, None, once).0
        };
        // Others have nearly all the memory for answers.
        let (busy, held) = run(true, || {
            let _kept = (borrow(200 << 20), borrow(100 << 20));
            Ok(std::thread::scope(|s| s.spawn(change).join().unwrap()))
        });
        let busy = busy.unwrap();
        assert!(matches!(busy, Err(ApiError::Busy(_))), "{busy:?}");
        drop(held);
        // The process has no more memory to give.
        memory::tests::PRETENDED.set(Some((500 << 20, 512 << 20)));
        let short = change();
        memory::tests::PRETENDED.set(None);
        assert!(matches!(short, Err(ApiError::Storage(Error::Memory(..)))), "{short:?}");
        // The request itself is understood.
        let r = change();
        assert!(matches!(&r, Err(ApiError::NotFound(m)) if m.contains("No point with id")), "{r:?}");
    }

    /// The second write waits for the sync of the first one and is not in the file yet when the
    /// third one asks for room.
    #[test]
    fn writes_on_their_way_take_up_room_on_the_disk() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
        let total = 10 << 30;
        let most = fsio::reserve(total) + (5 << 19);
        fsio::tests::pretend_room(dir.path(), move |dir| (most - fsio::tests::size(dir), total));
        let write = |id: u64| {
            let db = db.clone();
            move || {
                let body =
                    json!({"points": [{"id": id, "vector": {}, "payload": {"t": "x".repeat(1 << 20)}}]});
                send(&db, "PUT", "collections/c/points", body)
            }
        };
        std::thread::scope(|s| {
            let first = s.spawn(write(1));
            storage.begins(1);
            let second = s.spawn(write(2));
            until("it is not on its way", || c.gate.handed() == 2);
            // It tidies up first, which waits for the others.
            let third = s.spawn(write(3));
            std::thread::sleep(Duration::from_millis(50));
            storage.allow(10);
            first.join().unwrap().unwrap();
            second.join().unwrap().unwrap();
            let third = third.join().unwrap();
            assert!(matches!(third, Err(ApiError::Storage(Error::Full(_)))), "{third:?}");
        });
    }

    fn send(db: &Db, method: &str, path: &str, body: Value) -> ApiResult<Value> {
        let path: Vec<&str> = path.split('/').collect();
        crate::api::handle(db, &Access::Full, method, &path, &[], body)
    }

    /// Writes points that say who wrote them.
    fn put(db: &Db, ids: &[u64], by: u64) -> ApiResult<Value> {
        let points: Vec<Value> =
            ids.iter().map(|id| json!({"id": id, "vector": {}, "payload": {"by": by}})).collect();
        send(db, "PUT", "collections/c/points", json!({"points": points}))
    }

    fn opened(dir: &Path) -> Arc<Db> {
        let db = Db::open(dir).unwrap();
        if db.find("c").is_err() {
            db.create("c", json!({"vectors": {"v": {"size": 1, "distance": "Dot"}}})).unwrap();
        }
        db
    }

    type Stored = (Map<String, Value>, Vec<(String, Vector)>);

    fn contents(db: &Db) -> BTreeMap<PointId, Stored> {
        let c = db.find("c").unwrap();
        let parts = c.read();
        let inner = parts.settings();
        let all = inner.scan(None, None).map(|s| inner.point(s));
        all.map(|p| (p.id, (p.payload, p.vectors))).collect()
    }

    fn by(db: &Db, id: u64) -> Option<u64> {
        contents(db).get(&PointId::Num(id)).map(|p| p.0["by"].as_u64().unwrap())
    }

    fn on_the_way(db: &Db) -> usize {
        db.on_the_way.load(SeqCst)
    }

    #[test]
    fn writes_of_one_collection_share_a_sync() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
        std::thread::scope(|s| {
            let db = &db;
            let mut all = vec![s.spawn(move || put(db, &[0], 0))];
            storage.begins(1);
            all.extend((1..=20).map(|n| s.spawn(move || put(db, &[n % 4, 100 + n], n))));
            until("they wait for each other", || c.gate.handed() == 21);
            assert!(contents(db).is_empty(), "nothing is durable yet");
            assert!(on_the_way(db) > 21 * 100);
            storage.allow(2);
            let number = |v: Value| v["operation_id"].as_u64().unwrap();
            let numbers: Vec<u64> = all.into_iter().map(|t| number(t.join().unwrap().unwrap())).collect();
            for id in 0..4u64 {
                // The numbers follow the log: the highest one has written last.
                let last = (0..=20).filter(|n| n % 4 == id).max_by_key(|n| numbers[*n as usize]);
                assert_eq!(by(db, id), last);
            }
        });
        assert_eq!((storage.begun.load(SeqCst), on_the_way(&db)), (2, 0));
        let seen = contents(&db);
        assert_eq!(seen.len(), 24);
        drop((c, db));
        assert_eq!(contents(&opened(dir.path())), seen);
    }

    /// Each of these changes finds a point that is not visible yet when it arrives.
    #[test]
    fn a_change_that_depends_on_others_sees_them() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let storage = Storage::of(&db);
        let old = json!({"must": [{"key": "by", "match": {"value": 1}}]});
        let point = |by: u64| json!([{"id": 7, "vector": {}, "payload": {"by": by}}]);
        let ids = json!([7]);
        let cases = [
            ("POST", "/payload", json!({"payload": {"x": 1}, "points": ids}), Some(json!({"by": 1, "x": 1}))),
            ("POST", "/payload", json!({"payload": {"x": 1}, "filter": old}), Some(json!({"by": 1, "x": 1}))),
            ("PUT", "/payload", json!({"payload": {"x": 1}, "points": ids}), Some(json!({"x": 1}))),
            ("POST", "/payload/delete", json!({"keys": ["by"], "points": ids}), Some(json!({}))),
            ("POST", "/payload/clear", json!({"points": ids}), Some(json!({}))),
            ("POST", "/delete", json!({"points": ids}), None),
            ("POST", "/delete", json!({"filter": old}), None),
            (
                "PUT",
                "/vectors",
                json!({"points": [{"id": 7, "vector": {"v": [5.0]}}]}),
                Some(json!({"by": 1})),
            ),
            ("PUT", "", json!({"points": point(2), "update_mode": "update_only"}), Some(json!({"by": 2}))),
            ("PUT", "", json!({"points": point(2), "update_filter": old}), Some(json!({"by": 2}))),
            ("PUT", "", json!({"points": point(2), "update_mode": "insert_only"}), Some(json!({"by": 1}))),
        ];
        let mut syncs = 0;
        for (method, path, body, want) in cases {
            let name = format!("{method} {path} {body}");
            std::thread::scope(|s| {
                let db = &db;
                let first = s.spawn(move || put(db, &[7], 1));
                storage.begins(syncs + 1);
                let second = s.spawn(move || send(db, method, &format!("collections/c/points{path}"), body));
                std::thread::sleep(Duration::from_millis(50));
                assert!(!second.is_finished(), "{name}: the answer came before the point was there");
                // The first one, and the second one if it changes something.
                storage.allow(2);
                first.join().unwrap().unwrap();
                second.join().unwrap().unwrap();
            });
            let found = contents(&db).remove(&PointId::Num(7));
            assert_eq!(found.as_ref().map(|p| Value::Object(p.0.clone())), want, "{name}");
            assert_eq!(found.is_some_and(|p| !p.1.is_empty()), path == "/vectors", "{name}");
            // The next case begins without the point.
            storage.allow(100);
            send(&db, "POST", "collections/c/points/delete", json!({"points": ids})).unwrap();
            syncs = storage.begun.load(SeqCst);
            storage.allowed.store(syncs, SeqCst);
        }
    }

    /// Ten writes share a sync that fails, and only so many of them are in the file. With a
    /// `hole`, those after the next one are there as well.
    fn fails_together(part: usize, hole: bool) {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
        storage.allow(1);
        put(&db, &[0], 100).unwrap();
        std::thread::scope(|s| {
            let db = &db;
            let durable = s.spawn(move || put(db, &[1], 101));
            storage.begins(2);
            let all: Vec<_> = (0..10).map(|n| s.spawn(move || put(db, &[0, 10 + n], n))).collect();
            until("they wait for each other", || c.gate.handed() == 12);
            storage.allow(1);
            storage.begins(3);
            durable.join().unwrap().unwrap();
            let (log, start) = db.status().unwrap().at();
            let log = dir.path().join(log);
            *storage.fault.lock() = Some(Box::new(move || {
                let log = std::fs::OpenOptions::new().write(true).open(log)?;
                let added = log.metadata()?.len() - start;
                // They all have the same size.
                let at = start + added / 10 * part as u64;
                if hole {
                    log.write_all_at(&vec![0; added as usize / 10], at)?;
                } else {
                    log.set_len(at)?;
                }
                Err(std::io::Error::other("on purpose"))
            }));
            storage.allow(100);
            for t in all {
                let r = t.join().unwrap();
                assert!(matches!(r, Err(ApiError::Storage(Error::Io(_)))), "{r:?}");
            }
        });
        assert!(matches!(put(&db, &[2], 102), Err(ApiError::Storage(Error::Stopped(_)))));
        assert_eq!((contents(&db).len(), by(&db, 0), by(&db, 1)), (2, Some(100), Some(101)));
        assert_eq!(on_the_way(&db), 0);
        // Nobody waits for ever after a failure.
        drop(c.gate.quiet());
        drop((c, db));
        let db = opened(dir.path());
        let there: Vec<u64> = (0..10).filter(|n| by(&db, 10 + n) == Some(*n)).collect();
        assert_eq!(there.len(), part);
        assert_eq!(by(&db, 1), Some(101));
        let last = by(&db, 0).unwrap();
        assert!(if there.is_empty() { last == 100 } else { there.contains(&last) }, "{last}: {there:?}");
    }

    #[test]
    fn a_sync_that_fails_takes_all_of_its_writes_with_it() {
        for part in [0, 1, 4, 9, 10] {
            fails_together(part, false);
        }
        for part in [0, 1, 4, 9] {
            fails_together(part, true);
        }
    }

    #[test]
    fn a_new_leader_during_a_sync_ends_all_of_its_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
        storage.allow(1);
        put(&db, &[0], 100).unwrap();
        let next = Arc::new(Mutex::new(None));
        std::thread::scope(|s| {
            let db = &db;
            let mut all = vec![s.spawn(move || put(db, &[0, 10], 0))];
            storage.begins(2);
            all.extend((1..5).map(|n| s.spawn(move || put(db, &[0, 10 + n], n))));
            until("they wait for each other", || c.gate.handed() == 6);
            let (dir, next) = (dir.path().to_path_buf(), next.clone());
            *storage.fault.lock() = Some(Box::new(move || {
                *next.lock() = Some(Engine::open(dir, Options::default()));
                Ok(())
            }));
            storage.allow(100);
            for t in all {
                let r = t.join().unwrap();
                assert!(matches!(r, Err(ApiError::Storage(Error::Fenced))), "{r:?}");
            }
        });
        assert_eq!((contents(&db).len(), by(&db, 0)), (1, Some(100)));
        // The first of them was in the log when the next leader read it, the others came later.
        let next = next.lock().take().unwrap().unwrap();
        let there = |id| next.get(&point_key(c.number, PointId::Num(id))).is_some();
        assert_eq!([0, 10, 11, 12, 13, 14].map(there), [true, true, false, false, false, false]);
    }

    #[test]
    fn only_what_does_the_same_again_is_repeated() {
        let filter = || Filter::parse(Some(&json!({"must": [{"key": "a", "match": {"value": 1}}]}))).unwrap();
        let (some, few) = (|| Selector::Filter(filter().unwrap()), || Selector::Ids(vec![PointId::Num(1)]));
        let put = |mode, only| Update::Upsert { points: Vec::new(), mode, only };
        let set = |to| Update::SetPayload { payload: Map::new(), at: None, replace: false, to };
        for (update, again) in [
            (put(Mode::Upsert, None), true),
            (put(Mode::InsertOnly, None), true),
            (put(Mode::UpdateOnly, None), true),
            (put(Mode::Upsert, filter()), false),
            (Update::Delete(few()), true),
            (Update::Delete(some()), false),
            (set(few()), true),
            (set(some()), false),
            (Update::DeletePayload(Vec::new(), few()), true),
            (Update::ClearPayload(some()), false),
            (Update::SetVectors(Vec::new(), None), true),
            (Update::SetVectors(Vec::new(), filter()), false),
            (Update::DeleteVectors(Vec::new(), some()), false),
        ] {
            assert_eq!(update.repeats(), again);
            assert_eq!(Update::all_repeat(&[update]), again);
        }
        assert!(Update::all_repeat(&[put(Mode::Upsert, None), Update::Delete(few())]));
        assert!(!Update::all_repeat(&[set(few()), put(Mode::InsertOnly, None)]));
    }

    /// With standbys, the relay repeats what fails with `Stopped`. Nothing is called a success.
    #[test]
    fn a_failed_sync_is_repeated_only_where_that_is_right() {
        let dir = tempfile::tempdir().unwrap();
        let (address, grpc) = ("a:1".to_string(), "a:2".to_string());
        let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(1) }));
        let db = Db::join(dir.path(), ha, "a").unwrap();
        until("it does not lead", || db.leads_now());
        db.create("c", json!({"vectors": {}})).unwrap();
        put(&db, &[1], 1).unwrap();
        let storage = Storage::of(&db);
        storage.allow(1000);
        let body = json!({"filter": {"must": [{"key": "by", "match": {"value": 1}}]}, "payload": {"x": 1}});
        for repeats in [true, false] {
            *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
            let failed = if repeats {
                put(&db, &[2], 2)
            } else {
                send(&db, "POST", "collections/c/points/payload", body.clone())
            };
            let error = failed.unwrap_err();
            let maybe = matches!(error, ApiError::Storage(Error::Stopped(_)));
            assert!(
                maybe == repeats && (maybe || matches!(error, ApiError::Storage(Error::Io(_)))),
                "{error:?}"
            );
            // It reads the data again and leads again.
            until("it goes on leading", || !db.still_leads());
            until("it does not lead again", || db.still_leads() && put(&db, &[2], 2).is_ok());
        }
        assert_eq!((by(&db, 1), by(&db, 2)), (Some(1), Some(2)));
    }

    /// A single instance has nobody who takes over, so a writer that failed is a reason to start
    /// it again. Searches go on until then.
    #[test]
    fn a_single_instance_whose_writer_failed_needs_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1], 100).unwrap();
        assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
        let storage = Storage::of(&db);
        storage.allow(1000);
        *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
        assert!(matches!(put(&db, &[2], 101), Err(ApiError::Storage(Error::Io(_)))));
        assert!(db.writes_stopped().is_some() && !db.found_damage());
        until("no restart is wanted", || db.needs_restart(Duration::ZERO));
        assert!(!db.needs_restart(Duration::from_secs(60)));
        assert!(matches!(put(&db, &[3], 102), Err(ApiError::Storage(Error::Stopped(_)))));
        assert_eq!((by(&db, 1), by(&db, 2)), (Some(100), None));
        assert_eq!(db.what_now(), "Reads still work; restart after fixing the storage");
    }

    /// With standbys nothing asks for a restart: the instance reads the data again and leads on.
    #[test]
    fn an_instance_with_standbys_needs_no_restart_after_a_failed_write() {
        let dir = tempfile::tempdir().unwrap();
        let (address, grpc) = ("a:1".to_string(), "a:2".to_string());
        let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(1) }));
        let db = Db::join(dir.path(), ha, "a").unwrap();
        until("it does not lead", || db.leads_now());
        db.create("c", json!({"vectors": {}})).unwrap();
        put(&db, &[1], 1).unwrap();
        let storage = Storage::of(&db);
        storage.allow(1000);
        *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
        assert!(put(&db, &[2], 2).is_err());
        assert!(!db.needs_restart(Duration::ZERO));
        until("it does not lead again", || db.still_leads() && put(&db, &[2], 2).is_ok());
        assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
        assert_eq!(db.what_now(), "It is unknown whether the request was carried out");
        assert_eq!((by(&db, 1), by(&db, 2)), (Some(1), Some(2)));
    }

    fn names(dir: &Path) -> Vec<std::ffi::OsString> {
        let mut all: Vec<_> = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().file_name()).collect();
        all.sort();
        all
    }

    /// A start empties the cache. One that is the data directory, or the copy of one, stops the
    /// start instead, and nothing is removed.
    #[test]
    fn a_cache_that_holds_data_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let db = opened(&data);
        put(&db, &[1], 100).unwrap();
        drop(db);
        std::fs::create_dir_all(data.join("cache")).unwrap();
        let before = names(&data);
        let manifest = before.iter().rfind(|n| n.to_string_lossy().starts_with("manifest-")).unwrap();
        let refused = |cache: &Path| {
            let all = names(cache);
            let e = Db::with_cache(&data, None, "", cache.to_path_buf()).err().expect("it is refused");
            assert!(matches!(&e, Error::Setting(m) if m.contains("GRAURI_CACHE")), "{e}");
            assert_eq!(names(cache), all);
        };
        refused(&data);
        refused(&data.join("cache/.."));
        for name in [manifest.as_os_str(), "OWNER".as_ref()] {
            let copy = tempfile::tempdir().unwrap();
            std::fs::copy(data.join(name), copy.path().join(name)).unwrap();
            std::fs::write(copy.path().join("seg-1"), b"points").unwrap();
            refused(copy.path());
        }
        assert_eq!(names(&data), before);
        let snapshots = tempfile::tempdir().unwrap();
        std::fs::write(snapshots.path().join("full-snapshot-1.snapshot"), b"points").unwrap();
        refused(snapshots.path());
        // A cache of its own is emptied as before.
        let own = tempfile::tempdir().unwrap();
        std::fs::write(own.path().join("old"), b"x").unwrap();
        assert!(Db::with_cache(&data, None, "", own.path().to_path_buf()).is_ok());
        assert!(names(own.path()).is_empty());
        assert_eq!(by(&opened(&data), 1), Some(100));
    }

    /// Changes one bit in the middle of the newest segment.
    fn damage(dir: &Path) {
        let segment = read_manifest(dir, None).unwrap().unwrap().segments.pop().unwrap();
        let file = std::fs::OpenOptions::new().read(true).write(true).open(dir.join(segment)).unwrap();
        let (mut byte, at) = ([0], file.metadata().unwrap().len() / 2);
        file.read_exact_at(&mut byte, at).unwrap();
        file.write_all_at(&[byte[0] ^ 1], at).unwrap();
    }

    /// Damage that a running single instance finds stops its writes, while every point is still
    /// in memory. A start would fail, so nothing asks for one, and the advice is to copy.
    #[test]
    fn damage_found_while_running_asks_for_a_copy_and_for_no_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1, 2, 3], 100).unwrap();
        let engine = db.engine.read().clone().unwrap();
        engine.flush().unwrap();
        damage(dir.path());
        assert!(matches!(engine.tidy(), Err(Error::Corrupt(_))));
        drop(engine);
        assert!(db.found_damage() && db.writes_stopped().is_some());
        assert!(!db.needs_restart(Duration::ZERO));
        let refused = put(&db, &[4], 101).unwrap_err();
        assert!(matches!(&refused, ApiError::Storage(Error::Stopped(m)) if m.contains("damaged data")));
        assert!(db.what_now().contains("`grauri copy`") && db.what_now().contains("before any restart"));
        // What the advice says: every point can be read, no snapshot can be made, no start works.
        assert_eq!(contents(&db).len(), 3);
        assert!(crate::snapshot::create(&db, None).is_err());
        assert!(crate::snapshot::create(&db, Some("c")).is_err());
        drop(db);
        assert!(matches!(Db::open(dir.path()), Err(Error::Corrupt(_))));
    }

    /// A segment or the whole contents of the directory are gone. A start would fail or begin with
    /// nothing, so a failed write asks for no restart, and the advice is to copy.
    #[test]
    fn missing_files_ask_for_a_copy_and_for_no_restart() {
        for all in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = opened(dir.path());
            put(&db, &[1, 2, 3], 100).unwrap();
            let engine = db.engine.read().clone().unwrap();
            engine.flush().unwrap();
            let segment = |n: &std::ffi::OsString| n.to_string_lossy().starts_with("seg-");
            let gone: Vec<_> = names(dir.path())
                .into_iter()
                .filter(|n| dir.path().join(n).is_file() && (all || segment(n)))
                .collect();
            assert!(!gone.is_empty());
            gone.iter().for_each(|n| std::fs::remove_file(dir.path().join(n)).unwrap());
            let failed =
                if all { put(&db, &[4], 101).unwrap_err() } else { engine.tidy().unwrap_err().into() };
            assert!(matches!(&failed, ApiError::Storage(Error::Io(_) | Error::Corrupt(_))), "{failed:?}");
            drop(engine);
            assert!(db.found_damage() && db.what_now().contains("`grauri copy` before any restart"));
            let end = Instant::now() + Duration::from_secs(2);
            while Instant::now() < end {
                assert!(!db.needs_restart(Duration::ZERO) && db.found_damage());
                std::thread::sleep(Duration::from_millis(20));
            }
            assert_eq!(contents(&db).len(), 3);
        }
    }

    /// The writer ends by a panic. That is seen, and only a restart helps.
    #[test]
    fn a_writer_that_ended_by_a_panic_needs_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1], 100).unwrap();
        let storage = Storage::of(&db);
        storage.allow(1000);
        *storage.fault.lock() = Some(Box::new(|| panic!("on purpose")));
        assert!(put(&db, &[2], 101).is_err());
        until("nobody sees it", || db.writes_stopped().is_some());
        until("no restart is wanted", || db.needs_restart(Duration::ZERO));
        assert_eq!(by(&db, 1), Some(100));
    }

    /// A snapshot reads all files, so it can find the damage before a merge does. Writes go on,
    /// but the advice is the same.
    #[test]
    fn damage_found_by_a_snapshot_asks_for_a_copy_too() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1, 2, 3], 100).unwrap();
        db.engine.read().clone().unwrap().flush().unwrap();
        assert!(crate::snapshot::create(&db, None).is_ok() && !db.found_damage());
        damage(dir.path());
        let failed = crate::snapshot::create(&db, None).unwrap_err();
        assert!(matches!(failed, ApiError::Storage(Error::Corrupt(_))));
        assert!(db.found_damage() && db.what_now().contains("`grauri copy`"));
        assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
        put(&db, &[4], 101).unwrap();
        assert_eq!(contents(&db).len(), 4);
        // No unfinished file stays.
        assert_eq!(names(&dir.path().join("snapshots")).len(), 1);
        drop(db);
        assert!(matches!(Db::open(dir.path()), Err(Error::Corrupt(_))));
    }

    /// Everything that is in the files, as the engine sees it.
    fn entries(dir: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
        Engine::open(dir, Options::default()).unwrap().take_values()
    }

    /// Data with an entry of every kind that is ever written can be opened, and is the same
    /// afterwards.
    #[test]
    fn a_start_knows_every_kind_of_entry() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1, 2], 100).unwrap();
        db.change_aliases(&json!([{"create_alias": {"alias_name": "a", "collection_name": "c"}}])).unwrap();
        db.change_accounts(|a| Ok(((), a.need_secret().unwrap()))).unwrap();
        let anna = json!({"action": "create", "username": "anna", "role": "reader"});
        db.change_accounts(|a| a.change_user(&anna, "")).unwrap();
        db.change_accounts(|a| a.create_key(&json!({"name": "k", "role": "reader"}), "anna")).unwrap();
        let session = db.accounts.read().start("anna").unwrap();
        db.change_accounts(|a| Ok(((), a.end(&session)))).unwrap();
        // This server is also a cell of another one, and keeps a part of a collection for it.
        drop(db.accept("front", (1, 0, 0), 1).unwrap());
        db.create_part(&format!("{HIDDEN}x/1"), json!({"vectors": {}}), 2).unwrap();
        db.engine.read().clone().unwrap().write(vec![At::default().write()]).unwrap();
        drop(db);
        let before = entries(dir.path());
        let kinds = [
            "m/account/ended/",
            "m/account/key/",
            "m/account/secret/",
            "m/account/user/",
            "m/aliases",
            "m/collection/c",
            "m/collection/part/",
            "m/front",
            "m/group",
            "p/",
        ];
        for kind in kinds {
            assert!(before.keys().any(|k| k.starts_with(kind.as_bytes())), "{kind} is not in the test");
        }
        let other = |k: &&Vec<u8>| !kinds.iter().any(|kind| k.starts_with(kind.as_bytes()));
        assert_eq!(before.keys().find(other), None);
        for _ in 0..2 {
            let db = Db::open(dir.path()).unwrap();
            assert_eq!((contents(&db).len(), db.parts_held()), (2, 1));
            assert_eq!(db.aliases().len(), 1);
            assert_eq!(db.accounts.read().users.len(), 1);
            assert!(db.accounts.read().session(&session).is_none());
            assert_eq!(db.front.read().front, "front");
        }
        assert_eq!(entries(dir.path()), before);
    }

    /// An entry of any other kind comes from a later version. The start is refused, and that
    /// version still finds everything.
    #[test]
    fn a_start_refuses_entries_it_does_not_know_and_deletes_none() {
        for unknown in ["m/roles/reader", "m/account/team/anna", "m/x", "x", "q/12345678-and-more"] {
            let dir = tempfile::tempdir().unwrap();
            let db = opened(dir.path());
            put(&db, &[1, 2], 100).unwrap();
            db.engine.read().clone().unwrap().write(vec![Op::Put(unknown.into(), b"new".to_vec())]).unwrap();
            drop(db);
            // It comes from the log first, and from a segment the second time.
            for _ in 0..2 {
                let e = Db::open(dir.path()).err().expect("it is refused");
                assert!(matches!(&e, Error::Unknown(k) if k == unknown), "{e}");
                let said = e.to_string();
                assert!(said.contains("a newer version") && said.contains(unknown), "{said}");
                let all = entries(dir.path());
                assert_eq!(all.get(unknown.as_bytes()), Some(&b"new".to_vec()));
                assert_eq!(all.keys().filter(|k| k.starts_with(POINTS)).count(), 2);
            }
        }
    }

    /// A crash while a snapshot is written leaves a file that is none. The next start removes
    /// it, and a standby that starts leaves alone what the leader may be writing.
    #[test]
    fn unfinished_snapshots_are_removed_at_a_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1], 100).unwrap();
        let one = crate::snapshot::create(&db, Some("c")).unwrap();
        let all = crate::snapshot::create(&db, None).unwrap();
        drop(db);
        let folder = dir.path().join("snapshots");
        let unfinished = ["full-snapshot-1.partial", "c/c-1.partial", "c/.earlier.partial"];
        let left = unfinished.map(|n| folder.join(n));
        left.iter().for_each(|p| std::fs::write(p, b"half").unwrap());
        let db = opened(dir.path());
        assert!(left.iter().all(|p| !p.exists()));
        assert!(folder.join("c").join(one["name"].as_str().unwrap()).exists());
        assert!(folder.join(all["name"].as_str().unwrap()).exists());
        drop(db);

        let dir = tempfile::tempdir().unwrap();
        let (leader, first) = joined(dir.path(), "a");
        until("it does not lead", || leader.leads_now());
        let folder = dir.path().join("snapshots");
        let left = ["full-snapshot-1.partial", "c/c-1.partial"].map(|n| folder.join(n));
        std::fs::create_dir_all(folder.join("c")).unwrap();
        left.iter().for_each(|p| std::fs::write(p, b"half").unwrap());
        let (standby, _b) = joined(dir.path(), "b");
        assert!(!standby.leads_now() && left.iter().all(|p| p.exists()));
        // It takes over. The former leader may still finish one, but not for a day.
        let long_ago = std::time::SystemTime::now() - Duration::from_secs(25 * 3600);
        std::fs::File::options().write(true).open(&left[1]).unwrap().set_modified(long_ago).unwrap();
        first.step_down();
        until("the standby does not lead", || standby.leads_now());
        until("the old one stays", || !left[1].exists());
        assert!(left[0].exists());
    }

    fn joined(dir: &Path, name: &str) -> (Arc<Db>, Arc<Ha>) {
        let (address, grpc) = (format!("{name}:1"), format!("{name}:2"));
        // Only a planned handover changes the leader.
        let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(60) }));
        (Db::join(dir, ha.clone(), name).unwrap(), ha)
    }

    /// New aliases are durable, but their thread stands still. Meanwhile the lead is handed over,
    /// and the next leader stores more of them.
    #[test]
    fn a_late_change_does_not_undo_what_the_next_leader_stored() {
        let dir = tempfile::tempdir().unwrap();
        let ((a, first), (b, second)) = (joined(dir.path(), "a"), joined(dir.path(), "b"));
        a.create("c", json!({"vectors": {}})).unwrap();
        let add = |db: &Db, name: &str| {
            db.change_aliases(&json!([{"create_alias": {"alias_name": name, "collection_name": "c"}}]))
                .unwrap()
        };
        let (reached, go) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let (db, here, on) = (a.clone(), reached.clone(), go.clone());
        let late = std::thread::spawn(move || {
            fsio::tests::stand_still("aliases-before-visible", move || {
                here.store(true, SeqCst);
                until("nobody goes on", || on.load(SeqCst));
            });
            add(&db, "one")
        });
        until("nothing is stored", || reached.load(SeqCst));
        first.step_down();
        std::thread::sleep(Duration::from_millis(500));
        let next = || {
            until("the other one does not lead", || b.leads_now() && b.aliases().contains_key("one"));
            add(&b, "two");
            std::thread::sleep(Duration::from_millis(200));
        };
        // It must not lead yet. If it does, the rest of the test shows what gets lost.
        let early = b.leads_now();
        if early {
            next();
        }
        go.store(true, SeqCst);
        late.join().unwrap();
        if !early {
            next();
        }
        first.step_up();
        second.step_down();
        until("the first one does not lead again", || a.leads_now());
        add(&a, "three");
        let last = Db::open(dir.path()).unwrap();
        assert_eq!(last.aliases().into_keys().collect::<Vec<_>>(), ["one", "three", "two"]);
    }

    #[test]
    fn a_collection_is_deleted_with_the_writes_on_their_way() {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
        std::thread::scope(|s| {
            let db = &db;
            let all: Vec<_> = (0..5).map(|n| s.spawn(move || put(db, &[n], n))).collect();
            until("they wait for each other", || c.gate.handed() == 5);
            let gone = s.spawn(move || db.delete("c"));
            std::thread::sleep(Duration::from_millis(50));
            assert!(!gone.is_finished() && db.find("c").is_ok());
            storage.allow(100);
            all.into_iter().for_each(|t| drop(t.join().unwrap().unwrap()));
            assert!(gone.join().unwrap().unwrap());
        });
        // Somebody who found the collection before.
        assert!(c.gate.is_closed() && matches!(db.lock(&c, "c"), Err(ApiError::NotFound(_))));
        drop((c, db));
        let engine = Engine::open(dir.path(), Options::default()).unwrap();
        let left: Vec<_> = engine.take_values().into_keys().filter(|k| k.starts_with(b"p/")).collect();
        assert!(left.is_empty(), "{} points stay in the files", left.len());
    }

    /// A change of settings holds its collection and asks for the name while the lead is lost.
    #[test]
    fn losing_the_lead_waits_for_changes_without_the_list() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.create("c", json!({"vectors": {"size": 2, "distance": "Dot"}})).unwrap();
        let c = db.get("c").unwrap();
        std::thread::scope(|s| {
            let change = c.gate.quiet();
            s.spawn(|| db.clear());
            std::thread::sleep(Duration::from_millis(200));
            let free = db.collections.try_read_for(Duration::from_secs(2)).is_some();
            drop(change);
            assert!(free, "the list of collections is locked");
        });
        assert!(c.gate.is_closed());
    }

    /// Searches that begin while the indexer waits behind a long one.
    #[test]
    fn work_in_the_background_holds_up_no_searches() {
        let meta = json!({"number": 1, "config": {"vectors": {}}, "schema": {}});
        let c = Collection::new(&meta, Path::new("")).unwrap();
        std::thread::scope(|s| {
            let long = c.parts[0].read();
            s.spawn(|| drop(write_soon(&c.parts[0])));
            for _ in 0..50 {
                std::thread::sleep(Duration::from_millis(3));
                let start = Instant::now();
                assert_eq!(s.spawn(|| c.parts[0].read().len()).join().unwrap(), 0);
                assert!(start.elapsed() < Duration::from_millis(500));
            }
            drop(long);
        });
        // Short searches that overlap all the time do not keep it waiting for long.
        let end = AtomicBool::new(false);
        std::thread::scope(|s| {
            for i in 0..6 {
                let (c, end) = (&c, &end);
                s.spawn(move || {
                    std::thread::sleep(Duration::from_millis(3 * i));
                    while !end.load(Ordering::SeqCst) {
                        let _one = c.parts[0].read();
                        std::thread::sleep(Duration::from_millis(20));
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(50));
            let start = Instant::now();
            (0..5).for_each(|_| drop(write_soon(&c.parts[0])));
            end.store(true, Ordering::SeqCst);
            assert!(start.elapsed() < Duration::from_secs(5));
        });
    }

    /// A collection without a server around it, for the work of the indexer alone.
    fn bare(number: u64) -> Arc<Collection> {
        let config = json!({"vectors": {"size": 8, "distance": "Dot"}});
        let meta = json!({"number": number, "config": config, "schema": {}});
        Arc::new(Collection::new(&meta, Path::new("")).unwrap())
    }

    fn fill(c: &Collection, ids: std::ops::Range<u64>) {
        let mut inner = c.parts[0].write();
        for id in ids {
            let v = (0..8).map(|d| ((id * 31 + d * 17) % 101) as f32).collect();
            let vectors = vec![(String::new(), Vector::Dense(v))];
            inner.apply(Change::Put(Point { id: PointId::Num(id), payload: Default::default(), vectors }));
        }
    }

    fn indexed(c: &Collection) -> usize {
        c.parts[0].read().indexed()
    }

    /// Searches that overlap all the time leave no moment without a reader. New points are
    /// indexed all the same, within 20 seconds here.
    #[test]
    fn new_points_are_indexed_while_searches_overlap() {
        let (c, dir) = (bare(1), tempfile::tempdir().unwrap());
        let (end, mut took) = (AtomicBool::new(false), None);
        std::thread::scope(|s| {
            for n in 0..6 {
                let (c, end) = (&c, &end);
                s.spawn(move || {
                    let (none, q) = (HashSet::new(), Vector::Dense(vec![n as f32; 8]));
                    while !end.load(SeqCst) {
                        let inner = c.parts[0].read();
                        let allowed = inner.allowed(None, &none, None);
                        inner.search("", &q, 10, &allowed, Default::default()).unwrap();
                    }
                });
            }
            s.spawn(|| {
                let (all, mut tried) = ([c.clone()], Tried::new());
                while !end.load(SeqCst) {
                    assert!(round(&Weak::new(), &all, dir.path(), &mut tried, 2).is_some());
                    std::thread::sleep(Duration::from_millis(100));
                }
            });
            for from in (0..6000).step_by(500) {
                fill(&c, from..from + 500);
                std::thread::sleep(Duration::from_millis(20));
            }
            let start = Instant::now();
            while took.is_none() && start.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(10));
                took = (indexed(&c) == 6000).then(|| start.elapsed());
            }
            end.store(true, SeqCst);
        });
        println!("all points are indexed after {took:?}");
        assert!(took.is_some(), "{} of 6000 points are indexed after 20 seconds", indexed(&c));
    }

    /// The indexer goes from one collection to the next after some steps.
    #[test]
    fn a_small_collection_is_indexed_long_before_a_large_one() {
        let (all, dir) = ([bare(1), bare(2)], tempfile::tempdir().unwrap());
        let ([large, small], mut tried) = (&all, Tried::new());
        fill(large, 0..9000);
        fill(small, 0..2000);
        let mut turn = |all: &[_]| round(&Weak::new(), all, dir.path(), &mut tried, 1).unwrap();
        for _ in 0..100 {
            if indexed(small) < 2000 {
                turn(&all);
            }
        }
        assert_eq!(indexed(small), 2000);
        assert!(indexed(large) < 4500, "{} of 9000 points of the large one are indexed", indexed(large));
        assert!((0..100).any(|_| !turn(&all)), "the work has no end");
        assert_eq!(indexed(large), 9000);
    }

    /// The index can be stored only when no steps are left, so that has to happen also while
    /// points are added all the time.
    #[test]
    fn an_index_is_complete_from_time_to_time_while_points_are_added() {
        let (all, dir, mut tried) = ([bare(1)], tempfile::tempdir().unwrap(), Tried::new());
        fill(&all[0], 0..3000);
        for more in 0..6 {
            round(&Weak::new(), &all, dir.path(), &mut tried, 1).unwrap();
            fill(&all[0], 3000 + more * 1000..4000 + more * 1000);
        }
        assert_eq!(indexed(&all[0]), 3000);
        assert!(!all[0].parts[0].read().index_begun());
        assert!((0..100).any(|_| !round(&Weak::new(), &all, dir.path(), &mut tried, 1).unwrap()));
        assert_eq!(indexed(&all[0]), 9000);
    }

    /// After a start, stored indexes are read before others are built.
    #[test]
    fn a_stored_index_does_not_wait_for_others() {
        let (dir, mut tried) = (tempfile::tempdir().unwrap(), Tried::new());
        let before = [bare(2)];
        fill(&before[0], 0..3000);
        assert!((0..100).any(|_| !round(&Weak::new(), &before, dir.path(), &mut tried, 1).unwrap()));
        let (part, owner) = (&before[0].parts[0], before[0].owner(0));
        assert!(stored::save(dir.path(), &owner, part, "", &|| true).unwrap());
        let (all, seen) = ([bare(1), bare(2)], Arc::new(AtomicUsize::new(usize::MAX)));
        all.iter().for_each(|c| fill(c, 0..3000));
        let (other, at) = (all[0].clone(), seen.clone());
        stored::BETWEEN.set(Some(Box::new(move || at.store(indexed(&other), SeqCst))));
        round(&Weak::new(), &all, dir.path(), &mut Tried::new(), 1).unwrap();
        assert_eq!(seen.load(SeqCst), 0, "points of another collection were indexed first");
        assert_eq!(indexed(&all[1]), 3000);
        assert!(indexed(&all[0]) < 3000);
    }
}
