//! Backups to S3.
//!
//! Segments never change, so a backup uploads only those that the bucket does
//! not have. They are stored under the hash of their contents:
//!
//! * `files/<sha256>` segments, shared by all backups
//! * `backups/<time>.json` what one backup consists of, written last
//! * `sets/<time>.json` in the folder of the front: which backups of all cells belong together
//! * `checks/<time>.json` what the last check of that backup found
//! * `logs/` see `trail.rs`
use crate::db::{damaged, number_of, Db, Moment, Scratch, ALIASES, META};
use crate::engine::{self, merged, remember, write_segment, Delta, Op};
use crate::far::Cells;
use crate::limits::beside;
use crate::s3::{hex, S3};
use crate::trail::{self, time_text, Place};
use crate::types::{ApiError, ApiResult};
use parking_lot::Mutex;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{Read, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

/// This many of the newest backups that hold a collection are kept regardless of their age.
const KEEP_LEAST: usize = 3;

/// While all cells keep their moment, changes of divided collections wait for so long at most.
const HOLD: Duration = Duration::from_secs(5);

/// A cell lets the moment that it has kept go if the front does not ask for it within this time.
const KEPT: Duration = Duration::from_secs(30);

/// A cell remembers so many backups of all cells that it was asked for.
const REMEMBERED: usize = 100;

type Result<T> = std::result::Result<T, String>;

#[derive(Serialize, Deserialize, Clone)]
struct File {
    sha256: String,
    size: u64,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Index {
    format: u32,
    created: String,
    grauri: String,
    /// Oldest first, as the engine joins them.
    files: Vec<File>,
    /// Points per collection.
    collections: BTreeMap<String, u64>,
    // Backups of older versions do not have the following.
    /// Unix time in ms of the contents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moment: Option<u64>,
    /// Number of the log that continues from here, and how long it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log: Option<(String, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    contents: Option<Contents>,
    /// The backup before this one, if the copied logs lead from there to here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follows: Option<String>,
    /// The set that it was made for, and the place of this installation in the list of cells.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    set: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cell: Option<usize>,
}

/// One backup of each cell, all of the same moment. The set exists once this is stored.
#[derive(Serialize, Deserialize)]
struct Set {
    format: u32,
    /// Unix time in ms, by the clock of the front.
    moment: u64,
    front: String,
    grauri: String,
    /// By the place in the list of cells.
    backups: Vec<String>,
}

/// A moment that is still to be stored.
struct Begun {
    frozen: Moment,
    linked: bool,
    breaks: u64,
    /// The backup was needed before its time.
    wanted: bool,
}

/// How much a backup or an installation holds.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
pub enum Holds {
    Nothing,
    /// Collections without points.
    Collections,
    Points,
}

/// What became of the moment that a cell has kept for a set.
enum Part {
    /// It is stored once the front has asked for it: only then all cells have kept theirs.
    Kept(Sender<()>),
    Storing,
    Done(Result<String>),
}

impl Index {
    fn holds(&self) -> Holds {
        match self.collections.values().max() {
            None => Holds::Nothing,
            Some(0) => Holds::Collections,
            Some(_) => Holds::Points,
        }
    }

    pub fn place(&self) -> Option<Place> {
        let (log, at) = self.log.as_ref()?;
        Some((u64::from_str_radix(log, 16).ok()?, *at))
    }
}

/// What a restore has to give, computed from the segments.
#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
struct Contents {
    collections: BTreeMap<String, Sum>,
    /// Aliases, accounts and everything else.
    other: Sum,
}

#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
struct Sum {
    points: u64,
    sha256: String,
}

/// The last check of a backup.
#[derive(Serialize, Deserialize, Clone)]
struct Outcome {
    time: i64,
    /// `proven`, `not comparable` or `damaged`
    result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    problem: Option<String>,
}

/// Why something from the backup storage cannot be used.
#[derive(Debug)]
pub(crate) enum Bad {
    Damaged(String),
    Refused(String),
    /// This says nothing about the backup.
    Other(String),
}

impl From<String> for Bad {
    fn from(e: String) -> Bad {
        Bad::Other(e)
    }
}

impl From<engine::Error> for Bad {
    fn from(e: engine::Error) -> Bad {
        match e {
            engine::Error::Corrupt(_) => Bad::Damaged(e.to_string()),
            e => Bad::Other(e.to_string()),
        }
    }
}

impl From<Bad> for ApiError {
    fn from(b: Bad) -> ApiError {
        match b {
            Bad::Refused(e) => ApiError::BadRequest(e),
            Bad::Damaged(e) | Bad::Other(e) => ApiError::Outside(e),
        }
    }
}

impl Bad {
    pub fn reading(key: &str, e: String) -> Bad {
        if gone(&e) {
            Bad::Damaged(format!("{key} is missing in the backup storage"))
        } else {
            Bad::Other(e)
        }
    }
}

/// Whether the backup storage said that an object does not exist.
pub(crate) fn gone(e: &str) -> bool {
    e.contains(": 404 ")
}

pub struct Plan {
    pub every: Duration,
    pub keep_days: i64,
    /// Longest time between two checks. Zero turns them off.
    pub check: Duration,
    /// How often the logs are copied. Zero turns it off.
    pub logs: Duration,
}

pub struct Backup {
    pub(crate) s3: S3,
    pub plan: Plan,
    running: Mutex<HashMap<String, File>>,
    /// The segments that were looked at last, and what they hold.
    known: Mutex<(Vec<String>, Contents)>,
    /// Stored files that a check found damaged. The next backup stores them again.
    doubt: Mutex<HashSet<String>>,
    checking: Mutex<()>,
    restoring: Mutex<()>,
    /// Backups that are being read.
    in_use: Mutex<Vec<String>>,
    /// A backup is needed before its time.
    pub(crate) wanted: AtomicBool,
    /// Only a part of a backup is back here: none is made on time before this Unix time.
    partial: AtomicI64,
    pub(crate) progress: Mutex<trail::Progress>,
    pub(crate) runtime: tokio::runtime::Handle,
    /// Unix time of the newest good backup, 0 if unknown, 1 if the bucket has none. In the front, only
    /// sets count.
    pub last: AtomicI64,
    /// The same for the backups of this installation alone.
    own: AtomicI64,
    /// The time in the name of the last set that was tried.
    tried: AtomicI64,
    /// In a cell: the sets that the front has asked for, and the name of the backup once it is stored.
    asked: Mutex<Vec<(String, Part)>>,
    db: OnceLock<Weak<Db>>,
    pub failures: AtomicU64,
    /// Bytes of the newest backup, and what it had to upload.
    pub size: AtomicU64,
    pub uploaded: AtomicU64,
    /// Unix time of the last check, and of the last one that proved a backup.
    checked: AtomicI64,
    pub proven: AtomicI64,
    pub check_failures: AtomicU64,
    /// Unix time up to which the logs are copied.
    pub log_last: AtomicI64,
    pub log_failures: AtomicU64,
}

/// Keeps a backup from being removed.
struct InUse<'a>(&'a Backup, String);

impl Drop for InUse<'_> {
    fn drop(&mut self) {
        let mut all = self.0.in_use.lock();
        if let Some(at) = all.iter().position(|n| *n == self.1) {
            all.swap_remove(at);
        }
    }
}

/// Called with the number of bytes that were read or written.
type Step<'a> = &'a mut dyn FnMut(usize) -> std::result::Result<(), Bad>;

/// Goes through all entries, one at a time. The memory does not depend on their number.
fn contents_of(dir: &Path, files: &[String], step: Step) -> std::result::Result<Contents, Bad> {
    struct Open(Context, u64);
    impl Open {
        fn add(&mut self, k: &[u8], v: &[u8]) {
            for part in [k, v] {
                self.0.update(&(part.len() as u64).to_le_bytes());
                self.0.update(part);
            }
        }
        fn sum(self) -> Sum {
            Sum { points: self.1, sha256: hex(self.0.finish().as_ref()) }
        }
    }
    let new = || Open(Context::new(&SHA256), 0);
    let (mut found, mut other) = (BTreeMap::new(), new());
    let mut stopped = None;
    let read = merged(dir, files, &Delta::new(), &mut |k, v| {
        let Some(v) = v else { return Ok(()) };
        if let Err(e) = step(k.len() + v.len()) {
            stopped = Some(e);
            return Err(engine::Error::Stopped(String::new()));
        }
        let name = k.strip_prefix(META.as_bytes()).filter(|_| k != ALIASES);
        if let Some(name) = name {
            let meta: Value = serde_json::from_slice(&v).map_err(|_| damaged(&k))?;
            let number = meta["number"].as_u64().ok_or_else(|| damaged(&k))?;
            let mut open = new();
            open.add(&k, &v);
            found.insert(number, (String::from_utf8_lossy(name).into_owned(), open));
        } else if k.starts_with(b"p/") {
            // Points without a collection belong to a restore that was going on.
            let open = found.get_mut(&number_of(&k)?).map_or(&mut other, |f| &mut f.1);
            open.add(&k, &v);
            open.1 += 1;
        } else {
            other.add(&k, &v);
        }
        Ok(())
    });
    if let Some(e) = stopped {
        return Err(e);
    }
    read?;
    let collections = found.into_values().map(|(name, open)| (name, open.sum())).collect();
    Ok(Contents { collections, other: other.sum() })
}

/// Lets a check or a restore stop before it takes the room or the time that the running data needs.
struct Care<'a> {
    what: &'static str,
    db: &'a Db,
    dir: &'a Path,
    bytes: usize,
    asked: Instant,
}

impl Care<'_> {
    fn room(&self, need: u64) -> std::result::Result<(), Bad> {
        let (free, total) = crate::fsio::room(self.dir).map_err(|e| e.to_string())?;
        if free < need.saturating_add(crate::fsio::reserve(total)) {
            let (need, reserve) = (need >> 20, crate::fsio::reserve(total) >> 20);
            return Err(Bad::Other(format!(
                "not enough free space for the {}: it needs {need} MB, {reserve} MB are the reserve, and {} MB are free",
                self.what,
                free >> 20
            )));
        }
        Ok(())
    }

    fn step(&mut self, bytes: usize) -> std::result::Result<(), Bad> {
        self.bytes += bytes;
        if self.bytes > 8 << 20 {
            self.bytes = 0;
            self.room(0)?;
            if self.asked.elapsed() > Duration::from_secs(5) {
                self.asked = Instant::now();
                if !self.db.still_leads() {
                    return Err(Bad::Other("another instance leads now".into()));
                }
            }
        }
        Ok(())
    }
}

/// Changes after a backup, collected into segments that follow those of the backup.
struct Later<'a> {
    dir: &'a Path,
    files: Vec<String>,
    delta: Delta,
    size: usize,
    count: usize,
}

impl Later<'_> {
    fn add(&mut self, ops: Vec<Op>) -> std::result::Result<(), Bad> {
        for op in &ops {
            self.size += match op {
                Op::Put(k, v) => k.len() + v.len() + 64,
                Op::Delete(k) => k.len() + 64,
            };
            remember(&mut self.delta, op);
        }
        if self.size > 64 << 20 {
            self.save()?;
        }
        Ok(())
    }

    fn save(&mut self) -> std::result::Result<(), Bad> {
        // Each file that is read later needs memory of its own.
        let older = if self.files.len() < 16 { Vec::new() } else { std::mem::take(&mut self.files) };
        let name = format!("later-{:010}", self.count);
        self.count += 1;
        write_segment(self.dir, &name, &older, &self.delta)?;
        self.files.push(name);
        for f in older {
            let _ = std::fs::remove_file(self.dir.join(f));
        }
        self.delta.clear();
        self.size = 0;
        Ok(())
    }
}

fn key(f: &File) -> String {
    format!("files/{}", f.sha256)
}

fn hash_file(path: &Path) -> Result<File> {
    let fail = |e: std::io::Error| format!("{}: {e}", path.display());
    let mut file = std::fs::File::open(path).map_err(fail)?;
    let (mut hash, mut size, mut buf) = (Context::new(&SHA256), 0, vec![0; 1 << 20]);
    loop {
        match file.read(&mut buf).map_err(fail)? {
            0 => return Ok(File { sha256: hex(hash.finish().as_ref()), size }),
            n => {
                hash.update(&buf[..n]);
                size += n as u64;
            }
        }
    }
}

fn name_of(time: i64) -> String {
    chrono::DateTime::from_timestamp(time, 0).unwrap_or_default().format("%Y%m%dT%H%M%SZ").to_string()
}

/// All cells, if this server is the front of others.
fn cells_of(db: &Db) -> Option<&Arc<Cells>> {
    db.cells.get().filter(|c| !c.others().is_empty())
}

fn time_of(name: &str) -> Option<i64> {
    let t = chrono::NaiveDateTime::parse_from_str(name, "%Y%m%dT%H%M%SZ").ok()?;
    Some(t.and_utc().timestamp())
}

impl Backup {
    pub fn new(s3: S3, plan: Plan, runtime: tokio::runtime::Handle) -> Backup {
        Backup {
            s3,
            plan,
            running: Mutex::default(),
            known: Mutex::default(),
            doubt: Mutex::default(),
            checking: Mutex::default(),
            restoring: Mutex::default(),
            in_use: Mutex::default(),
            wanted: AtomicBool::new(false),
            partial: AtomicI64::new(0),
            progress: Mutex::default(),
            runtime,
            last: AtomicI64::new(0),
            own: AtomicI64::new(0),
            tried: AtomicI64::new(0),
            asked: Mutex::default(),
            db: OnceLock::new(),
            failures: AtomicU64::new(0),
            size: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
            checked: AtomicI64::new(0),
            proven: AtomicI64::new(0),
            check_failures: AtomicU64::new(0),
            log_last: AtomicI64::new(0),
            log_failures: AtomicU64::new(0),
        }
    }

    /// Names of the backups, oldest first.
    pub(crate) async fn names(&self) -> Result<Vec<String>> {
        self.names_in("backups/").await
    }

    async fn names_in(&self, folder: &str) -> Result<Vec<String>> {
        let all = self.s3.list(folder).await?;
        let name = |k: &str| Some(k.strip_prefix(folder)?.strip_suffix(".json")?.to_string());
        let mut names: Vec<String> = all.iter().filter_map(|o| name(&o.key)).collect();
        names.retain(|n| time_of(n).is_some());
        names.sort();
        Ok(names)
    }

    pub(crate) async fn read(&self, key: &str) -> Result<Vec<u8>> {
        let mut raw = Vec::new();
        let add = |b: &[u8]| {
            raw.extend_from_slice(b);
            Ok(())
        };
        self.s3.get(key, add).await?;
        Ok(raw)
    }

    pub(crate) async fn index(&self, name: &str) -> Result<Index> {
        let raw = self.read(&format!("backups/{name}.json")).await?;
        let i: Index = serde_json::from_slice(&raw).map_err(|e| format!("backup {name}: {e}"))?;
        if i.format == 1 {
            Ok(i)
        } else {
            Err(format!("backup {name} was made by a newer version"))
        }
    }

    /// Downloads a file, optionally to `to`, and compares its contents.
    async fn fetch(&self, f: &File, to: Option<&Path>, step: Step<'_>) -> std::result::Result<(), Bad> {
        let mut out = to.map(std::fs::File::create).transpose().map_err(|e| e.to_string())?;
        let (mut hash, mut size) = (Context::new(&SHA256), 0);
        let mut stopped = None;
        let name = key(f);
        let got = self.s3.get(&name, |b| {
            hash.update(b);
            size += b.len() as u64;
            if let Err(e) = step(b.len()) {
                stopped = Some(e);
                return Err(String::new());
            }
            out.as_mut().map_or(Ok(()), |o| o.write_all(b)).map_err(|e| e.to_string())
        });
        let got = got.await;
        if let Some(e) = stopped {
            return Err(e);
        }
        let result = match got {
            Err(e) => Err(Bad::reading(&format!("the file {}", f.sha256), e)),
            Ok(()) if size != f.size || hex(hash.finish().as_ref()) != f.sha256 => {
                Err(Bad::Damaged(format!("the file {} in the backup storage is damaged", f.sha256)))
            }
            Ok(()) => Ok(()),
        };
        if matches!(result, Err(Bad::Damaged(_))) {
            self.doubt.lock().insert(f.sha256.clone());
        }
        result
    }

    /// Reads back what was stored.
    async fn verify(&self, f: &File) -> Result<()> {
        self.fetch(f, None, &mut |_| Ok(())).await.map_err(|b| match b {
            Bad::Damaged(e) | Bad::Refused(e) | Bad::Other(e) => e,
        })
    }

    fn hold(&self, name: &str) -> InUse<'_> {
        self.in_use.lock().push(name.into());
        InUse(self, name.into())
    }

    /// Makes a backup now. The front makes one of all cells.
    pub fn run(&self, db: &Db) -> ApiResult<Value> {
        self.make(db, true)
    }

    /// `alone`: if there can be no set, the front makes a backup of its own data.
    fn make(&self, db: &Db, alone: bool) -> ApiResult<Value> {
        let busy = || ApiError::Conflict("a backup is running".into());
        let mut known = self.running.try_lock().ok_or_else(busy)?;
        if let Some(cells) = cells_of(db) {
            return self.make_set(db, cells, &mut known, alone);
        }
        let begun = {
            // The moment that the front has asked for is older, so it is stored first.
            let asked = self.asked.lock();
            if asked.iter().any(|a| !matches!(a.1, Part::Done(_))) {
                return Err(busy());
            }
            self.begin(db, None)?
        };
        let done = self.store(db, &mut known, begun, None);
        done.map_err(|e| self.failed(format!("backup failed: {e}")))
    }

    fn failed(&self, why: String) -> ApiError {
        self.failures.fetch_add(1, Ordering::Relaxed);
        eprintln!("{why}");
        ApiError::Outside(why)
    }

    /// Keeps this moment for a backup. With a time, it gives up after that.
    fn begin(&self, db: &Db, time: Option<Duration>) -> ApiResult<Begun> {
        // Asked for later, it has to come after this moment.
        let wanted = self.wanted.swap(false, Ordering::SeqCst);
        let (linked, breaks) = self.progress.lock().start();
        let frozen = db.freeze_within(time).inspect_err(|_| {
            self.wanted.fetch_or(wanted, Ordering::SeqCst);
        })?;
        Ok(Begun { frozen, linked, breaks, wanted })
    }

    /// Makes a backup of every cell, all of the same moment. Each one goes into the folder of its
    /// cell. What belongs together is written last, so an attempt that ends before that leaves
    /// ordinary backups, but no set.
    fn make_set(
        &self,
        db: &Db,
        cells: &Cells,
        known: &mut HashMap<String, File>,
        alone: bool,
    ) -> ApiResult<Value> {
        if matches!(db.front_term(), Err(ApiError::Standby)) {
            return Err(ApiError::Standby);
        }
        // Every attempt has a name of its own, so that no cell takes one for another.
        let now = || chrono::Utc::now().timestamp();
        let last = self.tried.load(Ordering::Relaxed);
        if now() <= last {
            std::thread::sleep(Duration::from_secs(1));
        }
        let time = now().max(last + 1);
        self.tried.store(time, Ordering::Relaxed);
        let set = name_of(time);
        let none = |why: String| format!("no backup of all cells was made: {why}");
        let (mut why, begun) = match self.keep_all(db, cells, &set) {
            (Ok(()), Some(begun)) => {
                let done = self.store_all(db, cells, known, begun, &set);
                return done.map_err(|why| self.failed(none(why)));
            }
            (kept, begun) => (none(kept.err().unwrap_or_default()), begun),
        };
        let wanted = self.wanted.load(Ordering::SeqCst) || begun.as_ref().is_some_and(|b| b.wanted);
        if alone || wanted {
            let begun = begun.map_or_else(|| self.begin(db, None).map_err(|e| e.text()), Ok);
            why += &match begun.and_then(|b| self.store(db, known, b, None)) {
                Ok(own) => only_here(&own),
                Err(e) => format!(". This server could not store its own data either: {e}"),
            };
        }
        Err(self.failed(why))
    }

    /// Lets all cells keep the same moment. Meanwhile no change of a divided collection is on its
    /// way. If a cell fails, the moment of this server may be there all the same.
    fn keep_all(&self, db: &Db, cells: &Cells, set: &str) -> (Result<()>, Option<Begun>) {
        let until = Instant::now() + HOLD;
        let Some(hold) = db.hold.try_write_until(until) else {
            let why = format!("changes of divided collections did not end within {HOLD:?}; try again later");
            return (Err(why), None);
        };
        cells.outdate();
        let (others, own) = (cells.others(), Mutex::new(None));
        let keep = |i: usize| match i.checked_sub(1) {
            None => {
                let left = until.saturating_duration_since(Instant::now());
                *own.lock() = Some(self.begin(db, Some(left)).map_err(|e| e.text())?);
                Ok(())
            }
            Some(i) => cells.mark(others[i], set, until),
        };
        let done = beside(others.len() + 1, keep).into_iter().collect();
        drop(hold);
        (done, own.into_inner())
    }

    /// Stores the part of the front while the others store theirs, and writes down what belongs
    /// together. The others begin when they are asked for the first time.
    fn store_all(
        &self,
        db: &Db,
        cells: &Cells,
        known: &mut HashMap<String, File>,
        begun: Begun,
        set: &str,
    ) -> Result<Value> {
        let (start, moment) = (Instant::now(), begun.frozen.time);
        let (others, mine, own) = (cells.others(), Mutex::new(Some((known, begun))), Mutex::new(None));
        let part = |i: usize| match i.checked_sub(1) {
            None => {
                let (known, begun) = mine.lock().take().expect("it is stored once");
                let done = self.store(db, known, begun, Some((set, 0)))?;
                let name = done["name"].as_str().unwrap_or_default().to_string();
                *own.lock() = Some(done);
                Ok(name)
            }
            Some(i) => cells.stored(others[i], set),
        };
        let stored = beside(others.len() + 1, part);
        let own = own.into_inner();
        let write = |stored: Vec<Result<String>>| {
            let backups: Vec<String> = stored.into_iter().collect::<Result<_>>()?;
            // A leader that was replaced meanwhile must not name a set.
            if !db.still_leads() {
                return Err("another instance leads now".to_string());
            }
            let (front, _) = db.front_term().map_err(|e| e.text())?;
            let grauri = env!("CARGO_PKG_VERSION").into();
            let whole = Set { format: 1, moment, front, grauri, backups };
            let body = serde_json::to_vec_pretty(&whole).map_err(|e| e.to_string())?;
            self.runtime.block_on(self.s3.put(&format!("sets/{set}.json"), body))?;
            Ok(whole.backups)
        };
        let backups = write(stored).map_err(|e| e + &own.as_ref().map(only_here).unwrap_or_default())?;
        let mut own = own.unwrap_or_default();
        self.last.store(time_of(set).unwrap_or(0), Ordering::Relaxed);
        println!("backup of all cells {set} done in {:.1?}", start.elapsed());
        own["set"] = json!(set);
        own["backups"] = json!(backups);
        Ok(own)
    }

    /// The front makes a set: keeps this moment for it, and stores it in the background once the front
    /// has asked for it. If another cell could not keep its moment, nobody asks, and nothing is stored.
    pub(crate) fn mark(self: &Arc<Backup>, db: &Db, set: &str, cell: usize) -> ApiResult<()> {
        let refused = |m: &str| Err(ApiError::Conflict(m.into()));
        let mut asked = self.asked.lock();
        if asked.iter().any(|a| a.0 == set) {
            return refused("it has kept another moment under this name; try again");
        }
        if asked.iter().any(|a| matches!(a.1, Part::Storing)) {
            return refused("it still stores its part of an earlier backup; try again later");
        }
        // The front makes one set at a time, so an earlier one that it did not ask for has failed.
        asked.retain(|a| !matches!(a.1, Part::Kept(_)));
        let shared = self.db.get().and_then(Weak::upgrade).ok_or(ApiError::Standby)?;
        let begun = self.begin(db, Some(HOLD))?;
        if asked.len() >= REMEMBERED {
            asked.remove(0);
        }
        let (go, wait) = channel();
        asked.push((set.into(), Part::Kept(go)));
        drop(asked);
        let (me, name) = (self.clone(), set.to_string());
        let work = move || {
            if wait.recv_timeout(KEPT).is_err() {
                me.wanted.fetch_or(begun.wanted, Ordering::SeqCst);
                let why = format!("it has let its moment go, because nobody asked for it within {KEPT:?}");
                return me.note(&name, Part::Done(Err(why)));
            }
            let store = || {
                let mut known = me.running.lock();
                me.store(&shared, &mut known, begun, Some((&name, cell)))
            };
            let done = catch_unwind(AssertUnwindSafe(store));
            let done = done.unwrap_or_else(|_| Err("it failed, see the log of the server".into()));
            // Only now: whoever hears of it can make the next backup at once.
            me.settle(&name, done.map(|v| v["name"].as_str().unwrap_or_default().into()));
        };
        let started = std::thread::Builder::new().name("backup-set".into()).spawn(work);
        started.map(|_| ()).map_err(|e| {
            self.settle(set, Err(e.to_string()));
            ApiError::Outside(e.to_string())
        })
    }

    /// Notes what became of the part of this cell in a set.
    fn settle(&self, set: &str, done: Result<String>) {
        if let Err(e) = &done {
            self.failed(format!("backup for the set {set} failed: {e}"));
        }
        self.note(set, Part::Done(done));
    }

    fn note(&self, set: &str, part: Part) {
        if let Some(a) = self.asked.lock().iter_mut().find(|a| a.0 == set) {
            a.1 = part;
        }
    }

    /// The name of the backup of this cell for a set, or None while it is being stored. The first
    /// question lets it begin.
    pub(crate) fn marked(&self, set: &str) -> ApiResult<Option<String>> {
        let mut asked = self.asked.lock();
        let found = asked.iter_mut().find(|a| a.0 == set).map(|a| &mut a.1);
        let part = found.ok_or_else(|| ApiError::Outside("its leader changed meanwhile".into()))?;
        match part {
            Part::Kept(go) => {
                // If it was too late, the thread notes that it has let the moment go.
                let _ = go.send(());
                *part = Part::Storing;
                Ok(None)
            }
            Part::Storing => Ok(None),
            Part::Done(Ok(name)) => Ok(Some(name.clone())),
            Part::Done(Err(e)) => Err(ApiError::Outside(e.clone())),
        }
    }

    /// Stores a moment and names it. `part`: the set, and the place of this server in the list of cells.
    fn store(
        &self,
        db: &Db,
        known: &mut HashMap<String, File>,
        begun: Begun,
        part: Option<(&str, usize)>,
    ) -> Result<Value> {
        let (start, frozen) = (Instant::now(), &begun.frozen);
        let work = async {
            let mut files = Vec::new();
            for name in &frozen.segments {
                let f = match known.get(name) {
                    Some(f) => f.clone(),
                    None => hash_file(&db.dir().join(name))?,
                };
                known.insert(name.clone(), f.clone());
                files.push(f);
            }
            known.retain(|name, _| frozen.segments.contains(name));
            let contents = {
                let mut last = self.known.lock();
                if last.0 != frozen.segments || last.0.is_empty() {
                    let new = contents_of(db.dir(), &frozen.segments, &mut |_| Ok(()));
                    *last = (frozen.segments.clone(), new.map_err(|e| format!("{e:?}"))?);
                }
                last.1.clone()
            };
            let log = trail::seed_of(&db.dir().join(&frozen.log.0)).ok();
            let there: HashMap<String, u64> =
                self.s3.list("files/").await?.into_iter().map(|o| (o.key, o.size)).collect();
            let mut uploaded = 0;
            for (name, f) in frozen.segments.iter().zip(&files) {
                if there.get(&key(f)) != Some(&f.size) || self.doubt.lock().contains(&f.sha256) {
                    self.s3.put_file(&key(f), &db.dir().join(name)).await?;
                    self.verify(f).await?;
                    self.doubt.lock().remove(&f.sha256);
                    uploaded += f.size;
                }
            }
            // One older file per backup, so that silent damage is found.
            let old: Vec<&File> = files.iter().filter(|f| there.contains_key(&key(f))).collect();
            if !old.is_empty() {
                let pick = uuid::Uuid::new_v4().as_u128() % old.len() as u128;
                let f = old[pick as usize];
                if let Err(e) = self.verify(f).await {
                    // The local file is good: replace the damaged one.
                    eprintln!("backup: {e}; storing it again");
                    let at = files.iter().position(|x| x.sha256 == f.sha256).unwrap_or(0);
                    self.s3.put_file(&key(f), &db.dir().join(&frozen.segments[at])).await?;
                    self.verify(f).await?;
                    self.doubt.lock().remove(&f.sha256);
                }
            }
            // Every backup has a name of its own, so it does not take the place of another one. A
            // clock that was set back does not hold this up for long.
            let (names, asked) = (self.names().await?, Instant::now());
            let created = loop {
                let now = name_of(chrono::Utc::now().timestamp());
                let late = asked.elapsed() > Duration::from_secs(3) && !names.contains(&now);
                if late || names.last().is_none_or(|n| *n < now) {
                    break now;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            // A leader that was replaced meanwhile must not name a backup.
            if !db.still_leads() {
                return Err("another instance leads now".to_string());
            }
            let index = Index {
                format: 1,
                created: created.clone(),
                grauri: env!("CARGO_PKG_VERSION").into(),
                files,
                collections: contents.collections.iter().map(|(n, s)| (n.clone(), s.points)).collect(),
                moment: Some(frozen.time),
                log: log.map(|n| (format!("{n:016x}"), frozen.log.1)),
                contents: Some(contents),
                follows: names.last().filter(|_| begun.linked).cloned(),
                set: part.map(|p| p.0.to_string()),
                cell: part.map(|p| p.1),
            };
            let body = serde_json::to_vec_pretty(&index).map_err(|e| e.to_string())?;
            self.s3.put(&format!("backups/{created}.json"), body).await?;
            self.progress.lock().made(frozen.log.clone(), begun.breaks);
            let size: u64 = index.files.iter().map(|f| f.size).sum();
            let time = time_of(&created).unwrap_or(0);
            self.own.store(time, Ordering::Relaxed);
            if cells_of(db).is_none() {
                self.last.store(time, Ordering::Relaxed);
            }
            self.size.store(size, Ordering::Relaxed);
            self.uploaded.store(uploaded, Ordering::Relaxed);
            Ok(json!({"name": created, "size": size, "uploaded": uploaded, "collections": index.collections}))
        };
        let result = self.runtime.block_on(work);
        if result.is_err() {
            self.wanted.fetch_or(begun.wanted, Ordering::SeqCst);
        }
        drop(begun);
        let v = result?;
        let (size, new) = (&v["size"], &v["uploaded"]);
        println!("backup {} done in {:.1?}: {size} bytes, {new} new", v["name"], start.elapsed());
        if let Err(e) = self.runtime.block_on(self.clean(db)) {
            eprintln!("backup: old backups were not removed: {e}");
        }
        Ok(v)
    }

    /// Removes backups that are too old, and what no backup uses.
    async fn clean(&self, db: &Db) -> Result<()> {
        let now = chrono::Utc::now();
        let mut names = self.names().await?;
        let limit = now.timestamp() - self.plan.keep_days * 86_400;
        // Those without data do not count, or an installation without any would push the real ones
        // out. Three with points stay as well.
        let (mut kept, mut some, mut full) = (Vec::new(), 0, 0);
        for n in names.iter().rev() {
            if full == KEEP_LEAST {
                break;
            }
            let holds = self.index(n).await?.holds();
            if holds == Holds::Points || (holds == Holds::Collections && some < KEEP_LEAST) {
                kept.push(n.clone());
            }
            some += usize::from(holds > Holds::Nothing);
            full += usize::from(holds == Holds::Points);
        }
        let in_use = self.in_use.lock().clone();
        let too_old = |n: &&String| {
            time_of(n).is_some_and(|t| t < limit) && !in_use.contains(n) && !kept.contains(n)
        };
        let gone: Vec<String> = names.iter().filter(too_old).cloned().collect();
        for n in &gone {
            self.s3.delete(&format!("backups/{n}.json")).await?;
        }
        names.retain(|n| !gone.contains(n));
        // If any index cannot be read, nothing is deleted.
        let (mut used, mut places) = (HashSet::new(), Vec::new());
        for n in &names {
            let i = self.index(n).await?;
            used.extend(i.files.iter().map(key));
            places.extend(i.place());
        }
        // One list for both questions: what was copied after it is not looked at.
        let mut all = self.s3.list("logs/").await?;
        let parts = trail::parts_of(&all);
        for place in places {
            let (steps, end) = trail::walk(&parts, place);
            used.extend(steps.iter().map(|s| s.0.key()));
            used.insert(format!("logs/{:016x}/until", end.0));
        }
        // A backup that is just being made has files without an index.
        let day = (now - chrono::Duration::days(1)).format("%Y-%m-%dT%H:%M:%S").to_string();
        all.extend(self.s3.list("files/").await?);
        if !db.still_leads() {
            return Err("another instance leads now".into());
        }
        for o in all {
            if !used.contains(&o.key) && !o.modified.is_empty() && o.modified < day {
                self.s3.delete(&o.key).await?;
            }
        }
        for n in self.names_in("checks/").await? {
            if !names.contains(&n) {
                self.s3.delete(&format!("checks/{n}.json")).await?;
            }
        }
        Ok(())
    }

    async fn outcome(&self, name: &str) -> Result<Option<Outcome>> {
        let raw = self.read(&format!("checks/{name}.json")).await?;
        Ok(serde_json::from_slice(&raw).ok())
    }

    pub fn list(&self) -> ApiResult<Value> {
        let work = async {
            let (mut out, mut ends) = (Vec::new(), HashMap::new());
            let checks = self.names_in("checks/").await?;
            let sets = self.names_in("sets/").await?;
            let parts = self.parts().await?;
            for n in self.names().await? {
                let i = self.index(&n).await?;
                let size: u64 = i.files.iter().map(|f| f.size).sum();
                let check = if checks.contains(&n) { self.outcome(&n).await? } else { None };
                let mut one =
                    json!({"name": n, "size": size, "grauri": i.grauri, "collections": i.collections});
                one["check"] = match check {
                    Some(c) => {
                        json!({"time": time_text(c.time as u64 * 1000), "result": c.result, "problem": c.problem})
                    }
                    None => Value::Null,
                };
                if let (Some(moment), Some(place)) = (i.moment, i.place()) {
                    let until = self.reach(&parts, place, &mut ends).await?;
                    one["moment"] = json!(time_text(moment));
                    // Every time between the two can be restored.
                    one["until"] = json!(time_text(until.max(moment)));
                }
                if let Some(set) = i.set.filter(|s| sets.contains(s)) {
                    one["set"] = json!(set);
                }
                out.push(one);
            }
            Ok(Value::Array(out))
        };
        self.runtime.block_on(work).map_err(ApiError::Outside)
    }

    /// Restores a backup into a directory of its own and compares it with what was recorded.
    /// The running data is neither changed nor locked.
    pub fn check(&self, db: &Db, ask: &Value) -> ApiResult<Value> {
        let _one = self.checking.try_lock().ok_or_else(|| ApiError::Conflict("a check is running".into()))?;
        let name = ask["backup"].as_str().unwrap_or("latest");
        let names = self.runtime.block_on(self.names()).map_err(ApiError::Outside)?;
        // The same one as for a restore.
        let real = match name {
            "latest" => self.runtime.block_on(self.real(&names)).map_err(ApiError::Outside)?,
            _ => None,
        };
        let name = match name {
            "latest" => real.as_ref().or(names.last()),
            _ => names.iter().find(|n| *n == name),
        };
        let name = name.ok_or_else(|| ApiError::NotFound("no such backup".into()))?;
        let _hold = self.hold(name);
        let start = Instant::now();
        // In a thread of its own, because it takes a lower priority.
        let found = std::thread::scope(|s| s.spawn(|| self.examine(db, name)).join());
        let found = found.unwrap_or_else(|_| Err(Bad::Other("the check failed, see the server log".into())));
        let (result, problem) = match found {
            Ok(true) => ("proven", None),
            Ok(false) => ("not comparable", None),
            Err(Bad::Damaged(e)) => ("damaged", Some(e)),
            Err(Bad::Refused(e) | Bad::Other(e)) => {
                self.check_failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("check of backup {name} was not finished: {e}");
                return Err(ApiError::Outside(format!("the check was not finished: {e}")));
            }
        };
        let time = chrono::Utc::now().timestamp();
        let outcome = Outcome { time, result: result.into(), problem };
        if db.still_leads() {
            let body = serde_json::to_vec(&outcome).map_err(|e| ApiError::Outside(e.to_string()))?;
            let key = format!("checks/{name}.json");
            let put = self.s3.put(&key, body);
            self.runtime.block_on(put).map_err(ApiError::Outside)?;
        }
        self.checked.fetch_max(time, Ordering::Relaxed);
        if let Some(e) = outcome.problem {
            self.check_failures.fetch_add(1, Ordering::Relaxed);
            // The data is still here, so a new backup is the remedy.
            self.wanted.store(true, Ordering::SeqCst);
            eprintln!("backup {name} CANNOT BE RESTORED COMPLETELY: {e}");
            return Err(ApiError::Outside(format!("backup {name} is damaged: {e}")));
        }
        if result == "proven" {
            self.proven.fetch_max(time, Ordering::Relaxed);
            println!("backup {name} was restored for a check in {:.1?}: complete", start.elapsed());
        } else {
            println!("backup {name}: all files are intact, but it was made without the values to compare");
        }
        Ok(json!({"backup": name, "result": result}))
    }

    /// True if the contents are what was recorded, false if nothing was recorded.
    fn examine(&self, db: &Db, name: &str) -> std::result::Result<bool, Bad> {
        // SAFETY: changes only the priority of this thread.
        unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 10) };
        let dir = db.scratch("check").map_err(|e| format!("{e:?}"))?;
        let mut care = Care { what: "check", db, dir: dir.path(), bytes: 0, asked: Instant::now() };
        let (index, files) = self.runtime.block_on(async {
            let index = self.index(name).await?;
            care.room(index.files.iter().map(|f| f.size).sum())?;
            let files = self.download(&index, &dir, &mut |n| care.step(n)).await?;
            Ok::<_, Bad>((index, files))
        })?;
        let found = contents_of(dir.path(), &files, &mut |n| care.step(n))?;
        drop(dir);
        if let Some(e) = index.contents.as_ref().and_then(|want| difference(want, &found)) {
            return Err(Bad::Damaged(e));
        }
        if let Some(place) = index.place() {
            let mut ignore = |_| Ok(());
            let logs = async {
                self.changes(&index, None, &mut ignore).await?;
                self.complete(name, place).await
            };
            self.runtime.block_on(logs).map_err(|e| match e {
                Bad::Damaged(e) => Bad::Damaged(format!("only the changes after it are affected: {e}")),
                e => e,
            })?;
        }
        Ok(index.contents.is_some())
    }

    /// The segments of a backup, oldest first.
    async fn download(
        &self,
        index: &Index,
        dir: &Scratch,
        step: Step<'_>,
    ) -> std::result::Result<Vec<String>, Bad> {
        let mut files = Vec::new();
        for (n, f) in index.files.iter().enumerate() {
            let file = format!("seg-{n:010}");
            self.fetch(f, Some(&dir.path().join(&file)), step).await?;
            files.push(file);
        }
        Ok(files)
    }

    /// The newest backup of a moment that is not later than `time`.
    async fn before(&self, names: &[String], time: u64) -> std::result::Result<String, Bad> {
        for n in names.iter().rev() {
            // Backups without a moment have the time at which they were finished in the name.
            let known = self.index(n).await?.moment;
            if known.or(time_of(n).map(|t| t as u64 * 1000)).is_some_and(|m| m <= time) {
                return Ok(n.clone());
            }
        }
        Err(Bad::Refused(format!("there is no backup from before {}", time_text(time))))
    }

    /// The newest backup that holds a collection, if there is one.
    async fn real(&self, names: &[String]) -> Result<Option<String>> {
        for n in names.iter().rev() {
            if self.index(n).await?.holds() > Holds::Nothing {
                return Ok(Some(n.clone()));
            }
        }
        Ok(None)
    }

    /// The most that one of the backups holds.
    async fn most(&self) -> Result<Holds> {
        let mut most = Holds::Nothing;
        for n in self.names().await?.iter().rev() {
            let holds = self.index(n).await?.holds();
            if holds > most {
                most = holds;
            }
            if most == Holds::Points {
                break;
            }
        }
        Ok(most)
    }

    /// The backup for a restore, if there is one.
    async fn choose(
        &self,
        name: Option<&str>,
        time: Option<u64>,
    ) -> std::result::Result<Option<(InUse<'_>, String, Index)>, Bad> {
        let names = self.names().await?;
        let name = match name {
            // An installation without data may have made newer ones, which hold nothing.
            Some("latest") => self.real(&names).await?.or_else(|| names.last().cloned()),
            Some(name) => names.iter().find(|n| *n == name).cloned(),
            None => Some(self.before(&names, time.unwrap_or(0)).await?),
        };
        let Some(name) = name else { return Ok(None) };
        let hold = self.hold(&name);
        let index = self.index(&name).await?;
        if time.is_some_and(|t| index.moment.is_some_and(|m| m > t)) {
            return Err(Bad::Refused("this backup is newer than that time".into()));
        }
        Ok(Some((hold, name, index)))
    }

    /// The backup of this installation that belongs to a set. In the front, the set has to be complete.
    async fn choose_from(
        &self,
        set: &str,
        front: bool,
    ) -> std::result::Result<(InUse<'_>, String, Index), Bad> {
        let mut found = Vec::new();
        for name in self.names().await? {
            let index = self.index(&name).await?;
            if index.set.as_deref() == Some(set) {
                found.push((self.hold(&name), name, index));
            }
        }
        let refused = |why: &str| Err(Bad::Refused(format!("{why}. Nothing was restored")));
        if found.len() > 1 {
            return refused(&format!("this installation has several backups for the set {set}"));
        }
        let Some(one) = found.pop() else {
            return refused(&format!("this installation has no complete backup for the set {set}"));
        };
        // Only the front knows whether every cell has stored its part.
        if front || one.2.cell == Some(0) {
            let raw = match self.read(&format!("sets/{set}.json")).await {
                Err(e) if gone(&e) => {
                    return refused(&format!("there is no set {set}: a cell did not store its part"));
                }
                raw => raw?,
            };
            let whole: Set = serde_json::from_slice(&raw).map_err(|e| format!("the set {set}: {e}"))?;
            if whole.format != 1 {
                return refused(&format!("the set {set} was made by a newer version"));
            }
            if whole.backups.first() != Some(&one.1) {
                return refused(&format!("the backup {} does not belong to the set {set}", one.1));
            }
        }
        Ok(one)
    }

    /// What is going on now, also when somebody else has started it.
    pub fn activity(&self) -> Value {
        json!({"backup": self.running.is_locked(), "check": self.checking.is_locked(), "restore": self.restoring.is_locked()})
    }

    /// The collections that a restore would bring back. Reads the logs but not the segments, and
    /// refuses the same times as `restore`.
    pub fn preview(&self, ask: &Value) -> ApiResult<Value> {
        let (name, time) = wanted(ask)?;
        let work = async {
            let Some((_hold, name, index)) = self.choose(name, time).await? else { return Ok(None) };
            let mut names: BTreeSet<String> = index.collections.keys().cloned().collect();
            if time.is_some() {
                let mut each = |ops: Vec<Op>| {
                    follow_names(&mut names, &ops);
                    Ok(())
                };
                self.changes(&index, time, &mut each).await?;
            }
            Ok::<_, Bad>(Some((name, names)))
        };
        let found = self.runtime.block_on(work)?;
        let (name, names) = found.ok_or_else(|| ApiError::NotFound("no such backup".into()))?;
        let mut plan = json!({"backup": name, "collections": names});
        if let Some(t) = time {
            plan["time"] = json!(time_text(t));
        }
        Ok(plan)
    }

    /// Restores one collection or everything into the running database.
    pub fn restore(&self, db: &Db, ask: &Value) -> ApiResult<Value> {
        let bad = |m: &str| ApiError::BadRequest(m.into());
        let set = wanted_set(ask)?;
        let (name, time) = if set.is_some() { (None, None) } else { wanted(ask)? };
        let only = ask["collection"].as_str();
        let to = ask["as"].as_str();
        if to.is_some() && only.is_none() {
            return Err(bad("`as` needs `collection`"));
        }
        let replace = ask["replace"].as_bool().unwrap_or(false);
        // Users and API keys come back only on request, see `Db::takes_accounts`.
        let accounts = match &ask["accounts"] {
            Value::Null => false,
            Value::Bool(b) => *b,
            _ => return Err(bad("`accounts` must be true or false")),
        };
        if accounts && only.is_some() {
            return Err(bad("`accounts` is for a restore of everything, without `collection`"));
        }
        if accounts {
            db.takes_accounts()?;
        }
        // Two at a time could replace each other's collections.
        let _one =
            self.restoring.try_lock().ok_or_else(|| ApiError::Conflict("a restore is running".into()))?;
        let dir = db.scratch("restore")?;
        let mut hold = None;
        let mut care = Care { what: "restore", db, dir: dir.path(), bytes: 0, asked: Instant::now() };
        let work = async {
            let chosen = match set {
                Some(set) => Some(self.choose_from(set, cells_of(db).is_some()).await?),
                None => self.choose(name, time).await?,
            };
            let Some((held, name, index)) = chosen else { return Ok(None) };
            hold = Some(held);
            if time.is_none() && only.is_some_and(|c| !index.collections.contains_key(c)) {
                return Ok(None);
            }
            care.room(index.files.iter().map(|f| f.size).sum())?;
            // The logs come first: without them, the large files are not needed.
            let mut later =
                Later { dir: dir.path(), files: Vec::new(), delta: Delta::new(), size: 0, count: 0 };
            if time.is_some() {
                self.changes(&index, time, &mut |ops| later.add(ops)).await?;
                if !later.delta.is_empty() {
                    later.save()?;
                }
            }
            let mut files = self.download(&index, &dir, &mut |n| care.step(n)).await?;
            files.append(&mut later.files);
            Ok::<_, Bad>(Some((name, files, index)))
        };
        let found = self.runtime.block_on(work)?;
        let (name, files, index) =
            found.ok_or_else(|| ApiError::NotFound("no such backup, or it has no such collection".into()))?;
        let before = db.begun();
        let result = db.restore(dir.path(), &files, only, to, replace, accounts);
        let left = match &result {
            Ok(r) => only.is_none() && !accounts && r.users + r.keys > 0,
            Err(_) => false,
        };
        let part = match &result {
            Ok(_) if only.is_none() => left && db.takes_accounts().is_ok(),
            Ok(_) => index.collections.keys().any(|c| !db.has(c)),
            Err(_) => db.begun() != before,
        };
        // A backup on time would now be the latest, without what is not back yet.
        let mut pause = String::new();
        if part {
            let until = chrono::Utc::now().timestamp() + self.plan.every.as_secs() as i64;
            self.partial.store(until, Ordering::Relaxed);
            pause = format!("no backup is made on time before {}", time_text(until as u64 * 1000));
            println!("backup: only a part was restored, so {pause}");
        } else if only.is_none() && result.is_ok() {
            self.partial.store(0, Ordering::Relaxed);
        }
        let restored = result?;
        let (users, keys, restored) = (restored.users, restored.keys, restored.collections);
        if let (Some(c), true) = (only, restored.is_empty()) {
            return Err(ApiError::NotFound(format!("there was no collection {c} at that time")));
        }
        let mut done = json!({"backup": name, "collections": restored});
        let mut notes = Vec::new();
        if index.holds() == Holds::Nothing && restored.is_empty() {
            notes.push("this backup is empty: it holds no collections".to_string());
        }
        if left {
            notes.push(format!("its accounts were not restored (users: {users}, API keys: {keys})"));
        }
        if part {
            notes.push(format!("only a part is back, so {pause}"));
        }
        if !notes.is_empty() {
            done["note"] = json!(notes.join("; "));
        }
        if accounts {
            done["accounts"] = json!({"users": users, "keys": keys});
        }
        let mut at = String::new();
        if let Some(t) = time {
            done["time"] = json!(time_text(t));
            at = format!(" and the logs up to {}", time_text(t));
        }
        if let Some(set) = set {
            done["set"] = json!(set);
            at = format!(" of the set {set}");
        }
        let people = if accounts { ", with its users and API keys" } else { "" };
        println!("restored {restored:?} from backup {name}{at}{people}");
        Ok(done)
    }

    /// Makes backups on time while this instance leads.
    pub fn schedule(self: &Arc<Backup>, db: Weak<Db>) {
        let _ = self.db.set(db.clone());
        if self.copies_logs() {
            self.follow(db.clone());
        }
        if !self.plan.check.is_zero() {
            self.check_on_time(db.clone());
        }
        let me = self.clone();
        let work = move || {
            let mut wait = Duration::from_secs(10);
            // The most that a backup in the bucket holds, as far as it was asked.
            let mut there = Holds::Nothing;
            loop {
                std::thread::sleep(wait);
                let Some(db) = db.upgrade() else { return };
                wait = Duration::from_secs(20);
                if !db.still_leads() {
                    me.last.store(0, Ordering::Relaxed);
                    me.own.store(0, Ordering::Relaxed);
                    there = Holds::Nothing;
                    continue;
                }
                if me.last.load(Ordering::Relaxed) == 0 {
                    // A new leader asks the bucket what the last one did.
                    match me.runtime.block_on(me.newest(cells_of(&db).is_some())) {
                        Ok((own, last)) => {
                            me.own.store(own, Ordering::Relaxed);
                            me.last.store(last, Ordering::Relaxed);
                        }
                        Err(e) => {
                            me.failures.fetch_add(1, Ordering::Relaxed);
                            eprintln!("backup: {e}");
                            wait = Duration::from_secs(300);
                            continue;
                        }
                    }
                }
                let (now, every) = (chrono::Utc::now().timestamp(), me.plan.every.as_secs() as i64);
                let old = |t: &AtomicI64| now - t.load(Ordering::Relaxed) >= every;
                let due = old(&me.last) || me.wanted.load(Ordering::SeqCst);
                // Collections come back one by one, so a backup would hold only some of them.
                let part = me.restoring.is_locked() || now < me.partial.load(Ordering::Relaxed);
                if !due || part {
                    continue;
                }
                let here = db.holds();
                if here < Holds::Points && there <= here {
                    // A new installation would put a backup without data in front of the real ones.
                    match me.runtime.block_on(me.most()) {
                        Ok(most) => there = most,
                        Err(e) => {
                            me.failures.fetch_add(1, Ordering::Relaxed);
                            eprintln!("backup: {e}");
                            wait = Duration::from_secs(300);
                            continue;
                        }
                    }
                    if there > here {
                        println!("backup: none is made on time: the storage has backups with more data");
                    }
                }
                if there > here {
                    continue;
                }
                // While a cell is away, this is tried again and again, but one backup of the own
                // data is enough for that time.
                if me.make(&db, old(&me.own)).is_err() {
                    wait = Duration::from_secs(300);
                }
            }
        };
        std::thread::Builder::new().name("backup".into()).spawn(work).expect("thread starts");
    }

    /// When the newest backup of this installation was made, and the newest one that counts.
    async fn newest(&self, front: bool) -> Result<(i64, i64)> {
        let time = |names: Vec<String>| names.last().and_then(|n| time_of(n)).unwrap_or(1);
        let own = time(self.names().await?);
        Ok((own, if front { time(self.names_in("sets/").await?) } else { own }))
    }

    /// Checks the newest backup right after it was made, if the last check is old enough,
    /// and in any case on time.
    fn check_on_time(self: &Arc<Backup>, db: Weak<Db>) {
        let me = self.clone();
        let every = me.plan.check.as_secs() as i64;
        let work = move || {
            let mut wait = Duration::from_secs(15);
            loop {
                std::thread::sleep(wait);
                let Some(db) = db.upgrade() else { return };
                wait = Duration::from_secs(20);
                if !db.still_leads() {
                    // Both are read from the bucket again, with what the next leader has proven.
                    // `checked` comes last: 0 there means that the bucket has to be asked.
                    me.proven.store(0, Ordering::Relaxed);
                    me.checked.store(0, Ordering::Relaxed);
                    continue;
                }
                let made = me.own.load(Ordering::Relaxed);
                let now = chrono::Utc::now().timestamp();
                // A new backup is made first, so that it is the one that is checked.
                let soon = made <= 1 || now - made >= me.plan.every.as_secs() as i64;
                if soon || me.wanted.load(Ordering::SeqCst) || me.running.is_locked() {
                    continue;
                }
                if me.checked.load(Ordering::Relaxed) == 0 {
                    if let Err(e) = me.runtime.block_on(me.last_checks()) {
                        eprintln!("backup: {e}");
                        wait = Duration::from_secs(300);
                        continue;
                    }
                }
                let last = me.checked.load(Ordering::Relaxed);
                let new = made > last && now - last >= every / 10 * 9;
                if (new || now - last >= every) && me.check(&db, &Value::Null).is_err() {
                    wait = Duration::from_secs(3600.min(every as u64));
                }
            }
        };
        std::thread::Builder::new().name("backup-check".into()).spawn(work).expect("thread starts");
    }

    /// What earlier leaders and runs have checked.
    async fn last_checks(&self) -> Result<()> {
        let (mut checked, mut proven) = (1, 0);
        for n in self.names_in("checks/").await?.iter().rev().take(10) {
            if let Some(o) = self.outcome(n).await? {
                checked = checked.max(o.time);
                proven = if o.result == "proven" { proven.max(o.time) } else { proven };
            }
        }
        self.checked.fetch_max(checked, Ordering::Relaxed);
        self.proven.fetch_max(proven, Ordering::Relaxed);
        Ok(())
    }
}

/// What is there if a set could not be made.
fn only_here(own: &Value) -> String {
    format!(". The backup {} has only the data of this server", own["name"].as_str().unwrap_or_default())
}

/// The set that a restore asks for. It is restored whole and has only one moment.
fn wanted_set(ask: &Value) -> ApiResult<Option<&str>> {
    let bad = |m: &str| Err(ApiError::BadRequest(m.into()));
    if ask["set"].is_null() {
        return Ok(None);
    }
    if ["backup", "time", "collection", "as"].iter().any(|k| !ask[*k].is_null()) {
        return bad("a set is restored whole: leave out `backup`, `time`, `collection` and `as`");
    }
    match ask["set"].as_str().filter(|s| time_of(s).is_some()) {
        Some(set) => Ok(Some(set)),
        None => bad("`set` must be the name of a set, like 20260131T100000Z"),
    }
}

/// The backup and the time that a restore asks for.
fn wanted(ask: &Value) -> ApiResult<(Option<&str>, Option<u64>)> {
    let bad = |m: &str| ApiError::BadRequest(m.into());
    let time = match &ask["time"] {
        Value::Null => None,
        t => {
            let t = t.as_str().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok());
            let t = t.ok_or_else(|| bad("`time` must be a time with its zone, like 2026-01-31T10:00:00Z"))?;
            Some(u64::try_from(t.timestamp_millis()).map_err(|_| bad("`time` is too long ago"))?)
        }
    };
    match (ask["backup"].as_str(), time) {
        (Some(n), _) => Ok((Some(n), time)),
        (None, Some(_)) if ask["backup"].is_null() => Ok((None, time)),
        _ => Err(bad("`backup` must be a name or `latest`")),
    }
}

/// Collections that were created or deleted by changes after a backup.
fn follow_names(names: &mut BTreeSet<String>, ops: &[Op]) {
    let name = |k: &[u8]| k.strip_prefix(META.as_bytes()).map(|n| String::from_utf8_lossy(n).into_owned());
    for op in ops {
        match op {
            Op::Put(k, _) => names.extend(name(k)),
            Op::Delete(k) => {
                name(k).map(|n| names.remove(&n));
            }
        }
    }
}

/// The first difference between what was recorded and what was restored.
fn difference(want: &Contents, found: &Contents) -> Option<String> {
    for (name, w) in &want.collections {
        match found.collections.get(name) {
            None => return Some(format!("the collection {name} is missing")),
            Some(f) if f.points != w.points => {
                return Some(format!("the collection {name} has {} points instead of {}", f.points, w.points))
            }
            Some(f) if f != w => return Some(format!("the contents of the collection {name} are different")),
            _ => {}
        }
    }
    if let Some(name) = found.collections.keys().find(|n| !want.collections.contains_key(*n)) {
        return Some(format!("the collection {name} was not in the backup"));
    }
    (want.other != found.other).then(|| "aliases, accounts or settings are different".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_preview_follows_the_changes_after_the_backup() {
        let put = |k: &str| Op::Put(k.into(), b"{}".to_vec());
        let mut names = BTreeSet::from(["old".to_string(), "kept".to_string()]);
        let first = [put("m/collection/new"), put("m/aliases"), put("m/account/user/x"), put("p/1")];
        follow_names(&mut names, &first);
        follow_names(&mut names, &[Op::Delete(b"m/collection/old".to_vec()), put("m/collection/kept")]);
        assert_eq!(names.into_iter().collect::<Vec<_>>(), ["kept", "new"]);
    }

    #[test]
    fn contents_do_not_depend_on_the_files() {
        let dir = tempfile::tempdir().unwrap();
        let put = |k: &[u8], v: &str| Op::Put(k.to_vec(), v.into());
        let point = |n: u64, id: u8| [b"p/".as_slice(), &n.to_be_bytes(), &[id]].concat();
        let write = |name: &str, ops: &[Op]| {
            let mut delta = Delta::new();
            ops.iter().for_each(|o| remember(&mut delta, o));
            write_segment(dir.path(), name, &[], &delta).unwrap();
        };
        let meta = [put(b"m/collection/a", "{\"number\":1}"), put(b"m/aliases", "{}")];
        write("one", &[&meta[..], &[put(&point(1, 1), "x"), put(&point(1, 2), "old")]].concat());
        write("two", &[put(&point(1, 2), "y"), put(&point(1, 3), "z"), Op::Delete(point(1, 1))]);
        write("all", &[&meta[..], &[put(&point(1, 2), "y"), put(&point(1, 3), "z")]].concat());
        write("bad", &[&meta[..], &[put(&point(1, 2), "y"), put(&point(1, 3), "?")]].concat());
        let of = |files: &[&str]| {
            let files: Vec<String> = files.iter().map(|f| f.to_string()).collect();
            contents_of(dir.path(), &files, &mut |_| Ok(())).unwrap()
        };
        let whole = of(&["all"]);
        assert_eq!(whole.collections["a"].points, 2);
        assert_eq!(difference(&whole, &of(&["one", "two"])), None);
        assert!(difference(&whole, &of(&["bad"])).unwrap().contains("different"));
        assert!(difference(&whole, &of(&["one"])).is_some());
        assert!(difference(&whole, &of(&["two"])).unwrap().contains("missing"));
    }
}
