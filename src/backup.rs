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
mod check;
mod contents;
mod index;
mod make;

use check::only_here;
use contents::{contents_of, difference, follow_names, hash_file, Care, Contents, Later, Step};
pub use index::Holds;
pub(crate) use index::Index;
use index::{key, name_of, time_of, wanted, wanted_set, File, Outcome, Part, Set};
use make::cells_of;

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

type Result<T> = std::result::Result<T, String>;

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
    /// A failure to read `key`: damage if it is gone, otherwise a reason to try again.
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

impl Backup {
    /// Prepares backups to a bucket. Nothing is sent before `schedule`.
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

    /// An object of the bucket.
    pub(crate) async fn read(&self, key: &str) -> Result<Vec<u8>> {
        let mut raw = Vec::new();
        let add = |b: &[u8]| {
            raw.extend_from_slice(b);
            Ok(())
        };
        self.s3.get(key, add).await?;
        Ok(raw)
    }

    /// What belongs to a backup.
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

    /// What is going on now, also when somebody else has started it.
    pub fn activity(&self) -> Value {
        json!({"backup": self.running.is_locked(), "check": self.checking.is_locked(), "restore": self.restoring.is_locked()})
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
}

#[cfg(test)]
mod tests;
