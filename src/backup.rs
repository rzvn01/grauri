//! Backups to S3.
//!
//! Segments never change, so a backup uploads only those that the bucket does
//! not have. They are stored under the hash of their contents:
//!
//! * `files/<sha256>` segments, shared by all backups
//! * `backups/<time>.json` what one backup consists of, written last
use crate::db::Db;
use crate::s3::{hex, S3};
use crate::types::{ApiError, ApiResult};
use parking_lot::Mutex;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

/// This many of the newest backups are kept regardless of their age.
const KEEP_LEAST: usize = 3;

type Result<T> = std::result::Result<T, String>;

#[derive(Serialize, Deserialize, Clone)]
struct File {
    sha256: String,
    size: u64,
}

#[derive(Serialize, Deserialize, Clone)]
struct Index {
    format: u32,
    created: String,
    grauri: String,
    /// Oldest first, as the engine joins them.
    files: Vec<File>,
    /// Points per collection.
    collections: BTreeMap<String, u64>,
}

pub struct Backup {
    s3: S3,
    pub every: Duration,
    keep_days: i64,
    running: Mutex<HashMap<String, File>>,
    runtime: tokio::runtime::Handle,
    /// Unix time of the newest good backup, 0 if unknown.
    pub last: AtomicI64,
    pub failures: AtomicU64,
    /// Bytes of the newest backup, and what it had to upload.
    pub size: AtomicU64,
    pub uploaded: AtomicU64,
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

fn time_of(name: &str) -> Option<i64> {
    let t = chrono::NaiveDateTime::parse_from_str(name, "%Y%m%dT%H%M%SZ").ok()?;
    Some(t.and_utc().timestamp())
}

impl Backup {
    pub fn new(s3: S3, every: Duration, keep_days: i64, runtime: tokio::runtime::Handle) -> Backup {
        Backup {
            s3,
            every,
            keep_days,
            running: Mutex::default(),
            runtime,
            last: AtomicI64::new(0),
            failures: AtomicU64::new(0),
            size: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
        }
    }

    /// Names of the backups, oldest first.
    async fn names(&self) -> Result<Vec<String>> {
        let all = self.s3.list("backups/").await?;
        let name = |k: &str| Some(k.strip_prefix("backups/")?.strip_suffix(".json")?.to_string());
        let mut names: Vec<String> = all.iter().filter_map(|o| name(&o.key)).collect();
        names.retain(|n| time_of(n).is_some());
        names.sort();
        Ok(names)
    }

    async fn index(&self, name: &str) -> Result<Index> {
        let mut raw = Vec::new();
        self.s3
            .get(&format!("backups/{name}.json"), |b| {
                raw.extend_from_slice(b);
                Ok(())
            })
            .await?;
        let i: Index = serde_json::from_slice(&raw).map_err(|e| format!("backup {name}: {e}"))?;
        if i.format == 1 {
            Ok(i)
        } else {
            Err(format!("backup {name} was made by a newer version"))
        }
    }

    /// Downloads a file, optionally to `to`, and compares its contents.
    async fn fetch(&self, f: &File, to: Option<&Path>) -> Result<()> {
        let mut out = to.map(std::fs::File::create).transpose().map_err(|e| e.to_string())?;
        let (mut hash, mut size) = (Context::new(&SHA256), 0);
        self.s3
            .get(&key(f), |b| {
                hash.update(b);
                size += b.len() as u64;
                out.as_mut().map_or(Ok(()), |o| o.write_all(b)).map_err(|e| e.to_string())
            })
            .await?;
        if size != f.size || hex(hash.finish().as_ref()) != f.sha256 {
            return Err(format!("the file {} in the backup storage is damaged", f.sha256));
        }
        Ok(())
    }

    /// Makes a backup now.
    pub fn run(&self, db: &Db) -> ApiResult<Value> {
        let mut known =
            self.running.try_lock().ok_or_else(|| ApiError::Conflict("a backup is running".into()))?;
        let frozen = db.freeze()?;
        let start = Instant::now();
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
            let there: HashMap<String, u64> =
                self.s3.list("files/").await?.into_iter().map(|o| (o.key, o.size)).collect();
            let mut uploaded = 0;
            for (name, f) in frozen.segments.iter().zip(&files) {
                if there.get(&key(f)) != Some(&f.size) {
                    self.s3.put_file(&key(f), &db.dir().join(name)).await?;
                    // Read back what was stored.
                    self.fetch(f, None).await?;
                    uploaded += f.size;
                }
            }
            // One older file per backup, so that silent damage is found.
            let old: Vec<&File> = files.iter().filter(|f| there.contains_key(&key(f))).collect();
            if !old.is_empty() {
                let pick = uuid::Uuid::new_v4().as_u128() % old.len() as u128;
                let f = old[pick as usize];
                if let Err(e) = self.fetch(f, None).await {
                    // The local file is good: replace the damaged one.
                    eprintln!("backup: {e}; storing it again");
                    let at = files.iter().position(|x| x.sha256 == f.sha256).unwrap_or(0);
                    self.s3.put_file(&key(f), &db.dir().join(&frozen.segments[at])).await?;
                    self.fetch(f, None).await?;
                }
            }
            // A leader that was replaced meanwhile must not name a backup.
            if !db.still_leads() {
                return Err("another instance leads now".to_string());
            }
            let created = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
            let index = Index {
                format: 1,
                created: created.clone(),
                grauri: env!("CARGO_PKG_VERSION").into(),
                files,
                collections: frozen.collections.clone(),
            };
            let body = serde_json::to_vec_pretty(&index).map_err(|e| e.to_string())?;
            self.s3.put(&format!("backups/{created}.json"), body).await?;
            let size: u64 = index.files.iter().map(|f| f.size).sum();
            self.last.store(time_of(&created).unwrap_or(0), Ordering::Relaxed);
            self.size.store(size, Ordering::Relaxed);
            self.uploaded.store(uploaded, Ordering::Relaxed);
            Ok(json!({"name": created, "size": size, "uploaded": uploaded, "collections": index.collections}))
        };
        let result = self.runtime.block_on(work);
        drop(frozen);
        match result {
            Ok(v) => {
                let (size, new) = (&v["size"], &v["uploaded"]);
                println!("backup {} done in {:.1?}: {size} bytes, {new} new", v["name"], start.elapsed());
                if let Err(e) = self.runtime.block_on(self.clean()) {
                    eprintln!("backup: old backups were not removed: {e}");
                }
                Ok(v)
            }
            Err(e) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("backup failed: {e}");
                Err(ApiError::Outside(format!("backup failed: {e}")))
            }
        }
    }

    /// Removes backups that are too old, and files that no backup uses.
    async fn clean(&self) -> Result<()> {
        let now = chrono::Utc::now();
        let mut names = self.names().await?;
        let limit = now.timestamp() - self.keep_days * 86_400;
        let old = names.len().saturating_sub(KEEP_LEAST);
        let gone: Vec<String> =
            names[..old].iter().filter(|n| time_of(n).is_some_and(|t| t < limit)).cloned().collect();
        for n in &gone {
            self.s3.delete(&format!("backups/{n}.json")).await?;
        }
        names.retain(|n| !gone.contains(n));
        // If any index cannot be read, nothing is deleted.
        let mut used = HashSet::new();
        for n in &names {
            used.extend(self.index(n).await?.files.iter().map(key));
        }
        // A backup that is just being made has files without an index.
        let day = (now - chrono::Duration::days(1)).format("%Y-%m-%dT%H:%M:%S").to_string();
        for o in self.s3.list("files/").await? {
            if !used.contains(&o.key) && !o.modified.is_empty() && o.modified < day {
                self.s3.delete(&o.key).await?;
            }
        }
        Ok(())
    }

    pub fn list(&self) -> ApiResult<Value> {
        let work = async {
            let mut out = Vec::new();
            for n in self.names().await? {
                let i = self.index(&n).await?;
                let size: u64 = i.files.iter().map(|f| f.size).sum();
                out.push(json!({"name": n, "size": size, "grauri": i.grauri, "collections": i.collections}));
            }
            Ok(Value::Array(out))
        };
        self.runtime.block_on(work).map_err(ApiError::Outside)
    }

    /// Restores one collection or everything into the running database.
    pub fn restore(&self, db: &Db, ask: &Value) -> ApiResult<Value> {
        let bad = |m: &str| ApiError::BadRequest(m.into());
        let name = ask["backup"].as_str().ok_or_else(|| bad("`backup` must be a name or `latest`"))?;
        let only = ask["collection"].as_str();
        let to = ask["as"].as_str();
        if to.is_some() && only.is_none() {
            return Err(bad("`as` needs `collection`"));
        }
        let replace = ask["replace"].as_bool().unwrap_or(false);
        let dir = db.scratch("restore")?;
        let work = async {
            let names = self.names().await?;
            let name = if name == "latest" { names.last() } else { names.iter().find(|n| *n == name) };
            let Some(name) = name.cloned() else { return Ok(None) };
            let index = self.index(&name).await?;
            if only.is_some_and(|c| !index.collections.contains_key(c)) {
                return Ok(None);
            }
            let mut files = Vec::new();
            for (n, f) in index.files.iter().enumerate() {
                let file = format!("seg-{n:010}");
                self.fetch(f, Some(&dir.path().join(&file))).await?;
                files.push(file);
            }
            Ok(Some((name, files)))
        };
        let found = self.runtime.block_on(work).map_err(ApiError::Outside)?;
        let (name, files) =
            found.ok_or_else(|| ApiError::NotFound("no such backup, or it has no such collection".into()))?;
        let restored = db.restore(dir.path(), &files, only, to, replace)?;
        println!("restored {restored:?} from backup {name}");
        Ok(json!({"backup": name, "collections": restored}))
    }

    /// Makes backups on time while this instance leads.
    pub fn schedule(self: &Arc<Backup>, db: Weak<Db>) {
        let me = self.clone();
        let work = move || {
            let mut wait = Duration::from_secs(10);
            loop {
                std::thread::sleep(wait);
                let Some(db) = db.upgrade() else { return };
                wait = Duration::from_secs(20);
                if !db.still_leads() {
                    me.last.store(0, Ordering::Relaxed);
                    continue;
                }
                if me.last.load(Ordering::Relaxed) == 0 {
                    // A new leader asks the bucket what the last one did.
                    match me.runtime.block_on(me.names()) {
                        Ok(n) => {
                            me.last.store(n.last().and_then(|n| time_of(n)).unwrap_or(1), Ordering::Relaxed)
                        }
                        Err(e) => {
                            me.failures.fetch_add(1, Ordering::Relaxed);
                            eprintln!("backup: {e}");
                            wait = Duration::from_secs(300);
                            continue;
                        }
                    }
                }
                let age = chrono::Utc::now().timestamp() - me.last.load(Ordering::Relaxed);
                if age >= me.every.as_secs() as i64 && me.run(&db).is_err() {
                    wait = Duration::from_secs(300);
                }
            }
        };
        std::thread::Builder::new().name("backup".into()).spawn(work).expect("thread starts");
    }
}
