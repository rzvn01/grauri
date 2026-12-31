//! Snapshot files next to the data. One file holds one collection, or all of them.
use crate::db::Db;
use crate::types::{ApiError, ApiResult};
use serde_json::{json, Value};
use std::fs;
use std::io::{BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::Ordering;

fn io(e: std::io::Error) -> ApiError {
    ApiError::Storage(e.into())
}

/// Collection and file names come from the client, so nothing that could leave
/// the directory is accepted.
fn folder(db: &Db, collection: Option<&str>) -> ApiResult<PathBuf> {
    let Some(collection) = collection else { return Ok(db.snapshots.clone()) };
    if collection.is_empty() || collection.starts_with('.') || collection.contains(['/', '\\', '\0']) {
        return Err(ApiError::BadRequest("invalid collection name".into()));
    }
    Ok(db.snapshots.join(collection))
}

/// Without a collection, the snapshots of the whole storage are meant everywhere.
pub fn path(db: &Db, collection: Option<&str>, file: &str) -> ApiResult<PathBuf> {
    let missing = || ApiError::NotFound(format!("Not found: Snapshot {file} not found"));
    if !file.ends_with(".snapshot") || file.starts_with('.') || file.contains(['/', '\\', '\0']) {
        return Err(missing());
    }
    let p = folder(db, collection)?.join(file);
    if p.is_file() {
        Ok(p)
    } else {
        Err(missing())
    }
}

/// Lists the snapshots of collections that were deleted. They stay for a restore, but
/// whoever may read only a new collection of the same name must not get them.
const EARLIER: &str = ".earlier";

fn names_in(dir: &std::path::Path) -> std::io::Result<Vec<String>> {
    let names = match fs::read_dir(dir) {
        Ok(entries) => entries.map(|e| Ok(e?.file_name().to_string_lossy().into_owned())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let names: std::io::Result<Vec<String>> = names.collect();
    Ok(names?.into_iter().filter(|n| n.ends_with(".snapshot")).collect())
}

/// Called before a collection, or an alias of it, is deleted.
pub fn detach(db: &Db, collection: &str) -> ApiResult<()> {
    // Older names may be ones that never had a folder.
    let Ok(dir) = folder(db, Some(collection)) else { return Ok(()) };
    let names = names_in(&dir).map_err(io)?;
    if names.is_empty() {
        return Ok(());
    }
    let tmp = dir.join(".earlier.partial");
    let write = || {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(&names)?)?;
        f.sync_all()?;
        fs::rename(&tmp, dir.join(EARLIER))?;
        fs::File::open(&dir)?.sync_all()
    };
    write().map_err(io)
}

/// Removes what unfinished snapshots left behind, here and in the folders of the collections.
/// Only for whoever leads. With `age`, those that somebody changed more recently stay.
pub(crate) fn sweep(snapshots: &std::path::Path, age: Option<std::time::Duration>) {
    let old = |f: &std::path::Path| {
        let since = || fs::metadata(f).ok()?.modified().ok()?.elapsed().ok();
        age.is_none_or(|age| since().is_some_and(|s| s > age))
    };
    let files = |dir: &std::path::Path| -> Vec<PathBuf> {
        fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path()).collect()
    };
    for p in files(snapshots) {
        for f in if p.is_dir() { files(&p) } else { vec![p] } {
            if f.extension().is_some_and(|e| e == "partial") && f.is_file() && old(&f) {
                let _ = fs::remove_file(f);
            }
        }
    }
}

/// Snapshots under this name that belong to a deleted collection.
pub fn earlier(db: &Db, collection: &str) -> ApiResult<Vec<String>> {
    match fs::read(folder(db, Some(collection))?.join(EARLIER)) {
        Ok(b) => serde_json::from_slice(&b).map_err(|e| io(e.into())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(io(e)),
    }
}

fn describe(p: &std::path::Path) -> std::io::Result<Value> {
    let m = fs::metadata(p)?;
    let time = chrono::DateTime::<chrono::Utc>::from(m.modified()?).format("%Y-%m-%dT%H:%M:%S").to_string();
    Ok(
        json!({"name": p.file_name().map(|n| n.to_string_lossy()), "size": m.len(), "creation_time": time, "checksum": null}),
    )
}

/// Stops before the disk is full: the data itself needs the rest.
struct Careful<'a, W> {
    to: W,
    db: &'a Db,
    since: usize,
}

impl<W: Write> Write for Careful<'_, W> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.since += b.len();
        if self.since > 32 << 20 {
            self.since = 0;
            if let Some(free) = self.db.tight() {
                return Err(std::io::Error::other(crate::Error::Full(free)));
            }
        }
        self.to.write(b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.to.flush()
    }
}

/// A file that is being written. What is left of it goes away, also after a panic.
struct Unfinished(PathBuf);

impl Drop for Unfinished {
    fn drop(&mut self) {
        // Once it is complete, it has another name.
        let _ = fs::remove_file(&self.0);
    }
}

/// How often a snapshot of everything begins if collections go away meanwhile.
const TRIES: usize = 3;

/// Writes a collection, or everything, into a file.
pub fn create(db: &Db, collection: Option<&str>) -> ApiResult<Value> {
    if let Some(c) = collection {
        db.get(c)?;
    }
    if let Some(free) = db.tight() {
        return Err(crate::Error::Full(free).into());
    }
    let dir = folder(db, collection)?;
    crate::fsio::make_folder(&dir).map_err(io)?;
    let time = chrono::Utc::now().format("%Y-%m-%d-%H-%M-%S-%3f");
    let to = dir.join(format!("{}-{time}.snapshot", collection.unwrap_or("full-snapshot")));
    let Unfinished(tmp) = &Unfinished(to.with_extension("partial"));
    let write = || {
        let mut f = BufWriter::with_capacity(1 << 20, fs::File::create(tmp).map_err(io)?);
        db.export(collection, &mut Careful { to: &mut f, db, since: 0 })?;
        f.flush().map_err(io)?;
        f.get_ref().sync_all().map_err(io)?;
        fs::rename(tmp, &to).map_err(io)?;
        fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(io)?;
        describe(&to).map_err(io)
    };
    for _ in 1..TRIES {
        match write() {
            // A collection with parts in several cells was deleted or replaced before it was read.
            // The file begins with the names of all collections, so it is written again.
            Err(ApiError::NotFound(_)) if collection.is_none() => {}
            done => return done,
        }
    }
    write()
}

fn files_in(dir: &std::path::Path) -> Vec<Value> {
    let Ok(entries) = fs::read_dir(dir) else { return Vec::new() };
    let files =
        entries.flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|e| e == "snapshot"));
    let mut all: Vec<Value> = files.filter_map(|p| describe(&p).ok()).collect();
    all.sort_by_key(|v| v["name"].as_str().map(String::from));
    all
}

/// The files of a collection, or those of everything.
pub fn list(db: &Db, collection: Option<&str>) -> ApiResult<Value> {
    if let Some(c) = collection {
        db.get(c)?;
    }
    Ok(Value::Array(files_in(&folder(db, collection)?)))
}

pub fn deleted(db: &Db) -> ApiResult<Value> {
    let loads = db.loads.load(Ordering::SeqCst);
    if db.ha.as_ref().is_some_and(|h| !h.state().ready) {
        return Err(ApiError::Standby);
    }
    let entries = fs::read_dir(&db.snapshots).into_iter().flatten().flatten();
    let mut names: Vec<String> = entries.filter_map(|e| e.file_name().into_string().ok()).collect();
    names.retain(|n| !n.starts_with('.') && matches!(db.find(n), Err(ApiError::NotFound(_))));
    names.sort();
    let mut all = Vec::new();
    for name in names {
        for mut file in files_in(&db.snapshots.join(&name)) {
            if !file["name"].as_str().is_some_and(|n| n.starts_with('.')) {
                file["collection"] = json!(name);
                all.push(file);
            }
        }
    }
    if db.loads.load(Ordering::SeqCst) != loads {
        return Err(ApiError::Standby);
    }
    Ok(Value::Array(all))
}

/// Deletes a file.
pub fn delete(db: &Db, collection: Option<&str>, file: &str) -> ApiResult<Value> {
    fs::remove_file(path(db, collection, file)?).map_err(io)?;
    Ok(json!(true))
}

/// Restores from a snapshot of this server: `file:///.../<collection>/<name>`.
pub fn recover(db: &Db, collection: Option<&str>, location: &str, replace: bool) -> ApiResult<Value> {
    let mut parts = location.rsplit('/');
    let file = parts.next().unwrap_or("");
    let from = collection.map(|c| parts.next().unwrap_or(c));
    if location.contains("://") && !location.starts_with("file://") {
        return Err(ApiError::BadRequest(
            "only snapshots stored on this server can be recovered; upload others".into(),
        ));
    }
    read(db, collection, &path(db, from, file)?, replace)
}

/// Brings the contents of a file back.
pub fn read(db: &Db, collection: Option<&str>, file: &std::path::Path, replace: bool) -> ApiResult<Value> {
    let mut f = BufReader::with_capacity(1 << 20, fs::File::open(file).map_err(io)?);
    let done = db.import(collection, replace, &mut f)?;
    Ok(if collection.is_some() { json!(true) } else { json!({"collections": done}) })
}
