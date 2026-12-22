//! Snapshot files next to the data. One file holds one collection.
use crate::db::Db;
use crate::types::{ApiError, ApiResult};
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::PathBuf;

fn io(e: std::io::Error) -> ApiError {
    ApiError::Storage(e.into())
}

/// Collection and file names come from the client, so nothing that could leave
/// the directory is accepted.
fn folder(db: &Db, collection: &str) -> ApiResult<PathBuf> {
    if collection.is_empty() || collection.starts_with('.') || collection.contains(['/', '\\', '\0']) {
        return Err(ApiError::BadRequest("invalid collection name".into()));
    }
    Ok(db.snapshots.join(collection))
}

pub fn path(db: &Db, collection: &str, file: &str) -> ApiResult<PathBuf> {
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

fn describe(p: &std::path::Path) -> std::io::Result<Value> {
    let m = fs::metadata(p)?;
    let time = chrono::DateTime::<chrono::Utc>::from(m.modified()?).format("%Y-%m-%dT%H:%M:%S").to_string();
    Ok(
        json!({"name": p.file_name().map(|n| n.to_string_lossy()), "size": m.len(), "creation_time": time, "checksum": null}),
    )
}

pub fn create(db: &Db, collection: &str) -> ApiResult<Value> {
    let data = db.export(collection)?;
    let dir = folder(db, collection)?;
    fs::create_dir_all(&dir).map_err(io)?;
    let time = chrono::Utc::now().format("%Y-%m-%d-%H-%M-%S-%3f");
    let to = dir.join(format!("{collection}-{time}.snapshot"));
    let tmp = to.with_extension("partial");
    let write = || {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&data)?;
        f.sync_all()?;
        fs::rename(&tmp, &to)?;
        fs::File::open(&dir)?.sync_all()?;
        describe(&to)
    };
    write().map_err(|e| {
        let _ = fs::remove_file(&tmp);
        io(e)
    })
}

pub fn list(db: &Db, collection: &str) -> ApiResult<Value> {
    db.get(collection)?;
    let Ok(entries) = fs::read_dir(folder(db, collection)?) else { return Ok(json!([])) };
    let files =
        entries.flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|e| e == "snapshot"));
    let mut all: Vec<Value> = files.filter_map(|p| describe(&p).ok()).collect();
    all.sort_by_key(|v| v["name"].as_str().map(String::from));
    Ok(Value::Array(all))
}

pub fn delete(db: &Db, collection: &str, file: &str) -> ApiResult<Value> {
    fs::remove_file(path(db, collection, file)?).map_err(io)?;
    Ok(json!(true))
}

/// Restores from a snapshot of this server: `file:///.../<collection>/<name>`.
pub fn recover(db: &Db, collection: &str, location: &str) -> ApiResult<Value> {
    let mut parts = location.rsplit('/');
    let (file, from) = (parts.next().unwrap_or(""), parts.next().unwrap_or(collection));
    if location.contains("://") && !location.starts_with("file://") {
        return Err(ApiError::BadRequest(
            "only snapshots stored on this server can be recovered; upload others".into(),
        ));
    }
    let data = fs::read(path(db, from, file)?).map_err(io)?;
    db.import(collection, &data)?;
    Ok(json!(true))
}
