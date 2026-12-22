//! Single-writer storage engine for network file systems.
//!
//! * `manifest-<version>` lists the live segments and the live log. The highest
//!   version wins and a version can be published only once.
//! * `OWNER` holds the claim token of the current writer. It is read back from
//!   the server after every log sync and before the write is acknowledged.
//! * Segments are immutable. Logs are append-only and never reopened for
//!   writing after a restart.
use crate::frame;
use crate::fsio::{self, crash_point};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, RwLock};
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
    /// Another process owns the data now.
    Fenced,
    /// An earlier write failed. Reopen to continue.
    Stopped(String),
    TooLarge,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(e) => write!(f, "i/o error: {e}"),
            Error::Corrupt(e) => write!(f, "damaged data: {e}"),
            Error::Fenced => write!(f, "another process took over this data directory"),
            Error::Stopped(e) => write!(f, "writes stopped after an earlier failure: {e}"),
            Error::TooLarge => write!(f, "write is too large"),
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
}

impl Default for Options {
    fn default() -> Self {
        Options { flush_bytes: 64 << 20, max_segments: 8, group_bytes: 8 << 20 }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Manifest {
    format: u32,
    version: u64,
    /// Version at which the current owner claimed the directory.
    epoch: u64,
    token: String,
    segments: Vec<String>,
    log: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Checked {
    crc: u32,
    manifest: String,
}

pub type Map = BTreeMap<Vec<u8>, Vec<u8>>;
type Delta = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

enum Msg {
    Write(Vec<Op>, Sender<Result<()>>),
    Flush(Sender<Result<()>>),
}

pub struct Engine {
    state: Arc<RwLock<Option<Map>>>,
    tx: Option<Sender<Msg>>,
    writer: Option<JoinHandle<()>>,
}

impl Engine {
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Engine> {
        let (writer, map) = Writer::open(dir.as_ref(), options)?;
        let state = Arc::new(RwLock::new(Some(map)));
        let (tx, rx) = channel();
        let shared = state.clone();
        let handle =
            std::thread::Builder::new().name("log-writer".into()).spawn(move || writer.run(rx, shared))?;
        Ok(Engine { state, tx: Some(tx), writer: Some(handle) })
    }

    /// Applies all operations atomically. Returns once they are durable.
    pub fn write(&self, ops: Vec<Op>) -> Result<()> {
        self.send(|done| Msg::Write(ops, done))
    }

    /// Moves the log contents into a segment.
    pub fn flush(&self) -> Result<()> {
        self.send(Msg::Flush)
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

struct Writer {
    dir: PathBuf,
    options: Options,
    manifest: Manifest,
    log: File,
    log_len: u64,
    delta: Delta,
    next_file: u64,
    failed: Option<Error>,
}

impl Writer {
    fn open(dir: &Path, options: Options) -> Result<(Writer, Map)> {
        fs::create_dir_all(dir)?;
        let token = new_token()?;
        let claimed = claim(dir, &token)?;
        crash_point("claimed");
        write_owner(dir, &token)?;
        crash_point("owner-written");

        // The previous owner can no longer acknowledge anything, so the log is final.
        let mut map = Map::new();
        for name in &claimed.segments {
            apply(&mut map, read_segment(dir, name)?);
        }
        let mut delta = Delta::new();
        if let Some(name) = &claimed.log {
            for ops in frame::read_log(&fsio::read_fresh(&dir.join(name))?, name)? {
                for op in &ops {
                    remember(&mut delta, op);
                }
                apply(&mut map, ops);
            }
        }

        let first_log = format!("log-{:020}-{:010}", claimed.epoch, 0);
        let log = fsio::create_new(&dir.join(&first_log))?;
        let mut w = Writer {
            dir: dir.to_path_buf(),
            options,
            manifest: claimed,
            log,
            log_len: 0,
            delta,
            next_file: 1,
            failed: None,
        };
        // Serving starts only if this second commit wins as well.
        w.rotate(first_log)?;
        w.remove_leftovers();
        Ok((w, map))
    }

    fn run(mut self, rx: Receiver<Msg>, state: Arc<RwLock<Option<Map>>>) {
        let mut held = None;
        while let Some(msg) = held.take().or_else(|| rx.recv().ok()) {
            let (first, done) = match msg {
                Msg::Flush(done) => {
                    let r = self.guarded(Self::flush);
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
            if ok && self.log_len >= self.options.flush_bytes {
                // These writes are already durable; a failure stops later ones.
                let _ = self.guarded(Self::flush);
            }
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
        // A new owner removes the old log, which can surface here as a stale
        // file handle. Report the reason instead of the symptom.
        if matches!(r, Err(Error::Io(_))) && matches!(self.check_owner(), Err(Error::Fenced)) {
            r = Err(Error::Fenced);
        }
        if let Err(e) = &r {
            self.failed = Some(e.clone());
        }
        r
    }

    fn append(&mut self, group: &[(Vec<Op>, Sender<Result<()>>)]) -> Result<()> {
        let mut buf = Vec::new();
        for (ops, _) in group {
            frame::encode(&mut buf, self.log_len, &frame::encode_ops(ops)?)?;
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
        Ok(())
    }

    fn check_owner(&self) -> Result<()> {
        if fsio::read_fresh(&self.dir.join("OWNER"))? == self.manifest.token.as_bytes() {
            Ok(())
        } else {
            Err(Error::Fenced)
        }
    }

    fn flush(&mut self) -> Result<()> {
        if self.delta.is_empty() {
            return Ok(());
        }
        let name = self.new_name("log");
        self.log = fsio::create_new(&self.dir.join(&name))?;
        self.log_len = 0;
        self.rotate(name)
    }

    /// Writes the pending changes as a segment and publishes it together with
    /// the new, empty log.
    fn rotate(&mut self, log_name: String) -> Result<()> {
        self.log.sync_all()?;
        let mut next = self.manifest.clone();
        let mut obsolete: Vec<String> = next.log.replace(log_name).into_iter().collect();
        if !self.delta.is_empty() {
            let name = self.new_name("seg");
            let from = self.merge_from(&next.segments)?;
            if from < next.segments.len() {
                let mut merged = Delta::new();
                for old in &next.segments[from..] {
                    for op in read_segment(&self.dir, old)? {
                        remember(&mut merged, &op);
                    }
                }
                merged.extend(self.delta.iter().map(|(k, v)| (k.clone(), v.clone())));
                // Deletions matter only while an older segment can hold the key.
                if from == 0 {
                    merged.retain(|_, v| v.is_some());
                }
                write_segment(&self.dir, &name, merged.iter().map(|(k, v)| (k, v.as_ref())))?;
                obsolete.extend(next.segments.drain(from..));
            } else {
                let changes = self.delta.iter().map(|(k, v)| (k, v.as_ref()));
                write_segment(&self.dir, &name, changes)?;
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
        crash_point("committed-before-cleanup");
        for name in obsolete {
            let _ = fs::remove_file(self.dir.join(name));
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

fn latest_manifest(dir: &Path) -> Result<Option<Manifest>> {
    let mut latest = None;
    for entry in fs::read_dir(dir)? {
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
    let m: Manifest = serde_json::from_str(&checked.manifest).map_err(|_| damaged())?;
    if m.format != 1 || m.version != version {
        return Err(damaged());
    }
    Ok(Some(m))
}

fn commit(dir: &Path, m: &Manifest) -> Result<bool> {
    let json = |e: serde_json::Error| Error::Io(e.to_string());
    let manifest = serde_json::to_string(m).map_err(json)?;
    let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
    let bytes = serde_json::to_vec(&checked).map_err(json)?;
    let tmp = dir.join(format!("tmp-{}", m.token));
    Ok(fsio::publish_exclusive(&tmp, &dir.join(manifest_name(m.version)), &bytes)?)
}

fn claim(dir: &Path, token: &str) -> Result<Manifest> {
    for _ in 0..100 {
        let mut m = latest_manifest(dir)?.unwrap_or(Manifest {
            format: 1,
            version: 0,
            epoch: 0,
            token: String::new(),
            segments: Vec::new(),
            log: None,
        });
        m.version += 1;
        m.epoch = m.version;
        m.token = token.to_string();
        if commit(dir, &m)? {
            return Ok(m);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    Err(Error::Fenced)
}

/// Overwritten in place on purpose: tokens have a fixed length, and keeping the
/// same file lets NFS clients revalidate it with a plain open.
fn write_owner(dir: &Path, token: &str) -> Result<()> {
    let path = dir.join("OWNER");
    let mut f = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
    f.write_all(token.as_bytes())?;
    f.sync_all()?;
    fsio::sync_dir(dir)?;
    Ok(())
}

fn new_token() -> Result<String> {
    let mut random = [0u8; 16];
    io::Read::read_exact(&mut File::open("/dev/urandom")?, &mut random)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    Ok(format!("{now:016x}{:032x}", u128::from_le_bytes(random)))
}

fn write_segment<'a>(
    dir: &Path,
    name: &str,
    entries: impl Iterator<Item = (&'a Vec<u8>, Option<&'a Vec<u8>>)>,
) -> Result<()> {
    let mut out = io::BufWriter::with_capacity(1 << 20, fsio::create_new(&dir.join(name))?);
    let mut frames = 0u64;
    let mut put = |ops: &[Op]| -> Result<()> {
        let mut buf = Vec::new();
        frame::encode(&mut buf, 0, &frame::encode_ops(ops)?)?;
        out.write_all(&buf)?;
        frames += 1;
        Ok(())
    };
    let mut chunk = Vec::new();
    for (k, v) in entries {
        chunk.push(match v {
            Some(v) => Op::Put(k.clone(), v.clone()),
            None => Op::Delete(k.clone()),
        });
        if ops_size(&chunk[chunk.len() - 1..]) > 1 << 20 || chunk.len() == 256 {
            put(&chunk)?;
            chunk.clear();
        }
    }
    if !chunk.is_empty() {
        put(&chunk)?;
    }
    crash_point("segment-half-written");
    // The footer proves that the segment is complete.
    let mut footer = Vec::new();
    frame::encode(&mut footer, frames, b"end")?;
    out.write_all(&footer)?;
    out.into_inner().map_err(|e| Error::Io(e.to_string()))?.sync_all()?;
    Ok(())
}

fn read_segment(dir: &Path, name: &str) -> Result<Vec<Op>> {
    let damaged = || Error::Corrupt(name.to_string());
    let buf = fsio::read_fresh(&dir.join(name))?;
    let (mut ops, mut at, mut frames) = (Vec::new(), 0, 0u64);
    loop {
        let (count, payload, next) = frame::decode(&buf, at).ok_or_else(damaged)?;
        if next == buf.len() {
            return if payload == b"end" && count == frames { Ok(ops) } else { Err(damaged()) };
        }
        ops.append(&mut frame::decode_ops(payload).ok_or_else(damaged)?);
        frames += 1;
        at = next;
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

fn remember(delta: &mut Delta, op: &Op) {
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
