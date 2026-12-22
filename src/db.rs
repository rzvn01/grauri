//! Collections on top of the storage engine.
use crate::collection::{self, Change, Inner, Params};
use crate::engine::{Engine, Error, Op, Options};
use crate::filter::Filter;
use crate::frame;
use crate::index::Field;
use crate::types::{ApiError, ApiResult, Point, PointId, Vector};
use parking_lot::{Mutex, RwLock};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

const ALIASES: &[u8] = b"m/aliases";
const META: &str = "m/collection/";
/// Marks frames of a snapshot, version 1.
const SNAPSHOT: u64 = 0x5653_4e41_5001;

pub struct Collection {
    number: u64,
    /// The settings as the client sent them.
    pub config: RwLock<Value>,
    pub inner: RwLock<Inner>,
    /// Serialises changes; true once the collection is deleted.
    dropped: Mutex<bool>,
    operations: AtomicU64,
}

pub struct Db {
    engine: Engine,
    pub snapshots: PathBuf,
    cache: PathBuf,
    collections: RwLock<BTreeMap<String, Arc<Collection>>>,
    aliases: RwLock<BTreeMap<String, String>>,
    admin: Mutex<u64>,
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError::BadRequest(m.into())
}

type Names = (BTreeMap<String, Params>, BTreeMap<String, bool>);

fn parse_config(c: &Value) -> ApiResult<Names> {
    let mut dense = BTreeMap::new();
    if c["vectors"].get("size").is_some_and(|s| !s.is_object()) {
        dense.insert(String::new(), collection::parse_params(&c["vectors"], c)?);
    } else if let Some(named) = c["vectors"].as_object() {
        for (n, v) in named {
            dense.insert(n.clone(), collection::parse_params(v, c)?);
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
    let mut k = b"p/".to_vec();
    k.extend_from_slice(&number.to_be_bytes());
    id.key(&mut k);
    k
}

impl Collection {
    fn new(meta: &Value, cache: &Path) -> ApiResult<Collection> {
        let (mut dense, sparse) = parse_config(&meta["config"])?;
        dense.values_mut().for_each(|p| p.cache = cache.to_path_buf());
        let mut inner = Inner::new(&dense, &sparse);
        for (k, v) in meta["schema"].as_object().into_iter().flatten() {
            inner.set_schema(k, Some(Field::new(v)?));
        }
        Ok(Collection {
            number: meta["number"].as_u64().ok_or_else(|| bad("collection has no number"))?,
            config: RwLock::new(meta["config"].clone()),
            inner: RwLock::new(inner),
            dropped: Mutex::new(false),
            operations: AtomicU64::new(0),
        })
    }

    fn meta(&self) -> Vec<u8> {
        let inner = self.inner.read();
        let schema: Map<String, Value> =
            inner.schema().iter().map(|(k, f)| (k.clone(), f.spec.clone())).collect();
        serde_json::to_vec(&json!({"number": self.number, "config": *self.config.read(), "schema": schema}))
            .unwrap()
    }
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

    fn slots(&self, inner: &Inner) -> Vec<u32> {
        match self {
            Selector::Ids(ids) => ids.iter().filter_map(|i| inner.slot(*i)).collect(),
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

pub fn remove_at(root: &mut Map<String, Value>, path: &str) {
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

impl Update {
    fn changes(self, inner: &Inner) -> ApiResult<Vec<Change>> {
        let edit = |to: &Selector, f: &dyn Fn(&mut Point)| {
            let edited = to.slots(inner).into_iter().map(|s| {
                let mut p = inner.point(s);
                f(&mut p);
                Change::Payload(p)
            });
            Ok(edited.collect())
        };
        match self {
            Update::Upsert { mut points, mode, only } => {
                for p in &mut points {
                    inner.prepare(&mut p.vectors)?;
                }
                let only = only.as_ref().map(|f| vec![f]);
                points.retain(|p| match inner.slot(p.id) {
                    Some(s) => mode != Mode::InsertOnly && inner.matches(s, only.as_deref()),
                    None => mode != Mode::UpdateOnly,
                });
                Ok(points.into_iter().map(Change::Put).collect())
            }
            Update::Delete(sel) => {
                Ok(sel.slots(inner).into_iter().map(|s| Change::Delete(inner.id(s))).collect())
            }
            Update::SetPayload { payload, at, replace, to } => edit(&to, &|p| match &at {
                _ if replace => p.payload = payload.clone(),
                Some(path) => set_at(&mut p.payload, path, &payload),
                None => merge(&mut p.payload, &payload),
            }),
            Update::DeletePayload(keys, to) => {
                edit(&to, &|p| keys.iter().for_each(|k| remove_at(&mut p.payload, k)))
            }
            Update::ClearPayload(to) => edit(&to, &|p| p.payload.clear()),
            Update::DeleteVectors(names, to) => {
                if let Some(n) = names.iter().find(|n| !inner.has_vector_name(n)) {
                    return Err(bad(format!("Wrong input: Not existing vector name error: {n}")));
                }
                let edited = to.slots(inner).into_iter().map(|s| {
                    let mut p = inner.point(s);
                    p.vectors.retain(|(n, _)| !names.contains(n));
                    Change::Put(p)
                });
                Ok(edited.collect())
            }
            Update::SetVectors(list, only) => {
                let only = only.as_ref().map(|f| vec![f]);
                let mut points: BTreeMap<PointId, Point> = BTreeMap::new();
                for (id, mut vectors) in list {
                    inner.prepare(&mut vectors)?;
                    let slot = inner.slot(id).ok_or_else(|| {
                        ApiError::NotFound(format!("Not found: No point with id {} found", id.json()))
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
        }
    }
}

impl Db {
    pub fn open(dir: &Path) -> Result<Arc<Db>, Error> {
        let cache = std::env::var_os("GRAURI_CACHE").map_or_else(|| dir.join("cache"), PathBuf::from);
        // Left behind by the last run.
        for old in std::fs::read_dir(&cache).into_iter().flatten().flatten() {
            let _ = std::fs::remove_file(old.path());
        }
        let damaged = |k: &[u8]| Error::Corrupt(format!("entry {}", String::from_utf8_lossy(k)));
        let mut collections = BTreeMap::new();
        let mut aliases = BTreeMap::new();
        let mut orphans = Vec::new();
        let mut last = 0;
        let mut by_number: BTreeMap<u64, Arc<Collection>> = BTreeMap::new();
        let engine = Engine::open_with(dir, Options::default(), &mut |k, v| {
            if k == ALIASES {
                aliases = serde_json::from_slice(&v).map_err(|_| damaged(&k))?;
            } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
                let meta: Value = serde_json::from_slice(&v).map_err(|_| damaged(&k))?;
                let c = Arc::new(Collection::new(&meta, &cache).map_err(|_| damaged(&k))?);
                by_number.insert(c.number, c.clone());
                collections.insert(String::from_utf8_lossy(name).into_owned(), c);
            } else {
                let number = k.get(2..10).map(|b| u64::from_be_bytes(b.try_into().unwrap()));
                let number = number.ok_or_else(|| damaged(&k))?;
                let Some(c) = by_number.get(&number) else {
                    // Left behind by an interrupted restore.
                    orphans.push(Op::Delete(k));
                    last = last.max(number);
                    return Ok(());
                };
                let p = PointId::from_key(&k[10..]).and_then(|id| Point::decode(id, &v));
                c.inner.write().apply(Change::Put(p.ok_or_else(|| damaged(&k))?));
            }
            Ok(())
        })?;
        let last = last.max(by_number.keys().last().copied().unwrap_or(0));
        for chunk in orphans.chunks(10_000) {
            engine.write(chunk.to_vec())?;
        }
        let db = Arc::new(Db {
            engine,
            snapshots: dir.join("snapshots"),
            cache,
            collections: RwLock::new(collections),
            aliases: RwLock::new(aliases),
            admin: Mutex::new(last),
        });
        let weak = Arc::downgrade(&db);
        std::thread::Builder::new().name("indexer".into()).spawn(move || index_loop(weak))?;
        Ok(db)
    }

    pub fn names(&self) -> Vec<String> {
        self.collections.read().keys().cloned().collect()
    }

    pub fn aliases(&self) -> BTreeMap<String, String> {
        self.aliases.read().clone()
    }

    pub fn get(&self, name: &str) -> ApiResult<Arc<Collection>> {
        let real = self.aliases.read().get(name).cloned().unwrap_or_else(|| name.to_string());
        let found = self.collections.read().get(&real).cloned();
        found.ok_or_else(|| ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")))
    }

    pub fn create(&self, name: &str, config: Value) -> ApiResult<()> {
        if name.is_empty() || name.len() > 255 || name.contains(['/', '\\', '\0']) {
            return Err(bad(format!("invalid collection name `{name}`")));
        }
        let mut last = self.admin.lock();
        if self.collections.read().contains_key(name) || self.aliases.read().contains_key(name) {
            return Err(ApiError::Conflict(format!("Wrong input: Collection `{name}` already exists!")));
        }
        let c = Collection::new(&json!({"number": *last + 1, "config": config, "schema": {}}), &self.cache)?;
        self.engine.write(vec![Op::Put(format!("{META}{name}").into(), c.meta())])?;
        *last += 1;
        self.collections.write().insert(name.to_string(), Arc::new(c));
        Ok(())
    }

    /// Stores new settings. The index is built again if they concern it.
    pub fn change_settings(&self, name: &str, new: &Value) -> ApiResult<()> {
        let real = self.aliases().get(name).cloned().unwrap_or_else(|| name.to_string());
        let c = self.get(name)?;
        let _changes = self.lock(&c, name)?;
        let old = c.config.read().clone();
        let mut config = old.clone();
        for (k, v) in new.as_object().into_iter().flatten().filter(|(_, v)| !v.is_null()) {
            match (config[k].as_object_mut(), v) {
                (Some(have), Value::Object(v)) => {
                    have.extend(v.clone().into_iter().filter(|(_, v)| !v.is_null()))
                }
                _ => config[k] = v.clone(),
            }
        }
        let (dense, _) = parse_config(&config)?;
        *c.config.write() = config;
        let written = self.engine.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        if let Err(e) = written {
            *c.config.write() = old;
            return Err(e.into());
        }
        c.inner.write().change_index(&dense);
        Ok(())
    }

    pub fn delete(&self, name: &str) -> ApiResult<bool> {
        let _admin = self.admin.lock();
        let Some(c) = self.collections.read().get(name).cloned() else {
            return Ok(false);
        };
        let mut dropped = c.dropped.lock();
        let mut aliases = self.aliases.read().clone();
        aliases.retain(|_, to| to != name);
        let mut ops: Vec<Op> = {
            let inner = c.inner.read();
            inner.scan(None, None).map(|s| Op::Delete(point_key(c.number, inner.id(s)))).collect()
        };
        ops.push(Op::Delete(format!("{META}{name}").into()));
        ops.push(Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap()));
        self.engine.write(ops)?;
        *dropped = true;
        *self.aliases.write() = aliases;
        self.collections.write().remove(name);
        Ok(true)
    }

    /// Everything needed to rebuild the collection: checksummed frames, the
    /// settings first, then the points, then their number.
    pub fn export(&self, name: &str) -> ApiResult<Vec<u8>> {
        let c = self.get(name)?;
        let meta = c.meta();
        let inner = c.inner.read();
        let mut out = Vec::new();
        frame::encode(&mut out, SNAPSHOT, &meta)?;
        for slot in inner.scan(None, None) {
            let p = inner.point(slot);
            let mut row = Vec::new();
            p.id.key(&mut row);
            let mut row = [vec![row.len() as u8], row].concat();
            row.extend(p.encode());
            frame::encode(&mut out, SNAPSHOT, &row)?;
        }
        frame::encode(&mut out, SNAPSHOT, &(inner.len() as u64).to_le_bytes())?;
        Ok(out)
    }

    /// Replaces or creates the collection. It becomes visible only when complete.
    pub fn import(&self, name: &str, data: &[u8]) -> ApiResult<()> {
        let damaged = || bad("the snapshot is damaged or of another format");
        let mut frames = Vec::new();
        let mut at = 0;
        while at < data.len() {
            let (kind, row, next) = frame::decode(data, at).ok_or_else(damaged)?;
            if kind != SNAPSHOT {
                return Err(damaged());
            }
            frames.push(row);
            at = next;
        }
        let [meta, rows @ .., count] = &frames[..] else { return Err(damaged()) };
        if *count != (rows.len() as u64).to_le_bytes() {
            return Err(damaged());
        }
        let mut meta: Value = serde_json::from_slice(meta).map_err(|_| damaged())?;
        let mut number = self.admin.lock();
        if self.aliases.read().contains_key(name) {
            return Err(ApiError::Conflict(format!("Wrong input: Alias `{name}` already exists!")));
        }
        *number += 1;
        meta["number"] = json!(*number);
        let c = Collection::new(&meta, &self.cache)?;
        for rows in rows.chunks(500) {
            let mut ops = Vec::new();
            for row in rows {
                let (id, point) = row
                    .split_first()
                    .and_then(|(n, r)| r.split_at_checked(*n as usize))
                    .ok_or_else(damaged)?;
                let p = PointId::from_key(id).and_then(|id| Point::decode(id, point)).ok_or_else(damaged)?;
                ops.push(Op::Put(point_key(c.number, p.id), point.to_vec()));
                c.inner.write().apply(Change::Put(p));
            }
            self.engine.write(ops)?;
        }
        let old = self.collections.read().get(name).cloned();
        let mut dropped = old.as_ref().map(|o| o.dropped.lock());
        self.engine.write(vec![Op::Put(format!("{META}{name}").into(), c.meta())])?;
        self.collections.write().insert(name.to_string(), Arc::new(c));
        if let (Some(old), Some(dropped)) = (&old, &mut dropped) {
            **dropped = true;
            let inner = old.inner.read();
            let gone = inner.scan(None, None).map(|s| Op::Delete(point_key(old.number, inner.id(s))));
            self.engine.write(gone.collect())?;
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
                if !all.contains_key(&to) {
                    return Err(ApiError::NotFound(format!("Not found: Collection `{to}` doesn't exist!")));
                }
                if all.contains_key(&name) {
                    return Err(ApiError::Conflict(format!(
                        "Wrong input: Collection `{name}` already exists!"
                    )));
                }
                aliases.insert(name, to);
            } else if let Some(x) = a.get("delete_alias") {
                let name = text(&x["alias_name"])?;
                aliases.remove(&name).ok_or_else(|| missing(&name))?;
            } else if let Some(x) = a.get("rename_alias") {
                let old = text(&x["old_alias_name"])?;
                let to = aliases.remove(&old).ok_or_else(|| missing(&old))?;
                aliases.insert(text(&x["new_alias_name"])?, to);
            } else {
                return Err(bad("unknown alias action"));
            }
        }
        self.engine.write(vec![Op::Put(ALIASES.into(), serde_json::to_vec(&aliases).unwrap())])?;
        *self.aliases.write() = aliases;
        Ok(())
    }

    /// `spec` is None to remove the entry.
    pub fn set_schema(&self, name: &str, field: &str, spec: Option<&Value>) -> ApiResult<u64> {
        let new = spec.map(Field::new).transpose()?;
        let real = self.aliases().get(name).cloned().unwrap_or_else(|| name.to_string());
        let c = self.get(name)?;
        let _changes = self.lock(&c, name)?;
        let old = c.inner.write().set_schema(field, new);
        let written = self.engine.write(vec![Op::Put(format!("{META}{real}").into(), c.meta())]);
        if let Err(e) = written {
            c.inner.write().set_schema(field, old);
            return Err(e.into());
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }

    fn lock<'a>(&self, c: &'a Collection, name: &str) -> ApiResult<parking_lot::MutexGuard<'a, bool>> {
        let guard = c.dropped.lock();
        if *guard {
            return Err(ApiError::NotFound(format!("Not found: Collection `{name}` doesn't exist!")));
        }
        Ok(guard)
    }

    /// Durable first, visible second. Searches are not blocked while syncing.
    pub fn update(&self, name: &str, update: Update) -> ApiResult<u64> {
        let c = self.get(name)?;
        let _changes = self.lock(&c, name)?;
        let changes = update.changes(&c.inner.read())?;
        if !changes.is_empty() {
            let ops = changes.iter().map(|x| match x {
                Change::Put(p) | Change::Payload(p) => Op::Put(point_key(c.number, p.id), p.encode()),
                Change::Delete(id) => Op::Delete(point_key(c.number, *id)),
            });
            self.engine.write(ops.collect())?;
            let mut inner = c.inner.write();
            changes.into_iter().for_each(|x| inner.apply(x));
            inner.compact();
        }
        Ok(c.operations.fetch_add(1, Ordering::Relaxed))
    }
}

fn index_loop(db: Weak<Db>) {
    let threads = std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).clamp(1, 16));
    while let Some(db) = db.upgrade() {
        let all: Vec<_> = db.collections.read().values().cloned().collect();
        drop(db);
        for c in all {
            if !c.inner.write().index_reserve() {
                continue;
            }
            loop {
                // Changes would shift the slots, so hold them off for one step.
                let dropped = c.dropped.lock();
                let done = c.inner.read().index_step(threads);
                if *dropped || done.is_empty() {
                    break;
                }
                c.inner.write().index_commit(done);
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}
