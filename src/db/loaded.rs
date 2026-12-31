//! A collection in memory: its parts, its settings, and how changes become visible.
use super::*;

impl Collection {
    pub(super) fn new(meta: &Value, cache: &Path) -> ApiResult<Collection> {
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
    pub(super) fn write(&self) -> Vec<RwLockWriteGuard<'_, Inner>> {
        self.parts.iter().map(|p| p.write()).collect()
    }

    pub(super) fn part(&self, id: PointId) -> &RwLock<Inner> {
        &self.parts[part_of(id, self.parts.len())]
    }

    /// Names a part in files. Undivided collections have only their number, as always.
    pub(super) fn owner(&self, part: usize) -> String {
        match self.parts.len() {
            1 => self.number.to_string(),
            all => format!("{}-{part}of{all}", self.number),
        }
    }

    /// Takes over a point from the files.
    pub(super) fn load(&self, k: &[u8], v: &[u8]) -> Result<(), Error> {
        let p = self.point_of(k, v)?;
        self.part(p.id).write().apply(Change::Put(p));
        Ok(())
    }

    /// Makes the changes of one batch visible, for each part its own. Everybody who reads sees
    /// all of them or none: no lock is released before the last one is taken.
    pub(super) fn apply(&self, changes: Vec<Vec<Change>>) {
        let own = self.parts.iter().zip(changes).filter(|(_, c)| !c.is_empty());
        let mut held: Vec<_> = own.map(|(p, c)| (p.write(), c)).collect();
        for (inner, changes) in &mut held {
            std::mem::take(changes).into_iter().for_each(|x| inner.apply(x));
        }
    }

    /// The same for durable changes that follow each other. While this waits for the locks behind
    /// a long search, more of them can get ready, so it looks what there is after that.
    pub(super) fn show(&self, ready: &mut Ready<Durable>) {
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
    pub(super) fn deletions(&self) -> Vec<Op> {
        let mut out = Vec::new();
        for part in &self.parts {
            let inner = part.read();
            out.extend(inner.scan(None, None).map(|s| Op::Delete(point_key(self.number, inner.id(s)))));
        }
        out
    }

    /// Puts an index in the place of another one, for each part its own.
    pub(super) fn put_schema(&self, field: &str, new: Indexes) -> Indexes {
        self.write().iter_mut().zip(new).map(|(inner, new)| inner.put_schema(field, new)).collect()
    }

    /// The settings of all payload indexes.
    pub(super) fn specs(&self) -> Value {
        let inner = self.parts[0].read();
        Value::Object(inner.schema().iter().map(|(k, f)| (k.clone(), f.spec.clone())).collect())
    }

    pub(super) fn meta(&self) -> Vec<u8> {
        self.meta_in(&self.placed.as_ref().map_or(Vec::new(), |p| p.cells()))
    }

    /// The same with its parts in these cells.
    pub(super) fn meta_in(&self, cells: &[usize]) -> Vec<u8> {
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
    pub(super) fn compact(&self, short: bool, background: bool) {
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
    pub(super) fn can_leave(&self) -> bool {
        self.parts.iter().any(|p| p.read().can_leave())
    }

    /// Whether payload indexes of a part are worth building again.
    pub(super) fn outdated(&self) -> bool {
        self.parts.iter().any(|p| p.read().outdated())
    }

    /// Memory that will be needed for what is not done yet. Never waits for a change.
    pub(super) fn expected(&self) -> usize {
        let all: Option<Vec<_>> = self.parts.iter().map(|p| p.try_read()).collect();
        if let Some(all) = all {
            self.expected.store(all.iter().map(|p| p.expected()).sum(), Ordering::SeqCst);
        }
        self.expected.load(Ordering::SeqCst)
    }

    /// A stored point, without vectors of names that were removed.
    pub(super) fn point_of(&self, k: &[u8], v: &[u8]) -> Result<Point, Error> {
        let p = PointId::from_key(&k[10..]).and_then(|id| Point::decode(id, v));
        let mut p = p.ok_or_else(|| damaged(k))?;
        self.current(&mut p);
        Ok(p)
    }

    pub(super) fn current(&self, p: &mut Point) {
        let versions = self.versions.read();
        if versions.is_empty() {
            return;
        }
        p.vectors.retain_mut(|(stored, _)| {
            let name = current_name(&versions, stored).map(String::from);
            name.map(|n| *stored = n).is_some()
        });
    }

    pub(super) fn encode(&self, p: &Point) -> Vec<u8> {
        let versions = self.versions.read();
        p.encode_as(&|name| match versions.get(name) {
            Some(v) => format!("{name}\0{v}").into(),
            None => name.into(),
        })
    }
}

/// For work in the background. While somebody waits for this lock behind a long search,
/// all new searches wait too, so this only waits for moments.
pub(super) fn write_soon(part: &RwLock<Inner>) -> RwLockWriteGuard<'_, Inner> {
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

pub(super) fn check_payload_settings(v: &Value) -> ApiResult<()> {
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
pub(super) fn change_setting(config: &mut Value, key: &str, new: &Value) {
    match (key, config[key].as_object_mut(), new) {
        ("hnsw_config" | "metadata", Some(have), Value::Object(new)) => {
            have.extend(new.clone().into_iter().filter(|(_, v)| !v.is_null()))
        }
        ("quantization_config", _, Value::String(s)) if s == "Disabled" => config[key] = Value::Null,
        _ => config[key] = new.clone(),
    }
}

/// The name under which a vector was stored, or None if that name was removed since.
pub(super) fn current_name<'a>(versions: &BTreeMap<String, u64>, stored: &'a str) -> Option<&'a str> {
    let (name, version) = match stored.split_once('\0') {
        Some((name, v)) => (name, v.parse().unwrap_or(0)),
        None => (stored, 0),
    };
    (versions.get(name).copied().unwrap_or(0) == version).then_some(name)
}

pub(super) fn is_small(meta: &Value) -> bool {
    meta["small"] == json!(true)
}

pub(super) fn versions_of(meta: &Value) -> BTreeMap<String, u64> {
    let all = meta["versions"].as_object().into_iter().flatten();
    all.filter_map(|(k, v)| Some((k.clone(), v.as_u64()?))).collect()
}

pub(super) fn parse_config(c: &Value, small: bool) -> ApiResult<Names> {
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

pub(super) fn point_key(number: u64, id: PointId) -> Vec<u8> {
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
pub(super) fn parts_wanted(config: &Value) -> Option<u64> {
    Some(config["shard_number"].as_u64().unwrap_or(parts::usual() as u64)).filter(|n| *n > 1)
}

pub(super) fn payload_cache(config: &Value, cache: &Path) -> Option<PathBuf> {
    payloads_on_disk(config).then(|| cache.to_path_buf())
}
