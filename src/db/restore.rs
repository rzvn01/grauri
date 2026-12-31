//! Keeping a moment for a backup, and bringing a backup back.
use super::*;

/// A consistent state of all collections on disk.
pub struct Moment {
    /// Oldest first.
    pub segments: Vec<String>,
    /// Where the log goes on after that; see `Frozen`.
    pub log: (String, u64),
    pub time: u64,
    pub(super) _frozen: Frozen,
}

pub struct Scratch(pub(super) PathBuf);

impl Scratch {
    /// Where the directory is.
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
pub(super) struct Restore {
    pub(super) name: String,
    pub(super) collection: Collection,
    pub(super) ops: Vec<Op>,
    /// The same if they go to parts in other cells.
    pub(super) points: Vec<Point>,
    pub(super) size: usize,
    /// It comes from a backup, so the parts in other cells come from backups as well.
    pub(super) own: bool,
}

impl Restore {
    /// `raw` is the point in encoded form.
    pub(super) fn add(&mut self, db: &Db, mut p: Point, raw: Vec<u8>) -> ApiResult<()> {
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
    pub(super) fn made(&self) -> Option<&Arc<Placed>> {
        self.collection.placed.as_ref().filter(|_| !self.own)
    }

    /// Gives the points that came together to the parts in other cells.
    pub(super) fn send(&mut self, db: &Db) -> ApiResult<()> {
        let points = std::mem::take(&mut self.points);
        let Some(placed) = self.made().filter(|_| !points.is_empty()) else { return Ok(()) };
        let mut update = Update::Upsert { points, mode: Mode::Upsert, only: None };
        let own = update.split(placed.count());
        db.tell_cells(placed, far::STORED, |i, q| {
            update.put_for(&own[i], q);
            // Nobody else knows these points, so they can be stored twice.
            true.put(q);
        })
    }

    /// Removes what was already written.
    pub(super) fn abort(self, db: &Db) {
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

    pub(super) fn finish(mut self, db: &Db) -> ApiResult<()> {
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
    pub(super) fn show(self, db: &Db) -> Result<Option<Arc<Collection>>, Box<(ApiError, Restore)>> {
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

/// What a restore has brought back.
#[derive(Debug)]
pub struct Restored {
    pub collections: Vec<String>,
    /// Users and keys of the backup, also if they were left out.
    pub users: usize,
    pub keys: usize,
}

pub(super) fn without_accounts(a: &Accounts) -> ApiResult<()> {
    if a.users.is_empty() && a.keys.is_empty() {
        return Ok(());
    }
    let why = "this installation has users or API keys of its own, so those of the backup are not restored";
    Err(ApiError::Conflict(why.into()))
}

impl Db {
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
    pub(super) fn one_restore_at_a_time<T>(&self, work: impl FnOnce() -> ApiResult<T>) -> ApiResult<T> {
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
        self.one_restore_at_a_time(|| self.restore_all(dir, files, only, to, replace, people))
    }

    /// Users and keys of a backup come only into an installation that has none of its own.
    /// Beside others, they would bring back passwords and keys that were changed or deleted.
    pub fn takes_accounts(&self) -> ApiResult<()> {
        without_accounts(&self.accounts.read())
    }

    pub(super) fn restore_all(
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
    pub(super) fn restore_points(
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
                *open = Some((number, self.begin_restore(name, meta.clone(), true)?));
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
            self.begin_restore(name, meta.clone(), true)?.finish(self)?;
        }
        Ok(())
    }
}
