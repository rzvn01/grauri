//! A standby takes over what the leader has written.
use super::*;

impl Db {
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
    pub(super) fn used(&self, number: u64) {
        let mut last = self.admin.lock();
        *last = number.max(*last);
    }

    pub(super) fn by_number(&self, number: u64) -> Option<Arc<Collection>> {
        self.collections.read().values().find(|c| c.number == number).cloned()
    }

    pub(super) fn absorb_points(&self, group: Option<(u64, Vec<Change>)>) {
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

    pub(super) fn absorb_settings(&self, k: &[u8], v: Option<Vec<u8>>) -> Result<(), Error> {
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
}
