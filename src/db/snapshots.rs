//! Snapshots: writing collections into a file and reading them again.
use super::*;

impl Db {
    /// Writes one collection, or all of them with the aliases. The contents are those
    /// of a single moment; nobody has to wait. Only collections with parts in several cells are
    /// read later, one part after the other, see `export_placed`.
    ///
    /// For each collection: checksummed frames, the settings first, then the points,
    /// then their number.
    pub fn export(&self, only: Option<&str>, out: &mut impl std::io::Write) -> ApiResult<()> {
        let mut put = |kind: u64, payload: &[u8]| -> Result<(), Error> {
            let mut raw = Vec::with_capacity(payload.len() + frame::HEADER);
            frame::encode(&mut raw, kind, payload)?;
            Ok(out.write_all(&raw)?)
        };
        // The front holds parts as well, but it knows where the others are.
        let lacks = || self.cells.get().is_none() || self.front.read().cell > 0;
        let only = match only {
            Some(name) => {
                let c = self.get(name)?;
                let real = self.aliases().get(name).cloned().unwrap_or_else(|| name.to_string());
                if c.placed.is_some() {
                    // The parts are asked for their points, so nobody has to look into all files.
                    return self.export_placed(&real, &c, false, &mut put);
                }
                Some(real)
            }
            None if self.parts_held() > 0 && lacks() => {
                return Err(bad(
                    "this server is a cell and holds only parts of some collections. Make a snapshot of everything at the first of the cells",
                ));
            }
            None => None,
        };
        let moment = self.freeze()?;
        let (mut metas, mut aliases) = (BTreeMap::new(), None);
        let mut listed = only.is_some();
        let contents = |metas: &BTreeMap<u64, (String, Vec<u8>)>, aliases: &Option<Vec<u8>>| {
            let aliases: Value = aliases.as_ref().map_or(Ok(json!({})), |a| serde_json::from_slice(a))?;
            let names: Vec<&String> = metas.values().map(|m| &m.0).collect();
            serde_json::to_vec(&json!({"collections": names, "aliases": aliases}))
        };
        // The collection that is being written, and how many points it has so far.
        let mut open: Option<(u64, u64)> = None;
        let (mut versions, mut names) = (BTreeMap::new(), Vec::new());
        let start = |put: PutFrame, name: &String, meta: &Vec<u8>| {
            if only.is_none() {
                put(SECTION, name.as_bytes())?;
            }
            put(SNAPSHOT, meta)
        };
        merged(&self.dir, &moment.segments, &Default::default(), &mut |k, v| {
            let Some(v) = v else { return Ok(()) };
            if k == ALIASES {
                aliases = Some(v);
            } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
                let name = String::from_utf8_lossy(name).into_owned();
                // A part is written with the collection that it belongs to.
                if !name.starts_with(HIDDEN) && only.as_ref().is_none_or(|o| *o == name) {
                    let meta: Value = read_json(&v).ok_or_else(|| damaged(&k))?;
                    metas.insert(meta["number"].as_u64().ok_or_else(|| damaged(&k))?, (name, v));
                }
            } else if k.starts_with(b"p/") {
                if !std::mem::replace(&mut listed, true) {
                    put(CONTENTS, &contents(&metas, &aliases).map_err(|_| damaged(ALIASES))?)?;
                }
                let number = number_of(&k)?;
                if open.is_none_or(|o| o.0 != number) {
                    // Points of a collection that is just being restored are not named yet.
                    let Some((name, meta)) = metas.remove(&number) else { return Ok(()) };
                    if let Some((_, n)) = open {
                        put(SNAPSHOT, &n.to_le_bytes())?;
                    }
                    start(&mut put, &name, &meta)?;
                    open = Some((number, 0));
                    let meta: Value = read_json(&meta).ok_or_else(|| damaged(&k))?;
                    versions = versions_of(&meta);
                    let (dense, sparse) = self.names_in(&meta["config"], false).map_err(|_| damaged(&k))?;
                    names = dense.into_keys().chain(sparse.into_keys()).collect();
                }
                let id = &k[10..];
                // Values of removed vectors stay in the files, but are not handed out.
                let known = |stored: &str| {
                    current_name(&versions, stored).is_some_and(|n| names.iter().any(|x| x == n))
                };
                let v = Point::only(&v, &known).ok_or_else(|| damaged(&k))?;
                put(SNAPSHOT, &[&[id.len() as u8], id, &v].concat())?;
                open = open.map(|(c, n)| (c, n + 1));
            }
            Ok(())
        })
        .inspect_err(|e| self.note_damage(e))?;
        if let Some((_, n)) = open {
            put(SNAPSHOT, &n.to_le_bytes())?;
        }
        if !listed {
            put(CONTENTS, &contents(&metas, &aliases).map_err(|_| damaged(ALIASES))?)?;
        }
        // The cells can take long, and they do not need the files of this server.
        drop(moment);
        for (name, meta) in metas.values() {
            if read_json::<Value>(meta).is_none_or(|m| m["placed"].is_null()) {
                start(&mut put, name, meta)?;
                put(SNAPSHOT, &0u64.to_le_bytes())?;
                continue;
            }
            let c = self.collections.read().get(name).filter(|c| c.placed.is_some()).cloned();
            self.export_placed(name, &c.ok_or_else(|| replaced(name))?, true, &mut put)?;
        }
        Ok(())
    }

    /// Writes a collection with parts in several cells like any other. A page of points is one
    /// state of its part, but pages and parts are read one after the other. A point that is there
    /// all the time is in one of them, whatever others change meanwhile.
    pub(super) fn export_placed(
        &self,
        name: &str,
        c: &Arc<Collection>,
        section: bool,
        put: PutFrame,
    ) -> ApiResult<()> {
        let placed = c.placed.as_ref().expect("the caller has looked");
        let cells = placed.link(self.cells.get())?;
        // The settings stay the same until the last point is written, so that all points fit them.
        // Whoever waits for that keeps one of the permits for changes, so nobody waits for long.
        let _one = placed.settings.try_lock_for(TURN).ok_or_else(|| {
            ApiError::Conflict(format!(
                "another snapshot of `{name}` or a change of its settings is running. Try again when it is done"
            ))
        })?;
        let mut meta: Value = read_json(&c.meta()).expect("it was just written");
        // Where the parts are says nothing to others, and the parts give all vectors by their
        // present names.
        meta.as_object_mut().expect("it was just written").retain(|k, _| k != "placed" && k != "versions");
        let (dense, sparse) = self.names_in(&meta["config"], false)?;
        let known = |n: &str| dense.contains_key(n) || sparse.contains_key(n);
        if section {
            put(SECTION, name.as_bytes())?;
        }
        put(SNAPSHOT, &serde_json::to_vec(&meta).expect("it was just read"))?;
        let mut points = 0u64;
        for part in 0..placed.count() {
            let mut after = None;
            loop {
                let rows = cells.rows(placed, part, after, 1000).map_err(|e| {
                    let now = self.collections.read().get(name).cloned();
                    // If the collection is gone, its parts are as well.
                    now.filter(|now| Arc::ptr_eq(now, c)).map_or_else(|| replaced(name), |_| e)
                })?;
                let Some((last, _)) = rows.last() else { break };
                after = Some(*last);
                for (id, raw) in &rows {
                    let mut key = Vec::new();
                    id.key(&mut key);
                    let v = Point::only(raw, &known).ok_or_else(|| damaged(&key))?;
                    put(SNAPSHOT, &[&[key.len() as u8], &key[..], &v].concat())?;
                    points += 1;
                }
            }
        }
        // The other cells make sure of that for each page. Another leader of this one could have
        // stored points that were not found here.
        if !self.still_leads() {
            return Err(ApiError::Standby);
        }
        Ok(put(SNAPSHOT, &points.to_le_bytes())?)
    }

    /// Reads a snapshot. A collection becomes visible only when it is complete.
    /// `name` is needed for a snapshot of one collection and replaces it if it exists.
    pub fn import(
        &self,
        name: Option<&str>,
        replace: bool,
        from: &mut impl std::io::Read,
    ) -> ApiResult<Vec<String>> {
        self.one_restore_at_a_time(|| {
            let mut open: Option<Restore> = None;
            let result = self.read_frames(name, replace, from, &mut open);
            if let (Err(_), Some(r)) = (&result, open) {
                r.abort(self);
            }
            result
        })
    }

    pub(super) fn read_frames(
        &self,
        name: Option<&str>,
        replace: bool,
        from: &mut impl std::io::Read,
        open: &mut Option<Restore>,
    ) -> ApiResult<Vec<String>> {
        let damaged = || bad("the snapshot is damaged or of another format");
        let mut done = Vec::new();
        let mut section = name.map(String::from);
        // The last frame of a collection holds the number of points, so frames are
        // looked at when the next one is known.
        let mut last: Option<Vec<u8>> = None;
        let mut points = 0u64;
        let mut complete = |open: &mut Option<Restore>, last: &mut Option<Vec<u8>>, points: &mut u64| {
            let (Some(r), Some(count)) = (open.take(), last.take()) else { return Err(damaged()) };
            if count != points.to_le_bytes() {
                *open = Some(r);
                return Err(damaged());
            }
            *points = 0;
            done.push(r.name.clone());
            r.finish(self)
        };
        let mut contents: Option<Value> = None;
        while let Some((kind, payload)) = frame::read(from).map_err(|_| damaged())? {
            match kind {
                CONTENTS if name.is_none() && contents.is_none() => {
                    let v: Value = serde_json::from_slice(&payload).map_err(|_| damaged())?;
                    let names = v["collections"].as_array().into_iter().flatten().filter_map(Value::as_str);
                    let taken: Vec<&str> = names.filter(|n| self.get(n).is_ok()).collect();
                    if !replace && !taken.is_empty() {
                        let list = taken.join(", ");
                        return Err(ApiError::Conflict(format!(
                            "these collections exist: {list}. Use `replace` to overwrite them"
                        )));
                    }
                    contents = Some(v);
                }
                SECTION if contents.is_some() => {
                    if open.is_some() {
                        complete(open, &mut last, &mut points)?;
                    }
                    section = Some(String::from_utf8(payload).map_err(|_| damaged())?);
                }
                SNAPSHOT if open.is_none() => {
                    let to = section.take().ok_or_else(damaged)?;
                    let meta = serde_json::from_slice(&payload).map_err(|_| damaged())?;
                    *open = Some(self.begin_restore(&to, meta, false)?);
                }
                SNAPSHOT => {
                    if let Some(row) = last.replace(payload) {
                        let (n, rest) = row.split_first().ok_or_else(damaged)?;
                        let (id, point) = rest.split_at_checked(*n as usize).ok_or_else(damaged)?;
                        let p = PointId::from_key(id).and_then(|id| Point::decode(id, point));
                        let mut p = p.ok_or_else(damaged)?;
                        let r = open.as_mut().expect("this collection is open");
                        r.collection.current(&mut p);
                        r.add(self, p, point.to_vec())?;
                        points += 1;
                    }
                }
                _ => return Err(damaged()),
            }
        }
        if open.is_some() || name.is_some() {
            complete(open, &mut last, &mut points)?;
        }
        if name.is_none() {
            let contents = contents.ok_or_else(damaged)?;
            let expected = contents["collections"].as_array().map_or(0, Vec::len);
            if done.len() != expected {
                return Err(damaged());
            }
            let aliases = contents["aliases"].as_object().into_iter().flatten();
            let new = aliases.filter(|(a, _)| !self.collections.read().contains_key(*a));
            let new = new.map(|(a, c)| json!({"create_alias": {"alias_name": a, "collection_name": c}}));
            self.change_aliases(&new.collect())?;
        }
        Ok(done)
    }

    /// `own`: it comes from a backup. Then it can be a part of a collection in several cells, with a
    /// name that clients cannot use.
    pub(super) fn begin_restore(&self, name: &str, mut meta: Value, own: bool) -> ApiResult<Restore> {
        if !own || !name.starts_with(HIDDEN) || meta["share"].is_null() {
            check_name(name)?;
        }
        if !own {
            let settings =
                meta.as_object_mut().ok_or_else(|| bad("the snapshot is damaged or of another format"))?;
            // A file does not decide which parts of other collections are read.
            settings.retain(|k, _| k != "placed" && k != "share");
            if let (Some(n), Some(cells)) = (parts_wanted(&meta["config"]), self.cells.get()) {
                // Nobody can change the number in the file.
                let parts = n.min(parts::MOST as u64) as usize;
                let id = uuid::Uuid::new_v4().simple().to_string();
                let placed = Placed::new(id, cells.choose(parts));
                meta["placed"] = placed.json(&placed.cells());
                if n != parts as u64 {
                    meta["config"]["shard_number"] = json!(parts);
                }
                // As in the new parts.
                meta["small"] = json!(true);
            }
        }
        {
            let mut number = self.admin.lock();
            if self.aliases.read().contains_key(name) {
                return Err(ApiError::Conflict(format!("Wrong input: Alias `{name}` already exists!")));
            }
            *number += 1;
            meta["number"] = json!(*number);
        }
        let collection = Collection::new(&meta, &self.cache)?;
        let (name, ops, points) = (name.to_string(), Vec::new(), Vec::new());
        let new = Restore { name, collection, ops, points, size: 0, own };
        // Not before `admin` is free: the parts in this process need it.
        if let Err(e) = new.made().map_or(Ok(()), |placed| self.make_parts(placed, &meta)) {
            new.abort(self);
            return Err(e);
        }
        Ok(new)
    }

    /// Makes the parts for a snapshot, with their indexes. They get their points later.
    pub(super) fn make_parts(&self, placed: &Placed, meta: &Value) -> ApiResult<()> {
        let config = &meta["config"];
        self.tell_cells(placed, far::CREATE, |_, q| (config.clone(), placed.count()).put(q))?;
        for (field, spec) in meta["schema"].as_object().into_iter().flatten() {
            self.tell_cells(placed, far::SCHEMA, |_, q| {
                put_text(field, q);
                Some(spec.clone()).put(q);
            })?;
        }
        Ok(())
    }
}
