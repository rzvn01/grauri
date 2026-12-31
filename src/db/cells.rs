//! Collections that are divided over several installations: finding their parts, bringing them into line and moving them.
use super::*;

impl Db {
    /// Asks the same change of every part in other cells, all at the same time. Making it twice
    /// must be the same as once.
    pub(super) fn tell_cells(
        &self,
        placed: &Placed,
        what: u8,
        put: impl Fn(usize, &mut Vec<u8>) + Sync,
    ) -> ApiResult<()> {
        let cells = placed.link(self.cells.get())?;
        let one = |i: usize| cells.change(placed.cell(i), &placed.name(i), what, true, &|q| put(i, q));
        crate::limits::beside(placed.count(), one).into_iter().collect()
    }

    /// Where the parts of the collection with this id are.
    pub(crate) fn placed(&self, id: &str) -> Option<Arc<Placed>> {
        self.collections.read().values().find_map(|c| c.placed.clone().filter(|p| p.id == id))
    }

    /// Who this front is, and the number of its leader.
    pub(crate) fn front_term(&self) -> ApiResult<(String, (u64, u64))> {
        let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
        let term = engine.term().map_err(|_| ApiError::Standby)?;
        if self.front.read().front.is_empty() {
            // All parts of the first collection are made at once, and there must be one name.
            let _one = self.naming.lock();
            if !self.front.read().front.is_empty() {
                return self.front_term();
            }
            // The first time. The front is a cell as well, so it is noted there.
            let new = uuid::Uuid::new_v4().simple().to_string();
            drop(self.accept(&new, (term.0, term.1, 0), 0));
        }
        let known = self.front.read().clone();
        match (known.front.is_empty(), known.cell) {
            (true, _) => Err(ApiError::Standby),
            (_, 0) => Ok((known.front, term)),
            // It would act in the name of its front.
            _ => Err(ApiError::Forbidden(
                "this server is a cell of another one, so GRAURI_CELLS must not be set here".into(),
            )),
        }
    }

    /// Lets a change of the front begin, unless something with a higher number was here before.
    /// The first one with a higher number waits for all that were begun, and is noted for the next
    /// leader of this cell. To be kept until the change is stored.
    ///
    /// A cell belongs to the first front that has changed something in it. Another one, which only
    /// has a wrong address, would remove all parts because it does not know their collections.
    pub(crate) fn accept(
        &self,
        front: &str,
        term: Term,
        cell: usize,
    ) -> ApiResult<parking_lot::RwLockReadGuard<'_, Front>> {
        // Only the leader knows what was stored last. The rest would answer as if there were
        // nothing to do.
        if !self.leads_now() {
            return Err(ApiError::Standby);
        }
        // A server that was started once as a front, but has nothing yet, can become a cell.
        let empty = || {
            let all = self.collections.read();
            all.iter().all(|(name, c)| c.placed.is_none() && !name.starts_with(HIDDEN))
        };
        let unused = |seen: &Front| seen.front.is_empty() || seen.front != front && seen.cell == 0 && empty();
        let right = |seen: &Front| {
            let why = match seen {
                seen if unused(seen) => return Ok(()),
                Front { front: known, .. } if known != front => {
                    "this server is a cell of another installation".to_string()
                }
                Front { cell: known, .. } if *known != cell => {
                    format!("this server is cell {known}, not {cell}. GRAURI_CELLS must name every cell once, always in the same order, and not the front itself")
                }
                _ => return Ok(()),
            };
            Err(ApiError::Forbidden(why))
        };
        loop {
            let seen = self.front.read();
            right(&seen)?;
            let known = if unused(&seen) { None } else { Some(seen.term) };
            match Some(term).cmp(&known) {
                std::cmp::Ordering::Less => return Err(ApiError::Outside(far::OUTDATED.into())),
                std::cmp::Ordering::Equal => return Ok(seen),
                std::cmp::Ordering::Greater => drop(seen),
            }
            let mut seen = self.front.write();
            right(&seen)?;
            if unused(&seen) || term > seen.term {
                let new = Front { front: front.to_string(), term, cell };
                let raw = serde_json::to_vec(&new).expect("a name and numbers");
                let _kept = self.write(vec![Op::Put(FRONT.into(), raw)])?;
                *seen = new;
            }
        }
    }

    /// How many parts of collections of the front are here.
    pub fn parts_held(&self) -> usize {
        self.collections.read().keys().filter(|n| n.starts_with(HIDDEN)).count()
    }

    /// Whether nothing with a higher number was here since a change was accepted. Whoever asks has a
    /// collection, and others can wait for that while they are accepted.
    pub(crate) fn still(&self, term: Term) -> ApiResult<()> {
        match self.front.read_recursive().term > term {
            true => Err(ApiError::Outside(far::OUTDATED.into())),
            false => Ok(()),
        }
    }

    /// Everything here that belongs to collections of the front.
    pub(crate) fn list_parts(&self) -> Vec<(String, Value, Value)> {
        let all = self.collections.read();
        let one = |(name, c): (&String, &Arc<Collection>)| (name.clone(), c.config.read().clone(), c.specs());
        all.iter().filter(|(name, _)| name.starts_with(HIDDEN)).map(one).collect()
    }

    /// Brings the cells in line with what the front knows, after something was interrupted:
    /// removes parts that belong to no collection, and carries settings to parts that lack them.
    /// To be called now and then.
    pub fn tend_cells(&self) {
        let loads = self.loads.load(Ordering::SeqCst);
        let restores = self.restores.load(Ordering::SeqCst);
        let Some(cells) = self.cells.get().filter(|_| self.still_leads()) else { return };
        let led = match self.front_term() {
            Ok((_, led)) => led,
            Err(ApiError::Standby) => return,
            Err(e) => return eprintln!("cells: {e:?}"),
        };
        // First all of them: a copy is only removed if the right one is there. A cell that does not
        // answer is asked again the next time.
        let lists: Vec<Option<Vec<_>>> = (0..cells.count()).map(|cell| cells.list(cell).ok()).collect();
        for (cell, parts) in lists.iter().enumerate() {
            for (name, config, schema) in parts.iter().flatten() {
                let mut path = name.split('/').skip(1);
                let (id, part) =
                    (path.next().unwrap_or(""), path.next().and_then(|p| p.parse::<usize>().ok()));
                let making = cells.making.lock().contains(id);
                let all: Vec<(String, Arc<Collection>)> =
                    self.collections.read().iter().map(|(n, c)| (n.clone(), c.clone())).collect();
                let own = all.into_iter().find(|(_, c)| c.placed.as_ref().is_some_and(|p| p.id == id));
                if self.loads.load(Ordering::SeqCst) != loads {
                    return;
                }
                // A restore makes parts visible before the collections that they belong to.
                let running = self.restoring.load(Ordering::SeqCst) > 0;
                if running || self.restores.load(Ordering::SeqCst) != restores {
                    self.orphans.lock().clear();
                    return;
                }
                let key = (cell, name.clone());
                let send = |what: u8, put: Put| cells.change_in(led, cell, name, (what, true), put);
                let Some((of, c)) = own else {
                    // Perhaps the cell was just restored, and the front will be in a moment.
                    if making || !self.overdue(&key) {
                        continue;
                    }
                    match send(far::DELETE, &|_| {}) {
                        Ok(()) => {
                            self.orphans.lock().remove(&key);
                            println!("removed `{name}`, which belonged to no collection any more");
                        }
                        Err(e) => eprintln!("`{name}` belongs to no collection, but stays: {e:?}"),
                    }
                    continue;
                };
                let placed = c.placed.clone().expect("it was just looked at");
                // Whoever changes the settings now takes care of them, and a move of its copies.
                let Some(_one) = placed.settings.try_lock() else { continue };
                // Not before: a move can have changed it.
                let right = part.filter(|i| *i < placed.count()).map(|i| placed.cell(i));
                if right == Some(cell) {
                    self.orphans.lock().remove(&key);
                    if let Err(e) = self.align(&send, &c, config, schema) {
                        eprintln!("the settings of a part of `{of}` cannot be brought up to date: {e:?}");
                    }
                    continue;
                }
                match right.map(|r| (r, lists.get(r))) {
                    Some((r, _)) if !cells.apart(r, cell) => continue,
                    // Nobody knows what is in the cell that should have it.
                    Some((_, Some(None))) => continue,
                    Some((_, Some(Some(there)))) if there.iter().any(|(n, ..)| n == name) => {}
                    // It is needed, only not found there. Whoever changed the list can change it back.
                    _ => {
                        if self.orphans.lock().insert(key, Instant::now()).is_none() {
                            eprintln!("a part of `{of}` is not in its cell; look at GRAURI_CELLS");
                        }
                        continue;
                    }
                }
                // A move has left this copy behind.
                if !self.overdue(&key) {
                    continue;
                }
                match send(far::DELETE, &|_| {}) {
                    Ok(()) => {
                        self.orphans.lock().remove(&key);
                        println!("removed a needless copy of a part of `{of}` from {}", cells.name(cell));
                    }
                    Err(e) => eprintln!("a needless copy of a part of `{of}` stays: {e:?}"),
                }
            }
        }
    }

    /// Whether something has belonged to nothing for so long that it can go. The time begins with
    /// the first question.
    pub(super) fn overdue(&self, key: &(usize, String)) -> bool {
        self.orphans.lock().entry(key.clone()).or_insert_with(Instant::now).elapsed() >= grace()
    }

    /// Gives one part the settings of its collection, if it has others.
    pub(super) fn align(
        &self,
        send: &dyn Fn(u8, Put) -> ApiResult<()>,
        c: &Collection,
        config: &Value,
        schema: &Value,
    ) -> ApiResult<()> {
        let (right, specs) = (c.config.read().clone(), c.specs());
        for (kind, sort) in [("vectors", "dense"), ("sparse_vectors", "sparse")] {
            let named = |v: &Value| -> Map<String, Value> {
                match v[kind].get("size").is_some_and(|s| !s.is_object()) {
                    true => Map::from_iter([(String::new(), v[kind].clone())]),
                    false => v[kind].as_object().cloned().unwrap_or_default(),
                }
            };
            let (has, wants) = (named(config), named(&right));
            for n in has.keys().filter(|n| !wants.contains_key(*n)) {
                send(far::REMOVE_VECTOR, &|q| put_text(n, q))?;
            }
            for (n, v) in wants.iter().filter(|(n, _)| !has.contains_key(*n)) {
                send(far::ADD_VECTOR, &|q| {
                    put_text(n, q);
                    json!({ sort: v }).put(q);
                })?;
            }
        }
        if *config != right {
            send(far::REPLACE, &|q| right.put(q))?;
        }
        let (has, wants) = (schema.as_object(), specs.as_object());
        for f in has.into_iter().flat_map(Map::keys).filter(|f| specs.get(*f).is_none()) {
            send(far::SCHEMA, &|q| {
                put_text(f, q);
                None::<Value>.put(q);
            })?;
        }
        for (f, spec) in wants.into_iter().flatten().filter(|(f, s)| schema.get(*f) != Some(s)) {
            send(far::SCHEMA, &|q| {
                put_text(f, q);
                Some(spec.clone()).put(q);
            })?;
        }
        Ok(())
    }

    /// Moves a part of a divided collection to another cell, and returns when that is done or given
    /// up. Changes of the collection wait while its points are copied, at most for
    /// `far::move_time`. Searches go on.
    ///
    /// The stored entry of the collection says which copy counts, and nothing else does: until it is
    /// written anew the old one, from then on the new one. The other one is removed at the end, and
    /// if this server cannot do it any more, by `tend_cells`.
    pub fn move_part(&self, name: &str, part: usize, from: usize, to: usize) -> ApiResult<()> {
        let c = self.get(name)?;
        let Some(placed) = &c.placed else {
            return Err(bad(format!("`{name}` is not divided over cells, so it has no part to move")));
        };
        let (cells, parts) = (placed.link(self.cells.get())?, placed.count());
        if part >= parts {
            return Err(bad(format!("`{name}` has {parts} parts, so `shard_id` can be 0 to {}", parts - 1)));
        }
        if to >= cells.count() || !cells.apart(from, to) {
            let most = cells.count() - 1;
            return Err(bad(format!("`to_peer_id` must be another cell, 0 to {most}, see GRAURI_CELLS")));
        }
        let Some(_one) = placed.settings.try_lock_for(SHORTLY) else {
            return Err(ApiError::Conflict(format!(
                "a part of `{name}` is being moved, or its settings are changed. Try again when that is done"
            )));
        };
        // If this server loses the lead and gets it back, this move has no right to go on.
        let led = self.front_term()?.1;
        self.name_of(&c)?;
        if placed.cell(part) != from {
            return Err(bad(format!("part {part} of `{name}` is in cell {}, not {from}", placed.cell(part))));
        }
        let (shown, copy) = (placed.show(part, from, to), placed.name(part));
        self.orphans.lock().retain(|(_, name), _| *name != copy);
        let send = |cell: usize, what: u8, put: Put| cells.change_in(led, cell, &copy, (what, true), put);
        // Stores nothing, but afterwards the cell refuses everything that was sent before: by an
        // earlier leader, or by this one if it got lost on its way.
        let first = || send(from, far::FILL, &|q| Vec::<Point>::new().put(q));
        let step = |what: &'static str| {
            shown.step(what);
            self.still_leads().then_some(()).ok_or(ApiError::Standby)
        };
        // Before anybody has to wait: a cell can take long to answer. `accept` checks the new one
        // as for a new collection.
        let prepare = || {
            step("looks for the part")?;
            first()?;
            step("makes room for the copy")?;
            send(to, far::DELETE, &|_| {})?;
            let config = c.config.read().clone();
            send(to, far::CREATE, &|q| (config.clone(), parts).put(q))?;
            self.align(&|what, put| send(to, what, put), &c, &config, &json!({}))?;
            step("waits for changes that have begun")
        };
        // An error means that the new place is not stored.
        let moved = limits::run_for(limits::USUAL, prepare).0.and_then(|()| {
            let end = Instant::now() + far::move_time();
            let _changes = placed.changes.try_write_for(far::move_time()).ok_or_else(too_long)?;
            within(end, first)?;
            let mut last: Option<PointId> = None;
            loop {
                step("copies points")?;
                let ask = || cells.ask_newest(from, &copy, far::COPY, &|q| last.put(q));
                let page: Vec<Point> = within(end, ask)?;
                let Some(p) = page.last() else { break };
                last = Some(p.id);
                within(end, || send(to, far::FILL, &|q| page.put(q)))?;
            }
            step("compares the copies")?;
            let count = |cell| within(end, || cells.ask_newest(cell, &copy, far::COUNT, &|q| false.put(q)));
            let (old, new): (usize, usize) = (count(from)?, count(to)?);
            if old != new {
                return Err(ApiError::Outside(format!("the copy has {new} points instead of {old}")));
            }
            step("stores the new place")?;
            within(end, || Ok(()))?;
            // From here on without limits: what is begun has to be finished. A backup of all cells has
            // either the old place or the new one with all points, never the new one with some.
            let _on = self.hold.read();
            let _alone = self.lock(&c, name)?;
            let real = self.name_of(&c)?;
            let mut places = placed.cells();
            places[part] = to;
            match self.write(vec![Op::Put(format!("{META}{real}").into(), c.meta_in(&places))]) {
                Ok(_kept) => {
                    shown.step("goes on with the new copy");
                    placed.take(&places);
                    Ok(())
                }
                Err(ApiError::Storage(e @ (Error::Io(_) | Error::Stopped(_) | Error::Fenced))) => {
                    // It may be stored. Nobody may change either copy before that is known, and
                    // whoever leads next reads it.
                    eprintln!("nobody knows in which cell part {part} of `{real}` is: {e}; stopping");
                    std::process::exit(5);
                }
                Err(e) => Err(e),
            }
        });
        // Changes go on. The copy that does not count is not needed any more.
        shown.step("removes the other copy");
        let other = if moved.is_ok() { from } else { to };
        if let Err(e) = send(other, far::DELETE, &|_| {}) {
            eprintln!("a needless copy of a part of `{name}` is still in {}: {e:?}", cells.name(other));
        }
        moved.map_err(|e| match e {
            ApiError::Outside(m) => {
                ApiError::Outside(format!("{m}. Part {part} stays in cell {from}, and can be moved later"))
            }
            e => e,
        })
    }

    /// Where the parts of a collection are, in the form of Qdrant. The number of a peer is that of a
    /// cell, so 0 is this installation.
    pub fn cluster(&self, name: &str) -> ApiResult<Value> {
        let c = self.get(name)?;
        let (mut here, mut there) = (Vec::new(), Vec::new());
        for i in 0..c.divided() {
            let own = |points: usize| json!({"shard_id": i, "points_count": points, "state": "Active"});
            match c.placed.as_ref().map(|p| (p.cell(i), p.name(i))) {
                None => here.push(own(c.parts[i].read().len())),
                Some((0, part)) => {
                    let held = self.hidden(&part);
                    here.push(own(held.iter().map(|p| p.held().count(None)).sum()));
                }
                Some((cell, _)) => there.push(json!({"shard_id": i, "peer_id": cell, "state": "Active"})),
            }
        }
        let one = |m: Moving| json!({"shard_id": m.part, "from": m.from, "to": m.to, "sync": false, "method": "stream_records", "comment": m.step});
        let moves: Vec<Value> = c.placed.iter().filter_map(|p| p.moving()).map(one).collect();
        Ok(
            json!({"peer_id": 0, "shard_count": c.divided(), "local_shards": here, "remote_shards": there, "shard_transfers": moves}),
        )
    }
}
