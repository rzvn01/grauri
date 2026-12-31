//! Making a backup, of this server or of all cells at the same moment.
use super::*;

/// A moment that is still to be stored.
pub(super) struct Begun {
    pub(super) frozen: Moment,
    pub(super) linked: bool,
    pub(super) breaks: u64,
    /// The backup was needed before its time.
    pub(super) wanted: bool,
}

/// All cells, if this server is the front of others.
pub(super) fn cells_of(db: &Db) -> Option<&Arc<Cells>> {
    db.cells.get().filter(|c| !c.others().is_empty())
}

/// While all cells keep their moment, changes of divided collections wait for so long at most.
pub(super) const HOLD: Duration = Duration::from_secs(5);

/// A cell lets the moment that it has kept go if the front does not ask for it within this time.
pub(super) const KEPT: Duration = Duration::from_secs(30);

/// A cell remembers so many backups of all cells that it was asked for.
pub(super) const REMEMBERED: usize = 100;

impl Backup {
    /// `alone`: if there can be no set, the front makes a backup of its own data.
    pub(super) fn make(&self, db: &Db, alone: bool) -> ApiResult<Value> {
        let busy = || ApiError::Conflict("a backup is running".into());
        let mut known = self.running.try_lock().ok_or_else(busy)?;
        if let Some(cells) = cells_of(db) {
            return self.make_set(db, cells, &mut known, alone);
        }
        let begun = {
            // The moment that the front has asked for is older, so it is stored first.
            let asked = self.asked.lock();
            if asked.iter().any(|a| !matches!(a.1, Part::Done(_))) {
                return Err(busy());
            }
            self.begin(db, None)?
        };
        let done = self.store(db, &mut known, begun, None);
        done.map_err(|e| self.failed(format!("backup failed: {e}")))
    }

    pub(super) fn failed(&self, why: String) -> ApiError {
        self.failures.fetch_add(1, Ordering::Relaxed);
        eprintln!("{why}");
        ApiError::Outside(why)
    }

    /// Keeps this moment for a backup. With a time, it gives up after that.
    pub(super) fn begin(&self, db: &Db, time: Option<Duration>) -> ApiResult<Begun> {
        // Asked for later, it has to come after this moment.
        let wanted = self.wanted.swap(false, Ordering::SeqCst);
        let (linked, breaks) = self.progress.lock().start();
        let frozen = db.freeze_within(time).inspect_err(|_| {
            self.wanted.fetch_or(wanted, Ordering::SeqCst);
        })?;
        Ok(Begun { frozen, linked, breaks, wanted })
    }

    /// Makes a backup of every cell, all of the same moment. Each one goes into the folder of its
    /// cell. What belongs together is written last, so an attempt that ends before that leaves
    /// ordinary backups, but no set.
    pub(super) fn make_set(
        &self,
        db: &Db,
        cells: &Cells,
        known: &mut HashMap<String, File>,
        alone: bool,
    ) -> ApiResult<Value> {
        if matches!(db.front_term(), Err(ApiError::Standby)) {
            return Err(ApiError::Standby);
        }
        // Every attempt has a name of its own, so that no cell takes one for another.
        let now = || chrono::Utc::now().timestamp();
        let last = self.tried.load(Ordering::Relaxed);
        if now() <= last {
            std::thread::sleep(Duration::from_secs(1));
        }
        let time = now().max(last + 1);
        self.tried.store(time, Ordering::Relaxed);
        let set = name_of(time);
        let none = |why: String| format!("no backup of all cells was made: {why}");
        let (mut why, begun) = match self.keep_all(db, cells, &set) {
            (Ok(()), Some(begun)) => {
                let done = self.store_all(db, cells, known, begun, &set);
                return done.map_err(|why| self.failed(none(why)));
            }
            (kept, begun) => (none(kept.err().unwrap_or_default()), begun),
        };
        let wanted = self.wanted.load(Ordering::SeqCst) || begun.as_ref().is_some_and(|b| b.wanted);
        if alone || wanted {
            let begun = begun.map_or_else(|| self.begin(db, None).map_err(|e| e.text()), Ok);
            why += &match begun.and_then(|b| self.store(db, known, b, None)) {
                Ok(own) => only_here(&own),
                Err(e) => format!(". This server could not store its own data either: {e}"),
            };
        }
        Err(self.failed(why))
    }

    /// Lets all cells keep the same moment. Meanwhile no change of a divided collection is on its
    /// way. If a cell fails, the moment of this server may be there all the same.
    pub(super) fn keep_all(&self, db: &Db, cells: &Cells, set: &str) -> (Result<()>, Option<Begun>) {
        let until = Instant::now() + HOLD;
        let Some(hold) = db.hold.try_write_until(until) else {
            let why = format!("changes of divided collections did not end within {HOLD:?}; try again later");
            return (Err(why), None);
        };
        cells.outdate();
        let (others, own) = (cells.others(), Mutex::new(None));
        let keep = |i: usize| match i.checked_sub(1) {
            None => {
                let left = until.saturating_duration_since(Instant::now());
                *own.lock() = Some(self.begin(db, Some(left)).map_err(|e| e.text())?);
                Ok(())
            }
            Some(i) => cells.mark(others[i], set, until),
        };
        let done = beside(others.len() + 1, keep).into_iter().collect();
        drop(hold);
        (done, own.into_inner())
    }

    /// Stores the part of the front while the others store theirs, and writes down what belongs
    /// together. The others begin when they are asked for the first time.
    pub(super) fn store_all(
        &self,
        db: &Db,
        cells: &Cells,
        known: &mut HashMap<String, File>,
        begun: Begun,
        set: &str,
    ) -> Result<Value> {
        let (start, moment) = (Instant::now(), begun.frozen.time);
        let (others, mine, own) = (cells.others(), Mutex::new(Some((known, begun))), Mutex::new(None));
        let part = |i: usize| match i.checked_sub(1) {
            None => {
                let (known, begun) = mine.lock().take().expect("it is stored once");
                let done = self.store(db, known, begun, Some((set, 0)))?;
                let name = done["name"].as_str().unwrap_or_default().to_string();
                *own.lock() = Some(done);
                Ok(name)
            }
            Some(i) => cells.stored(others[i], set),
        };
        let stored = beside(others.len() + 1, part);
        let own = own.into_inner();
        let write = |stored: Vec<Result<String>>| {
            let backups: Vec<String> = stored.into_iter().collect::<Result<_>>()?;
            // A leader that was replaced meanwhile must not name a set.
            if !db.still_leads() {
                return Err("another instance leads now".to_string());
            }
            let (front, _) = db.front_term().map_err(|e| e.text())?;
            let grauri = env!("CARGO_PKG_VERSION").into();
            let whole = Set { format: 1, moment, front, grauri, backups };
            let body = serde_json::to_vec_pretty(&whole).map_err(|e| e.to_string())?;
            self.runtime.block_on(self.s3.put(&format!("sets/{set}.json"), body))?;
            Ok(whole.backups)
        };
        let backups = write(stored).map_err(|e| e + &own.as_ref().map(only_here).unwrap_or_default())?;
        let mut own = own.unwrap_or_default();
        self.last.store(time_of(set).unwrap_or(0), Ordering::Relaxed);
        println!("backup of all cells {set} done in {:.1?}", start.elapsed());
        own["set"] = json!(set);
        own["backups"] = json!(backups);
        Ok(own)
    }

    /// The front makes a set: keeps this moment for it, and stores it in the background once the front
    /// has asked for it. If another cell could not keep its moment, nobody asks, and nothing is stored.
    pub(crate) fn mark(self: &Arc<Backup>, db: &Db, set: &str, cell: usize) -> ApiResult<()> {
        let refused = |m: &str| Err(ApiError::Conflict(m.into()));
        let mut asked = self.asked.lock();
        if asked.iter().any(|a| a.0 == set) {
            return refused("it has kept another moment under this name; try again");
        }
        if asked.iter().any(|a| matches!(a.1, Part::Storing)) {
            return refused("it still stores its part of an earlier backup; try again later");
        }
        // The front makes one set at a time, so an earlier one that it did not ask for has failed.
        asked.retain(|a| !matches!(a.1, Part::Kept(_)));
        let shared = self.db.get().and_then(Weak::upgrade).ok_or(ApiError::Standby)?;
        let begun = self.begin(db, Some(HOLD))?;
        if asked.len() >= REMEMBERED {
            asked.remove(0);
        }
        let (go, wait) = channel();
        asked.push((set.into(), Part::Kept(go)));
        drop(asked);
        let (me, name) = (self.clone(), set.to_string());
        let work = move || {
            if wait.recv_timeout(KEPT).is_err() {
                me.wanted.fetch_or(begun.wanted, Ordering::SeqCst);
                let why = format!("it has let its moment go, because nobody asked for it within {KEPT:?}");
                return me.note(&name, Part::Done(Err(why)));
            }
            let store = || {
                let mut known = me.running.lock();
                me.store(&shared, &mut known, begun, Some((&name, cell)))
            };
            let done = catch_unwind(AssertUnwindSafe(store));
            let done = done.unwrap_or_else(|_| Err("it failed, see the log of the server".into()));
            // Only now: whoever hears of it can make the next backup at once.
            me.settle(&name, done.map(|v| v["name"].as_str().unwrap_or_default().into()));
        };
        let started = std::thread::Builder::new().name("backup-set".into()).spawn(work);
        started.map(|_| ()).map_err(|e| {
            self.settle(set, Err(e.to_string()));
            ApiError::Outside(e.to_string())
        })
    }

    /// Notes what became of the part of this cell in a set.
    pub(super) fn settle(&self, set: &str, done: Result<String>) {
        if let Err(e) = &done {
            self.failed(format!("backup for the set {set} failed: {e}"));
        }
        self.note(set, Part::Done(done));
    }

    pub(super) fn note(&self, set: &str, part: Part) {
        if let Some(a) = self.asked.lock().iter_mut().find(|a| a.0 == set) {
            a.1 = part;
        }
    }

    /// The name of the backup of this cell for a set, or None while it is being stored. The first
    /// question lets it begin.
    pub(crate) fn marked(&self, set: &str) -> ApiResult<Option<String>> {
        let mut asked = self.asked.lock();
        let found = asked.iter_mut().find(|a| a.0 == set).map(|a| &mut a.1);
        let part = found.ok_or_else(|| ApiError::Outside("its leader changed meanwhile".into()))?;
        match part {
            Part::Kept(go) => {
                // If it was too late, the thread notes that it has let the moment go.
                let _ = go.send(());
                *part = Part::Storing;
                Ok(None)
            }
            Part::Storing => Ok(None),
            Part::Done(Ok(name)) => Ok(Some(name.clone())),
            Part::Done(Err(e)) => Err(ApiError::Outside(e.clone())),
        }
    }

    /// Stores a moment and names it. `part`: the set, and the place of this server in the list of cells.
    pub(super) fn store(
        &self,
        db: &Db,
        known: &mut HashMap<String, File>,
        begun: Begun,
        part: Option<(&str, usize)>,
    ) -> Result<Value> {
        let (start, frozen) = (Instant::now(), &begun.frozen);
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
            let contents = {
                let mut last = self.known.lock();
                if last.0 != frozen.segments || last.0.is_empty() {
                    let new = contents_of(db.dir(), &frozen.segments, &mut |_| Ok(()));
                    *last = (frozen.segments.clone(), new.map_err(|e| format!("{e:?}"))?);
                }
                last.1.clone()
            };
            let log = trail::seed_of(&db.dir().join(&frozen.log.0)).ok();
            let there: HashMap<String, u64> =
                self.s3.list("files/").await?.into_iter().map(|o| (o.key, o.size)).collect();
            let mut uploaded = 0;
            for (name, f) in frozen.segments.iter().zip(&files) {
                if there.get(&key(f)) != Some(&f.size) || self.doubt.lock().contains(&f.sha256) {
                    self.s3.put_file(&key(f), &db.dir().join(name)).await?;
                    self.verify(f).await?;
                    self.doubt.lock().remove(&f.sha256);
                    uploaded += f.size;
                }
            }
            // One older file per backup, so that silent damage is found.
            let old: Vec<&File> = files.iter().filter(|f| there.contains_key(&key(f))).collect();
            if !old.is_empty() {
                let pick = uuid::Uuid::new_v4().as_u128() % old.len() as u128;
                let f = old[pick as usize];
                if let Err(e) = self.verify(f).await {
                    // The local file is good: replace the damaged one.
                    eprintln!("backup: {e}; storing it again");
                    let at = files.iter().position(|x| x.sha256 == f.sha256).unwrap_or(0);
                    self.s3.put_file(&key(f), &db.dir().join(&frozen.segments[at])).await?;
                    self.verify(f).await?;
                    self.doubt.lock().remove(&f.sha256);
                }
            }
            // Every backup has a name of its own, so it does not take the place of another one. A
            // clock that was set back does not hold this up for long.
            let (names, asked) = (self.names().await?, Instant::now());
            let created = loop {
                let now = name_of(chrono::Utc::now().timestamp());
                let late = asked.elapsed() > Duration::from_secs(3) && !names.contains(&now);
                if late || names.last().is_none_or(|n| *n < now) {
                    break now;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            // A leader that was replaced meanwhile must not name a backup.
            if !db.still_leads() {
                return Err("another instance leads now".to_string());
            }
            let index = Index {
                format: 1,
                created: created.clone(),
                grauri: env!("CARGO_PKG_VERSION").into(),
                files,
                collections: contents.collections.iter().map(|(n, s)| (n.clone(), s.points)).collect(),
                moment: Some(frozen.time),
                log: log.map(|n| (format!("{n:016x}"), frozen.log.1)),
                contents: Some(contents),
                follows: names.last().filter(|_| begun.linked).cloned(),
                set: part.map(|p| p.0.to_string()),
                cell: part.map(|p| p.1),
            };
            let body = serde_json::to_vec_pretty(&index).map_err(|e| e.to_string())?;
            self.s3.put(&format!("backups/{created}.json"), body).await?;
            self.progress.lock().made(frozen.log.clone(), begun.breaks);
            let size: u64 = index.files.iter().map(|f| f.size).sum();
            let time = time_of(&created).unwrap_or(0);
            self.own.store(time, Ordering::Relaxed);
            if cells_of(db).is_none() {
                self.last.store(time, Ordering::Relaxed);
            }
            self.size.store(size, Ordering::Relaxed);
            self.uploaded.store(uploaded, Ordering::Relaxed);
            Ok(json!({"name": created, "size": size, "uploaded": uploaded, "collections": index.collections}))
        };
        let result = self.runtime.block_on(work);
        if result.is_err() {
            self.wanted.fetch_or(begun.wanted, Ordering::SeqCst);
        }
        drop(begun);
        let v = result?;
        let (size, new) = (&v["size"], &v["uploaded"]);
        println!("backup {} done in {:.1?}: {size} bytes, {new} new", v["name"], start.elapsed());
        if let Err(e) = self.runtime.block_on(self.clean(db)) {
            eprintln!("backup: old backups were not removed: {e}");
        }
        Ok(v)
    }

    /// Removes backups that are too old, and what no backup uses.
    pub(super) async fn clean(&self, db: &Db) -> Result<()> {
        let now = chrono::Utc::now();
        let mut names = self.names().await?;
        let limit = now.timestamp() - self.plan.keep_days * 86_400;
        // Those without data do not count, or an installation without any would push the real ones
        // out. Three with points stay as well.
        let (mut kept, mut some, mut full) = (Vec::new(), 0, 0);
        for n in names.iter().rev() {
            if full == KEEP_LEAST {
                break;
            }
            let holds = self.index(n).await?.holds();
            if holds == Holds::Points || (holds == Holds::Collections && some < KEEP_LEAST) {
                kept.push(n.clone());
            }
            some += usize::from(holds > Holds::Nothing);
            full += usize::from(holds == Holds::Points);
        }
        let in_use = self.in_use.lock().clone();
        let too_old =
            |n: &&String| time_of(n).is_some_and(|t| t < limit) && !in_use.contains(n) && !kept.contains(n);
        let gone: Vec<String> = names.iter().filter(too_old).cloned().collect();
        for n in &gone {
            self.s3.delete(&format!("backups/{n}.json")).await?;
        }
        names.retain(|n| !gone.contains(n));
        // If any index cannot be read, nothing is deleted.
        let (mut used, mut places) = (HashSet::new(), Vec::new());
        for n in &names {
            let i = self.index(n).await?;
            used.extend(i.files.iter().map(key));
            places.extend(i.place());
        }
        // One list for both questions: what was copied after it is not looked at.
        let mut all = self.s3.list("logs/").await?;
        let parts = trail::parts_of(&all);
        for place in places {
            let (steps, end) = trail::walk(&parts, place);
            used.extend(steps.iter().map(|s| s.0.key()));
            used.insert(format!("logs/{:016x}/until", end.0));
        }
        // A backup that is just being made has files without an index.
        let day = (now - chrono::Duration::days(1)).format("%Y-%m-%dT%H:%M:%S").to_string();
        all.extend(self.s3.list("files/").await?);
        if !db.still_leads() {
            return Err("another instance leads now".into());
        }
        for o in all {
            if !used.contains(&o.key) && !o.modified.is_empty() && o.modified < day {
                self.s3.delete(&o.key).await?;
            }
        }
        for n in self.names_in("checks/").await? {
            if !names.contains(&n) {
                self.s3.delete(&format!("checks/{n}.json")).await?;
            }
        }
        Ok(())
    }
}
