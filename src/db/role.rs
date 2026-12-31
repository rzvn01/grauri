//! Loading all data as a leader or a standby, changing between the two, and what is known about the state of the storage.
use super::*;

/// Everything read from the directory at start.
#[derive(Default)]
pub(super) struct Contents {
    pub(super) collections: BTreeMap<String, Arc<Collection>>,
    pub(super) aliases: BTreeMap<String, String>,
    pub(super) by_number: BTreeMap<u64, Arc<Collection>>,
    pub(super) early: Early,
    pub(super) accounts: Accounts,
    pub(super) at: At,
    pub(super) front: Front,
}

impl Contents {
    /// Entries arrive in key order, settings before points.
    pub(super) fn add(&mut self, cache: &Path, k: Vec<u8>, v: Vec<u8>) -> Result<(), Error> {
        if !known(&k) {
            // Taken for a point of a collection that is gone, it would be deleted.
            return Err(Error::Unknown(String::from_utf8_lossy(&k).into_owned()));
        }
        if k == state::KEY {
            self.at = At::read(&v)?;
        } else if k == FRONT {
            self.front = read_front(&v)?;
        } else if k == ALIASES {
            self.aliases = read_json(&v).ok_or_else(|| damaged(&k))?;
        } else if let Some(name) = k.strip_prefix(META.as_bytes()) {
            let meta: Value = read_json(&v).ok_or_else(|| damaged(&k))?;
            // It may be from a time when dividing was off, so it is not damaged.
            if let Err(ApiError::BadRequest(m)) = parts::number(&meta["config"]) {
                return Err(Error::Unfit(format!("collection `{}`: {m}", String::from_utf8_lossy(name))));
            }
            let c = Arc::new(Collection::new(&meta, cache).map_err(|_| damaged(&k))?);
            self.by_number.insert(c.number, c.clone());
            self.collections.insert(String::from_utf8_lossy(name).into_owned(), c);
        } else if let Some(name) = k.strip_prefix(accounts::PREFIX.as_bytes()) {
            if !self.accounts.apply(&String::from_utf8_lossy(name), Some(&v)) {
                return Err(damaged(&k));
            }
        } else {
            let number = number_of(&k)?;
            match self.by_number.get(&number) {
                Some(c) => c.load(&k, &v)?,
                None => drop(self.early.entry(number).or_default().insert(k, v)),
            }
        }
        Ok(())
    }
}

pub(super) fn read_front(raw: &[u8]) -> Result<Front, Error> {
    serde_json::from_slice(raw).map_err(|_| damaged(FRONT))
}

/// Whether this version writes entries of this kind. A new kind has to be added here. Versions
/// before it refuse the data from then on.
pub(super) fn known(k: &[u8]) -> bool {
    let account = |k: &[u8]| accounts::known(&String::from_utf8_lossy(k));
    k.starts_with(POINTS)
        || k.starts_with(META.as_bytes())
        || [state::KEY, FRONT, ALIASES].contains(&k)
        || k.strip_prefix(accounts::PREFIX.as_bytes()).is_some_and(account)
}

impl Db {
    /// Whether this instance writes at all, without asking the storage.
    pub(super) fn leads_now(&self) -> bool {
        self.engine.read().is_some()
    }

    /// In a group, nobody else uses this directory.
    pub(super) fn is_alone_here(&self) -> bool {
        self.ha.as_ref().is_some_and(|h| h.group().is_some())
    }

    /// Whether files beside those of the engine may be changed here.
    pub(super) fn owns_files(&self) -> bool {
        self.is_alone_here() || self.leads_now() && self.still_leads()
    }

    /// Asks the storage whether this instance is still the one that writes.
    pub fn still_leads(&self) -> bool {
        self.engine.read().clone().is_some_and(|e| !e.status().failed() && e.is_owner())
    }

    /// What is known about the writer, while this instance leads.
    pub(crate) fn status(&self) -> Option<Arc<crate::engine::Status>> {
        self.engine.read().as_ref().map(|e| e.status())
    }

    /// How long ago the writer of this process failed. None while it works, and once an instance
    /// with standbys has reacted to the failure.
    pub fn writes_stopped(&self) -> Option<Duration> {
        self.status().or_else(|| self.member.get().cloned())?.failed_for()
    }

    /// Whether a file of the data turned out damaged, missing or unreadable while this process ran.
    pub fn found_damage(&self) -> bool {
        self.damage.load(Ordering::SeqCst) || self.status().is_some_and(|s| s.found_damage())
    }

    /// Notes damage that a snapshot found. A start would fail on it as well.
    pub(super) fn note_damage(&self, e: &Error) {
        if self.ha.is_none() && matches!(e, Error::Corrupt(_)) && !self.damage.swap(true, Ordering::SeqCst) {
            eprintln!("{e}. {}", crate::engine::AFTER_DAMAGE);
        }
    }

    /// Whether only a restart brings the writes back: a single instance whose writer failed
    /// longer ago than `patience`. With standbys or a group the instance reacts by itself. Unless
    /// a start would find everything, the contents in memory would be lost.
    pub fn needs_restart(&self, patience: Duration) -> bool {
        self.ha.is_none()
            && !self.found_damage()
            && self.writes_stopped().is_some_and(|t| t > patience)
            && self.status().is_some_and(|s| s.can_start())
    }

    /// What a client is told to do after a write failed for a reason that stays.
    pub fn what_now(&self) -> &'static str {
        match &self.ha {
            Some(_) => "It is unknown whether the request was carried out",
            None if self.found_damage() => crate::engine::AFTER_DAMAGE,
            None => "Reads still work; restart after fixing the storage",
        }
    }

    /// Frees the old contents first, so that memory is not needed twice.
    pub(super) fn clear(&self) {
        self.loads.fetch_add(1, Ordering::SeqCst);
        // Not in the head of the loop: the list would stay locked while waiting for a change,
        // and that change may need the list.
        let all = std::mem::take(&mut *self.collections.write());
        for c in all.into_values() {
            c.gate.quiet().close();
        }
        self.aliases.write().clear();
        self.early.lock().clear();
    }

    pub(super) fn fill(&self, new: Contents) {
        let known = new.by_number.keys().chain(new.early.keys()).max().copied();
        *self.admin.lock() = known.unwrap_or(0);
        *self.aliases.write() = new.aliases;
        *self.early.lock() = new.early;
        *self.collections.write() = new.collections;
        *self.accounts.write() = new.accounts;
        *self.at.lock() = new.at;
        *self.front.write() = new.front;
        // Reading the log and the segments needed much for a moment.
        memory::give_back();
    }

    /// Loads all data and takes the right to write. `only_new`: only if nobody has used the
    /// directory.
    pub(crate) fn load_as_leader(&self, only_new: bool) -> Result<Engine, Error> {
        self.clear();
        let mut new = Contents::default();
        let options = Options { only_new, alone: self.ha.is_none(), ..Options::default() };
        let engine = Engine::open_with(&self.dir, options, &mut |k, v| new.add(&self.cache, k, v))?;
        self.fill(new);
        Ok(engine)
    }

    /// None if no leader has ever used the directory.
    pub(crate) fn load_as_standby(&self) -> Result<Option<Follower>, Error> {
        if !matches!(read_manifest(&self.dir, None)?, Some(m) if m.log.is_some()) {
            return Ok(None);
        }
        self.clear();
        let mut new = Contents::default();
        let f = Follower::open(&self.dir, &mut |k, v| new.add(&self.cache, k, v))?;
        self.fill(new);
        Ok(Some(f))
    }

    /// Accepts changes from now on.
    pub(crate) fn start_leading(&self, engine: Arc<Engine>) -> Result<(), Error> {
        if self.backup.get().is_some_and(|b| b.copies_logs()) {
            engine.record()?;
        }
        // Nobody continues the restores of an earlier leader.
        let orphans: Vec<Op> = std::mem::take(&mut *self.early.lock())
            .into_values()
            .flat_map(|points| points.into_keys().map(Op::Delete))
            .collect();
        for chunk in orphans.chunks(10_000) {
            engine.write(chunk.to_vec())?;
        }
        *self.engine.write() = Some(engine);
        self.clean_files();
        Ok(())
    }

    /// Removes index files of collections that do not exist any more, and what unfinished
    /// snapshots of earlier runs left behind. Only for whoever leads, or has the directory alone.
    pub(crate) fn clean_files(&self) {
        self.swept.call_once(|| {
            if self.ha.is_none() || self.is_alone_here() {
                return crate::snapshot::sweep(&self.snapshots, None);
            }
            // The leader before may still finish one, and nobody needs a day without a change for
            // that. The next beat does not wait for the storage.
            let snapshots = self.snapshots.clone();
            let work = move || crate::snapshot::sweep(&snapshots, Some(Duration::from_secs(24 * 3600)));
            let _ = std::thread::Builder::new().name("sweep".into()).spawn(work);
        });
        let all: Vec<_> = self.collections.read().values().cloned().collect();
        let owners = all.iter().flat_map(|c| (0..c.parts.len()).map(|i| c.owner(i)));
        let known: HashSet<String> = owners.collect();
        stored::clean(&self.dir, &|owner| known.contains(owner));
    }

    /// Number of changes that are not visible yet.
    pub(crate) fn changing(&self) -> usize {
        self.changing.load(Ordering::SeqCst)
    }

    /// Accepts no changes any more.
    pub(crate) fn stop_leading(&self) {
        *self.engine.write() = None;
    }
}
