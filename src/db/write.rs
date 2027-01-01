//! The way of a change into the log: whether there is room for it on the disk and in memory, and waiting until it is stored.
use super::*;

thread_local! {
    static MEANT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Until this is dropped, changes of this thread are only for that time of leading. The request
/// may have waited here while the lead was lost and won again, and another leader has carried it out.
pub struct Meant(Option<u64>);

pub fn meant_for(term: Option<u64>) -> Meant {
    Meant(MEANT.replace(term))
}

impl Drop for Meant {
    fn drop(&mut self) {
        MEANT.set(self.0);
    }
}

/// The last look at the free room.
#[derive(Default)]
pub(super) struct Room {
    pub(super) at: Option<Instant>,
    /// How much there was if it was too little.
    pub(super) tight: Option<u64>,
    /// So many bytes may be accepted before the next look.
    pub(super) spare: u64,
}

/// A write that was handed over to the log.
pub(super) struct Sent {
    pub(super) pending: Pending,
    pub(super) kept: Kept,
}

/// To be kept until a write is visible: the engine cannot end before, and the memory counts as
/// used. Otherwise this instance could follow another leader already, and the late change would
/// meet contents that are newer.
#[must_use = "the change has to become visible first"]
pub(super) struct Kept {
    pub(super) _engine: Arc<Engine>,
    pub(super) _change: OnTheWay,
    pub(super) memory: OnTheWay,
}

pub(super) struct OnTheWay(pub(super) Arc<AtomicUsize>, pub(super) usize);

impl OnTheWay {
    pub(super) fn new(sum: &Arc<AtomicUsize>, bytes: usize) -> OnTheWay {
        sum.fetch_add(bytes, Ordering::SeqCst);
        OnTheWay(sum.clone(), bytes)
    }
}

impl Drop for OnTheWay {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::SeqCst);
    }
}

/// Memory for settings that are being carried out.
pub(super) struct Claim<'a> {
    pub(super) promised: &'a AtomicUsize,
    pub(super) turn: Turn<'a>,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.turn.is_some() {
            self.promised.store(0, Ordering::SeqCst);
        }
    }
}

impl Db {
    /// Free bytes in the data directory if they are too few for new data.
    pub fn tight(&self) -> Option<u64> {
        self.room().filter(|(free, _, reserve)| free < reserve).map(|r| r.0)
    }

    /// Free bytes in the data directory, its size, and how much stays free for emergencies.
    pub fn room(&self) -> Option<(u64, u64, u64)> {
        let (free, total) = crate::fsio::room(&self.dir).ok()?;
        Some((free, total, crate::fsio::reserve(total)))
    }

    /// Refuses new data before the disk is full, because then not even a restart works.
    pub(super) fn check_room(&self, engine: &Engine, more: usize) -> ApiResult<()> {
        let mut checked = self.checked.lock();
        let recent = checked.at.is_some_and(|at| at.elapsed() < Duration::from_secs(1));
        if let (true, Some(free)) = (recent, checked.tight) {
            return Err(Error::Full(free).into());
        }
        let more = more as u64;
        if recent && more <= checked.spare {
            checked.spare -= more;
            return Ok(());
        }
        // Writes on their way are not in the files yet. Half of their memory is for the log.
        let coming = || self.on_the_way.load(Ordering::SeqCst) as u64 / 2;
        let tight = || self.room().filter(|(free, _, reserve)| *free < reserve + coming()).map(|r| r.0);
        if tight().is_some() {
            // What was deleted or replaced still takes up room in the files. Whether something was
            // replaced is only a guess, and all writes wait for this, so much must have been
            // written since the last time.
            let used = crate::fsio::room(&self.dir).map_or(u64::MAX, |(free, total)| total - free);
            let aged = self.aged.load(Ordering::SeqCst) as u64 >= used / 4;
            if self.untidy.swap(false, Ordering::SeqCst) || aged {
                self.aged.store(0, Ordering::SeqCst);
                engine.tidy()?;
            }
        }
        let spare = self
            .room()
            .map_or(LOOK_AGAIN, |(free, _, reserve)| free.saturating_sub(reserve + coming()).min(LOOK_AGAIN));
        *checked = Room { at: Some(Instant::now()), tight: tight(), spare: spare.saturating_sub(more) };
        if checked.tight.is_none() {
            // What is accepted here has to fit on the volumes of the others as well.
            checked.tight = self.ha.as_ref().and_then(|h| h.group()?.short_of_room());
        }
        checked.tight.map_or(Ok(()), |free| Err(Error::Full(free).into()))
    }

    /// Refuses new data before the process needs more memory than it may have. Changes on their
    /// way count too, and `data` is one of them if it fits. If memory is short only because of
    /// them, this waits until they are done: `settle` does that for those of the caller.
    pub(super) fn check_memory(
        &self,
        engine: &Engine,
        data: usize,
        more: usize,
        settle: &dyn Fn(),
    ) -> ApiResult<OnTheWay> {
        let all: Vec<_> = self.collections.read().values().cloned().collect();
        let short = |on_the_way: usize| {
            let promised = self.promised.load(Ordering::SeqCst) + on_the_way;
            let expected = all.iter().map(|c| c.expected()).sum::<usize>() + promised;
            memory::short(data + more).or_else(|| memory::short(data + more + expected))
        };
        // Two that look at the same time must not both take the last room.
        let admit = || {
            let _one = self.admitting.lock();
            match short(self.on_the_way.load(Ordering::SeqCst)) {
                None => Ok(OnTheWay::new(&self.on_the_way, data)),
                Some((used, limit)) => Err(Error::Memory(used, limit)),
            }
        };
        if let Ok(admitted) = admit() {
            return Ok(admitted);
        }
        settle();
        let end = Instant::now() + MOMENT;
        loop {
            if let Ok(admitted) = admit() {
                return Ok(admitted);
            }
            if short(0).is_some() || Instant::now() > end {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let mut last = self.relieved.lock();
        if last.is_none_or(|at| at.elapsed() > Duration::from_secs(1)) {
            // Changes that wait to be written as a segment take up memory too.
            engine.flush()?;
            memory::give_back();
            *last = Some(Instant::now());
        }
        drop(last);
        Ok(admit()?)
    }

    /// To be taken before the lock of the collection: another one can take minutes, and changes
    /// of points must not wait for that.
    pub(super) fn turn(&self) -> Turn<'_> {
        memory::limit().map(|_| self.turn.lock())
    }

    /// Checks the memory for settings before they are stored, because every start will need
    /// it: how much more it is in the end, and how much on the way. To be kept until they are
    /// carried out.
    pub(super) fn claim<'a>(&'a self, turn: Turn<'a>, more: usize, meanwhile: usize) -> ApiResult<Claim<'a>> {
        let promised = &self.promised;
        if more == 0 && meanwhile == 0 || turn.is_none() {
            return Ok(Claim { promised, turn: None });
        }
        if more > 0 {
            let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
            drop(self.check_memory(&engine, 0, meanwhile.max(more), &|| {})?);
        } else if memory::lacks(meanwhile) {
            return Err(Error::Memory(memory::used(), memory::limit().unwrap_or(0)).into());
        }
        promised.store(meanwhile.max(more), Ordering::SeqCst);
        Ok(Claim { promised, turn })
    }

    /// Returns once it is durable. The caller changes the memory after that.
    pub(super) fn write(&self, ops: Vec<Op>) -> ApiResult<Kept> {
        self.write_with(ops, Some(0))
    }

    /// `more` is memory that will be needed besides the data itself, None if the data gets
    /// smaller.
    pub(super) fn write_with(&self, ops: Vec<Op>, more: Option<usize>) -> ApiResult<Kept> {
        let sent = self.hand_over(ops, more, &|| {})?;
        sent.pending.wait()?;
        crash_point("written-before-visible");
        Ok(sent.kept)
    }

    /// The first half of `write_with`. After an error, nothing was written. `settle` waits for
    /// what the caller has handed over before.
    pub(super) fn hand_over(&self, ops: Vec<Op>, more: Option<usize>, settle: &dyn Fn()) -> ApiResult<Sent> {
        // Counted first: whoever has stopped leading waits for all who still found the engine.
        let _change = OnTheWay::new(&self.changing, 1);
        let engine = self.engine.read().clone().ok_or(ApiError::Standby)?;
        if MEANT.get().is_some_and(|m| self.ha.is_some() && engine.term().is_ok_and(|t| t.0 != m)) {
            return Err(ApiError::Standby);
        }
        #[cfg(test)]
        for Op::Put(k, _) | Op::Delete(k) in &ops {
            assert!(known(k), "no start would accept the entry {}", String::from_utf8_lossy(k));
        }
        // Settings and accounts are small and may be needed to make room.
        if ops.iter().any(|op| matches!(op, Op::Put(k, v) if k.starts_with(b"m/") && v.len() > 4 << 20)) {
            return Err(bad("the settings would be larger than 4 MB"));
        }
        if ops.iter().any(|op| matches!(op, Op::Put(_, v) if v.len() > 1 << 30)) {
            return Err(bad("a point may have at most 1 GB"));
        }
        let data = ops.iter().map(|op| match op {
            Op::Put(k, v) if k.starts_with(b"p/") => v.len() + 100,
            _ => 0,
        });
        let data = data.sum::<usize>();
        if ops.iter().any(|op| matches!(op, Op::Put(k, v) if !k.starts_with(b"m/") || v.len() > 64 << 10)) {
            self.check_room(&engine, data)?;
        }
        // Once in the pending changes, and once in the collection.
        let memory = match (data, more) {
            (1.., Some(more)) => self.check_memory(&engine, data * 2, more, settle)?,
            _ => OnTheWay::new(&self.on_the_way, data * 2),
        };
        let deletes = ops.iter().any(|op| matches!(op, Op::Delete(_)));
        let pending = engine.hand_over(ops)?;
        // Not before: somebody who tidies up in between would take the mark away and leave these.
        self.aged.fetch_add(data, Ordering::SeqCst);
        if deletes {
            self.untidy.store(true, Ordering::SeqCst);
        }
        Ok(Sent { pending, kept: Kept { _engine: engine, _change, memory } })
    }
}
