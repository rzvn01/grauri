//! Giving back the room of deleted points.
//!
//! Deleted points keep their slots until they are the majority. Then the search indexes get links
//! around them, step by step. After that, everything that depends on slots is made anew without
//! them beside the old one, and takes its place in a moment.
use super::*;

/// How to leave out deleted points: the new number of every slot, and what depends on them.
pub struct Plan {
    /// None if the slots keep their numbers and only the payload indexes are built again.
    pub(super) moved: Option<Vec<u32>>,
    pub(super) vectors: Vec<Tidied>,
    /// The lists of sparse vectors, if there was room to make them beside the old ones.
    pub(super) lists: Vec<Lists>,
    pub(super) indexes: HashMap<String, FieldIndex>,
}

/// What a collection had before deleted points left. Freeing it takes a while.
pub type Old = (HashMap<String, FieldIndex>, Vec<Gone>, Vec<Lists>);

impl Inner {
    /// Begins to drop the room of deleted points once they are the majority, or already if
    /// they are some and memory is short. Before that, the payload indexes alone are built
    /// again if they are `outdated`.
    /// Nothing changes yet, so searches go on. No point may change until `leave_out`.
    pub fn plan(&self, short: bool) -> Option<Result<Plan, String>> {
        let (dead, live) = (self.slots.len() - self.ids.len(), self.ids.len());
        // The parts of a collection together keep as many as an undivided one.
        let least = if short { 1000 } else { 5000 } / self.share;
        let few = dead < least || dead < if short { live / 10 } else { live };
        if self.stuck.is_some_and(|at| at.elapsed() < AGAIN) {
            return None;
        }
        if few {
            return self.outdated().then(|| self.plan_for(None));
        }
        let mut next = 0;
        let number = |p: &Place| {
            next += u32::from(*p != Place::NONE);
            if *p == Place::NONE {
                u32::MAX
            } else {
                next - 1
            }
        };
        Some(self.plan_for(Some(self.slots.iter().map(number).collect())))
    }

    /// Whether deleted points are the majority, so that their room is worth something.
    pub(super) fn crowded(&self) -> bool {
        let (dead, live) = (self.slots.len() - self.ids.len(), self.ids.len());
        dead >= 5000 / self.share && dead >= live && self.stuck.is_none_or(|at| at.elapsed() >= AGAIN)
    }

    pub(super) fn has_graph(&self) -> bool {
        self.dense.values().any(|d| d.indexed > 0)
    }

    /// Whether `leave_out` is for the background: it takes long, or the search indexes need new
    /// links before.
    pub fn leaves_later(&self) -> bool {
        self.crowded() && (self.has_graph() || self.slots.len() >= 20_000)
    }

    /// Whether the search indexes need new links before deleted points leave. Those that were deleted
    /// since then do no harm: if points go all the time, this would begin again for ever otherwise.
    /// Only after a long time, with twice as many, it is worth it once more.
    pub fn needs_mending(&self) -> bool {
        let (dead, then) = (self.slots.len() - self.ids.len(), self.mended.load(Relaxed));
        self.crowded() && self.has_graph() && (then == 0 || dead > 2 * then)
    }

    /// Whether deleted points can leave now.
    pub fn can_leave(&self) -> bool {
        self.crowded() && !self.needs_mending()
    }

    /// Gives the next points links around deleted ones, with several threads. Runs beside
    /// searches. No point may change meanwhile.
    pub fn mend(&self, threads: usize) {
        let from = self.mending.load(Relaxed);
        if from == 0 {
            // Not further: points that are written all the time would move the end away for ever.
            self.mend_to.store(self.slots.len(), Relaxed);
        }
        let all = self.mend_to.load(Relaxed);
        let end = (from + 256 * threads).min(all);
        let (next, gone) = (AtomicUsize::new(from), |slot: u32| !self.live(slot));
        let work = || loop {
            let i = next.fetch_add(1, Relaxed);
            if i >= end {
                break;
            }
            for d in self.dense.values().filter(|d| self.live(i as u32) && i < d.indexed && d.present[i]) {
                d.mend(i as u32, &gone);
            }
        };
        std::thread::scope(|s| (0..threads).for_each(|_| drop(s.spawn(work))));
        if end == all {
            self.mended.store(self.slots.len() - self.ids.len(), Relaxed);
        }
        self.mending.store(if end == all { 0 } else { end }, Relaxed);
    }

    /// Whether the payload indexes are worth building again: a quarter as many payloads as
    /// there are points left old values in them, or one of them grew by a quarter.
    pub fn outdated(&self) -> bool {
        let live = self.ids.len();
        let old = self.stale > 0 && self.stale >= live / 4;
        (old || self.indexes.0.values().any(|i| i.outgrown(live)))
            && self.stuck.is_none_or(|at| at.elapsed() >= AGAIN)
    }

    /// Without new numbers, the vectors stay as they are.
    pub(super) fn plan_for(&self, moved: Option<Vec<u32>>) -> Result<Plan, String> {
        let mut vectors = Vec::new();
        if let Some(moved) = &moved {
            for (name, d) in &self.dense {
                let tidied = d.tidy(moved)?;
                for slot in &tidied.found {
                    let id = self.id(*slot).json();
                    eprintln!("the vector `{name}` of point {id} is damaged in the cache; write the point again or restart the server");
                }
                vectors.push(tidied);
            }
        }
        let number = |old: u32| moved.as_ref().map_or(old, |moved| moved[old as usize]);
        let mut all: Vec<_> = self.indexes.1.iter().map(|(p, f)| (p, f, FieldIndex::new(f))).collect();
        if !all.is_empty() {
            // Payloads may be in files, so each of them is read once for all fields.
            let (places, mut failed) = (self.places().map(|(old, p)| (p, number(old))), None);
            self.payloads.each(places, &mut |slot, raw| match raw {
                Ok(raw) => all.iter_mut().for_each(|(path, f, i)| i.add(*slot, raw.view(), path, f)),
                Err(e) => failed = Some(e),
            });
            failed.map_or(Ok(()), Err)?;
        }
        let indexes = all.into_iter().map(|(path, _, i)| (path.clone(), i)).collect();
        let mut lists = Vec::new();
        if let Some(moved) = &moved {
            // All of it may be there twice for a moment. Without the room for that, searches wait.
            let points = self.ids.len();
            let terms = self.sparse.values().flat_map(|x| x.counts.values()).sum::<usize>();
            let cost = self.dense.values().map(|d| d.aside_cost(points)).sum::<usize>() + terms * 8;
            if memory::short(cost).is_none() {
                self.dense.values().zip(&mut vectors).for_each(|(d, v)| d.aside(moved, v));
                lists = self.sparse.values().map(|x| x.lists_without(moved)).collect();
            }
        }
        Ok(Plan { moved, vectors, lists, indexes })
    }

    /// Takes the deleted points out. What is left moves together, and the search index stays.
    /// The payload indexes are new, without values of payloads that were replaced. Returns what
    /// was there before: it takes a while until it is gone, and searches need not wait for that.
    pub fn leave_out(&mut self, plan: Result<Plan, String>) -> Old {
        let Plan { moved, vectors, lists, indexes } = match plan {
            Ok(p) => p,
            Err(e) => {
                eprintln!("deleted points and old values in payload indexes keep their room: {e}");
                self.stuck = Some(Instant::now());
                return Old::default();
            }
        };
        self.stuck = None;
        let mut old = (std::mem::replace(&mut self.indexes.0, indexes), Vec::new(), Vec::new());
        (self.replaced, self.stale) = (Mask::default(), 0);
        let Some(moved) = moved else { return old };
        for (d, v) in self.dense.values_mut().zip(vectors) {
            old.1.push(d.renumber(&moved, v));
        }
        (self.mending, self.mend_to, self.mended) = Default::default();
        for x in self.multi.values_mut() {
            keep(&mut x.vectors, &moved);
        }
        let mut lists = lists.into_iter();
        for x in self.sparse.values_mut() {
            keep(&mut x.vectors, &moved);
            x.counts.retain(|_, n| *n > 0);
            if let Some(new) = lists.next() {
                old.2.push(std::mem::replace(&mut x.lists, new));
                continue;
            }
            x.lists.retain(|_, list| {
                list.retain_mut(|(slot, _)| {
                    *slot = moved[*slot as usize];
                    *slot != u32::MAX
                });
                list.shrink_to_fit();
                !list.is_empty()
            });
        }
        self.ids.renumber(&moved);
        keep(&mut self.slots, &moved);
        self.generation += 1;
        old
    }
}
