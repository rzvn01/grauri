//! The order of the changes of one collection.
//!
//! A change is worked out and handed over to the log while its `Entry` is held, and that is all
//! that happens one after the other. Then many of them wait for the log together, so that they
//! share a sync. Those that are durable become visible in the order in which they were handed
//! over, which is their order in the log: every change gets a number, and waits for its turn.
//! The first one makes all visible that are ready. Then they need the lock of the contents only
//! once; otherwise each of them would wait for the searches that run.
//!
//! Until then, whoever reads the collection does not see it. So a change that depends on what
//! is stored has to `settle` first: it keeps others out and waits until all changes before it
//! are visible. Whatever needs the collection for itself gets it with `quiet`.
//!
//! Locks are taken in this order: the entry, the line, the contents of the collection. Whoever
//! waits for the log has none of them, except after `quiet`, when no change is on its way.
//! Whoever holds the list of collections or of aliases never waits here: a change that has its
//! turn may need them.
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

const PLACES: usize = 64;

/// `T` is what a change does to the contents.
pub struct Gate<T> {
    /// How many changes were handed over.
    entry: Mutex<u64>,
    /// How many of them are done: visible, or failed.
    line: Mutex<u64>,
    /// Where to wait until so many are done. Hardly anybody is woken up for the number of
    /// somebody else.
    places: [Condvar; PLACES],
    /// The newest change that knows its result.
    known: AtomicU64,
    /// Changes that know their result and are not done, None if they failed.
    ready: Mutex<BTreeMap<u64, Option<T>>>,
    closed: AtomicBool,
}

impl<T> Default for Gate<T> {
    fn default() -> Gate<T> {
        Gate {
            entry: Mutex::new(0),
            line: Mutex::new(0),
            places: [const { Condvar::new() }; PLACES],
            known: AtomicU64::new(0),
            ready: Mutex::default(),
            closed: AtomicBool::new(false),
        }
    }
}

impl<T> Gate<T> {
    /// Begins to work out a change. Others wait.
    pub fn enter(&self) -> Entry<'_, T> {
        Entry { gate: self, handed: self.entry.lock() }
    }

    /// None if somebody has the collection for longer than this.
    pub fn enter_within(&self, time: std::time::Duration) -> Option<Entry<'_, T>> {
        Some(Entry { gate: self, handed: self.entry.try_lock_for(time)? })
    }

    /// Nobody changes the collection while this exists, and no change is on its way.
    pub fn quiet(&self) -> Quiet<'_, T> {
        self.enter().quiet()
    }

    /// Nothing becomes visible while this exists. For work that keeps the contents as they are.
    /// Changes that are durable already go first, or each of them would wait for such work.
    pub fn hold(&self) -> MutexGuard<'_, u64> {
        self.reached(self.known.load(SeqCst))
    }

    /// Whether the collection is gone.
    pub fn is_closed(&self) -> bool {
        self.closed.load(SeqCst)
    }

    /// Waits until so many changes are done.
    fn reached(&self, number: u64) -> MutexGuard<'_, u64> {
        let mut line = self.line.lock();
        while *line < number {
            self.places[number as usize % PLACES].wait(&mut line);
        }
        line
    }

    /// How many changes were handed over to the log.
    #[cfg(test)]
    pub fn handed(&self) -> u64 {
        *self.entry.lock()
    }
}

/// The right to hand over the next change.
pub struct Entry<'a, T> {
    gate: &'a Gate<T>,
    handed: MutexGuard<'a, u64>,
}

impl<'a, T> Entry<'a, T> {
    /// Waits until all changes before are visible.
    pub fn settle(&self) {
        drop(self.gate.reached(*self.handed));
    }

    /// Waits until no change is on its way, and keeps others out.
    pub fn quiet(self) -> Quiet<'a, T> {
        let line = self.gate.reached(*self.handed);
        Quiet { entry: self, _line: line }
    }

    /// The change was handed over. Lets the next one in.
    pub fn leave(mut self) -> Ticket<'a, T> {
        *self.handed += 1;
        Ticket { gate: self.gate, number: *self.handed, used: false }
    }
}

pub struct Quiet<'a, T> {
    entry: Entry<'a, T>,
    _line: MutexGuard<'a, u64>,
}

impl<T> Quiet<'_, T> {
    /// The collection is gone, for all who come later.
    pub fn close(&self) {
        self.entry.gate.closed.store(true, SeqCst);
    }
}

/// The number of a change that is on its way.
pub struct Ticket<'a, T> {
    gate: &'a Gate<T>,
    number: u64,
    used: bool,
}

impl<T> Ticket<'_, T> {
    /// Returns once this change is done: `change` is visible, or it is None because it failed.
    /// The first one calls `apply` with all changes that are ready, its own and those behind it.
    /// `apply` takes as many as it wants, one at least.
    pub fn finish(mut self, change: Option<T>, apply: impl Fn(&mut Ready<T>)) {
        self.used = true;
        let gate = self.gate;
        gate.ready.lock().insert(self.number, change);
        gate.known.fetch_max(self.number, SeqCst);
        let mut ready = Ready { gate, line: gate.line.lock() };
        while *ready.line < self.number {
            if gate.ready.lock().contains_key(&(*ready.line + 1)) {
                apply(&mut ready);
            } else {
                gate.places[self.number as usize % PLACES].wait(&mut ready.line);
            }
        }
    }
}

impl<T> Drop for Ticket<'_, T> {
    fn drop(&mut self) {
        // After a panic. The later ones would wait for ever.
        if !self.used {
            self.gate.ready.lock().insert(self.number, None);
            self.gate.known.fetch_max(self.number, SeqCst);
            drop(Ready { gate: self.gate, line: self.gate.line.lock() });
        }
    }
}

/// Changes that become visible now, in their order. Failed ones are left out.
pub struct Ready<'a, T> {
    gate: &'a Gate<T>,
    line: MutexGuard<'a, u64>,
}

impl<T> Ready<'_, T> {
    /// The next one is done if it is ready, and gives what it had.
    fn count(&mut self) -> Option<Option<T>> {
        let next = *self.line + 1;
        let change = self.gate.ready.lock().remove(&next)?;
        *self.line = next;
        self.gate.places[next as usize % PLACES].notify_all();
        Some(change)
    }
}

impl<T> Iterator for Ready<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        loop {
            if let Some(change) = self.count()? {
                return Some(change);
            }
        }
    }
}

impl<T> Drop for Ready<'_, T> {
    fn drop(&mut self) {
        // Nobody may be there any more for those that failed.
        while matches!(self.gate.ready.lock().get(&(*self.line + 1)), Some(None)) {
            self.count();
        }
        // The next one goes on if this one did not take all.
        self.gate.places[(*self.line + 1) as usize % PLACES].notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::mpsc::channel;
    use std::time::Duration;

    const MOMENT: Duration = Duration::from_millis(50);

    #[test]
    fn changes_take_their_turn_whoever_is_ready_first() {
        let (gate, seen) = (Gate::default(), Mutex::new(Vec::new()));
        let show = |ready: &mut Ready<i32>| seen.lock().extend(ready.take(7));
        std::thread::scope(|s| {
            // More than there are places to wait.
            let all: Vec<_> = (0..200).map(|n| (n, gate.enter().leave())).collect();
            for (n, ticket) in all.into_iter().rev() {
                let show = &show;
                s.spawn(move || ticket.finish((n % 10 > 0).then_some(n), show));
            }
        });
        assert_eq!(*seen.lock(), (0..200).filter(|n| n % 10 > 0).collect::<Vec<_>>());
        gate.enter().settle();
    }

    #[test]
    fn a_change_that_panics_or_fails_does_not_hold_up_the_others() {
        let (gate, seen) = (Gate::default(), Mutex::new(Vec::new()));
        let (first, second, third) = (gate.enter().leave(), gate.enter().leave(), gate.enter().leave());
        std::thread::scope(|s| {
            let last = s.spawn(|| third.finish(Some(3), |ready| seen.lock().extend(ready)));
            let broken = s.spawn(move || {
                let _ticket = second;
                panic!("on purpose");
            });
            assert!(broken.join().is_err());
            std::thread::sleep(MOMENT);
            assert!(!last.is_finished(), "it comes after the first one");
            let one = catch_unwind(AssertUnwindSafe(|| {
                first.finish(Some(1), |ready| {
                    ready.next();
                    panic!("on purpose");
                })
            }));
            assert!(one.is_err());
            last.join().unwrap();
        });
        assert_eq!((*gate.quiet()._line, &seen.lock()[..]), (3, &[3][..]));
    }

    /// The one that takes some leaves the others to those that wait behind it.
    #[test]
    fn changes_that_are_ready_become_visible_together() {
        let (gate, seen) = (Gate::default(), Mutex::new(Vec::new()));
        std::thread::scope(|s| {
            let first = gate.enter().leave();
            let all: Vec<_> = (1..30).map(|_| gate.enter().leave()).collect();
            for (n, ticket) in (1..).zip(all) {
                let seen = &seen;
                s.spawn(move || {
                    ticket.finish(Some(n), |ready| seen.lock().push(ready.take(10).collect::<Vec<_>>()))
                });
            }
            while gate.ready.lock().len() < 29 {
                std::thread::yield_now();
            }
            // All of them wait to be told.
            std::thread::sleep(MOMENT);
            first.finish(Some(0), |ready| seen.lock().push(ready.take(10).collect::<Vec<_>>()));
        });
        let seen = seen.into_inner();
        assert_eq!(seen.iter().map(Vec::len).collect::<Vec<_>>(), [10, 10, 10]);
        assert_eq!(seen.concat(), (0..30).collect::<Vec<_>>());
    }

    #[test]
    fn whoever_wants_quiet_waits_for_all_and_keeps_others_out() {
        let gate = Gate::<()>::default();
        let ticket = gate.enter().leave();
        let (tell, told) = channel();
        std::thread::scope(|s| {
            let (gate, second) = (&gate, tell.clone());
            s.spawn(move || {
                let quiet = gate.quiet();
                tell.send("quiet").unwrap();
                std::thread::sleep(MOMENT);
                quiet.close();
                tell.send("closed").unwrap();
            });
            assert!(told.recv_timeout(MOMENT).is_err(), "a change is on its way");
            s.spawn(move || {
                let _entry = gate.enter();
                assert!(gate.is_closed());
                second.send("entered").unwrap();
            });
            assert!(told.recv_timeout(MOMENT).is_err());
            ticket.finish(None, |ready| ready.for_each(drop));
            assert_eq!(told.iter().take(3).collect::<Vec<_>>(), ["quiet", "closed", "entered"]);
        });
    }

    #[test]
    fn work_in_the_background_lets_durable_changes_go_first() {
        let gate = Gate::<()>::default();
        let (first, second, third) = (gate.enter().leave(), gate.enter().leave(), gate.enter().leave());
        std::thread::scope(|s| {
            let ready = s.spawn(move || second.finish(None, |ready| ready.for_each(drop)));
            while gate.known.load(SeqCst) < 2 {
                std::thread::yield_now();
            }
            let work = s.spawn(|| *gate.hold());
            std::thread::sleep(MOMENT);
            assert!(!work.is_finished());
            first.finish(None, |ready| ready.for_each(drop));
            ready.join().unwrap();
            // It does not wait for the third one, whose result nobody knows.
            assert_eq!(work.join().unwrap(), 2);
        });
        drop(third);
    }
}
