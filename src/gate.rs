//! The order of the changes of one collection.
//!
//! A change is worked out and handed over to the log while its `Entry` is held, and that is all
//! that happens one after the other. Then many of them wait for the log together, so that they
//! share a sync. Those that are durable become visible in the order in which they were handed
//! over, which is their order in the log: every change gets a number, and waits for its turn.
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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

const PLACES: usize = 64;

pub struct Gate {
    /// How many changes were handed over.
    entry: Mutex<u64>,
    /// How many of them are done: visible, or failed.
    line: Mutex<u64>,
    /// Where to wait until so many are done. Hardly anybody is woken up for the number of
    /// somebody else.
    places: [Condvar; PLACES],
    /// The newest change that knows its result.
    known: AtomicU64,
    closed: AtomicBool,
}

impl Default for Gate {
    fn default() -> Gate {
        Gate {
            entry: Mutex::new(0),
            line: Mutex::new(0),
            places: [const { Condvar::new() }; PLACES],
            known: AtomicU64::new(0),
            closed: AtomicBool::new(false),
        }
    }
}

impl Gate {
    pub fn enter(&self) -> Entry<'_> {
        Entry { gate: self, handed: self.entry.lock() }
    }

    /// Nobody changes the collection while this exists, and no change is on its way.
    pub fn quiet(&self) -> Quiet<'_> {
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

    #[cfg(test)]
    pub fn handed(&self) -> u64 {
        *self.entry.lock()
    }
}

/// The right to hand over the next change.
pub struct Entry<'a> {
    gate: &'a Gate,
    handed: MutexGuard<'a, u64>,
}

impl<'a> Entry<'a> {
    /// Waits until all changes before are visible.
    pub fn settle(&self) {
        drop(self.gate.reached(*self.handed));
    }

    pub fn quiet(self) -> Quiet<'a> {
        let line = self.gate.reached(*self.handed);
        Quiet { entry: self, _line: line }
    }

    /// The change was handed over. Lets the next one in.
    pub fn leave(mut self) -> Ticket<'a> {
        *self.handed += 1;
        Ticket { gate: self.gate, number: *self.handed, used: false }
    }
}

pub struct Quiet<'a> {
    entry: Entry<'a>,
    _line: MutexGuard<'a, u64>,
}

impl Quiet<'_> {
    /// The collection is gone, for all who come later.
    pub fn close(&self) {
        self.entry.gate.closed.store(true, SeqCst);
    }
}

/// The number of a change that is on its way. It has to know its result before its turn.
pub struct Ticket<'a> {
    gate: &'a Gate,
    number: u64,
    used: bool,
}

impl<'a> Ticket<'a> {
    /// Waits until all changes before are done. This one is done when the turn is dropped,
    /// also if it failed.
    pub fn turn(mut self) -> Turn<'a> {
        self.used = true;
        self.take()
    }

    fn take(&self) -> Turn<'a> {
        self.gate.known.fetch_max(self.number, SeqCst);
        Turn { gate: self.gate, line: self.gate.reached(self.number - 1) }
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        // After a panic. The later ones would wait for ever.
        if !self.used {
            drop(self.take());
        }
    }
}

pub struct Turn<'a> {
    gate: &'a Gate,
    line: MutexGuard<'a, u64>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        *self.line += 1;
        self.gate.places[*self.line as usize % PLACES].notify_all();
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
        std::thread::scope(|s| {
            // More than there are places to wait.
            let all: Vec<_> = (0..200).map(|n| (n, gate.enter().leave())).collect();
            for (n, ticket) in all.into_iter().rev() {
                let seen = &seen;
                s.spawn(move || {
                    let _turn = ticket.turn();
                    seen.lock().push(n);
                });
            }
        });
        assert_eq!(*seen.lock(), (0..200).collect::<Vec<_>>());
        gate.enter().settle();
    }

    #[test]
    fn a_change_that_panics_or_fails_does_not_hold_up_the_others() {
        let gate = Gate::default();
        let (first, second, third) = (gate.enter().leave(), gate.enter().leave(), gate.enter().leave());
        std::thread::scope(|s| {
            let last = s.spawn(move || drop(third.turn()));
            let broken = s.spawn(move || {
                catch_unwind(AssertUnwindSafe(move || {
                    let _ticket = second;
                    panic!("on purpose");
                }))
            });
            std::thread::sleep(MOMENT);
            assert!(!last.is_finished() && !broken.is_finished(), "they come after the first one");
            let one = catch_unwind(AssertUnwindSafe(move || {
                let _turn = first.turn();
                panic!("on purpose");
            }));
            assert!(one.is_err() && broken.join().unwrap().is_err());
            last.join().unwrap();
        });
        assert_eq!(*gate.quiet()._line, 3);
    }

    #[test]
    fn whoever_wants_quiet_waits_for_all_and_keeps_others_out() {
        let gate = Gate::default();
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
            drop(ticket.turn());
            assert_eq!(told.iter().take(3).collect::<Vec<_>>(), ["quiet", "closed", "entered"]);
        });
    }

    #[test]
    fn work_in_the_background_lets_durable_changes_go_first() {
        let gate = Gate::default();
        let (first, second, third) = (gate.enter().leave(), gate.enter().leave(), gate.enter().leave());
        std::thread::scope(|s| {
            let ready = s.spawn(move || drop(second.turn()));
            while gate.known.load(SeqCst) < 2 {
                std::thread::yield_now();
            }
            let work = s.spawn(|| *gate.hold());
            std::thread::sleep(MOMENT);
            assert!(!work.is_finished());
            drop(first.turn());
            ready.join().unwrap();
            // It does not wait for the third one, whose result nobody knows.
            assert_eq!(work.join().unwrap(), 2);
        });
        drop(third);
    }
}
