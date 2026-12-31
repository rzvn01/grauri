//! Where the parts of a divided collection are, and what happens to them right now.
use super::*;

/// Where the parts of a collection are. This is stored with its settings.
pub struct Placed {
    /// Different for every collection that was ever made, also if the name is the same.
    pub id: String,
    /// The cell of each part, by its place in the list of cells. What is stored decides, and this
    /// follows it.
    pub(super) cells: Vec<AtomicUsize>,
    /// What each part said last about its size.
    pub(super) slots: Vec<AtomicUsize>,
    /// Held by whoever changes the settings of all parts, or moves one of them.
    pub settings: Mutex<()>,
    /// Changes of points hold this for reading. A move keeps them out while it copies.
    pub changes: RwLock<()>,
    /// So many of them wait for a move.
    pub(super) waiting: AtomicUsize,
    /// The move that is running.
    pub(super) moving: Mutex<Option<Moving>>,
    /// The way there. Known as soon as somebody asks for the collection.
    pub(super) link: OnceLock<Arc<Cells>>,
}

/// A part on its way from one cell to another one.
#[derive(Clone, Copy)]
pub struct Moving {
    pub part: usize,
    pub from: usize,
    pub to: usize,
    /// What is done right now.
    pub step: &'static str,
}

/// Until this is dropped, others see that a part is being moved.
pub struct Shown<'a>(pub(super) &'a Placed);

impl Shown<'_> {
    /// Says what is done right now.
    pub fn step(&self, step: &'static str) {
        if let Some(m) = &mut *self.0.moving.lock() {
            m.step = step;
        }
        // `GRAURI_SLOW_MOVE_MS`, only for tests: time to stop a server at this step.
        static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
        pause(&GIVEN, "GRAURI_SLOW_MOVE_MS");
    }
}

impl Drop for Shown<'_> {
    fn drop(&mut self) {
        *self.0.moving.lock() = None;
    }
}

impl Placed {
    /// The part with the number i is in the cell `cells[i]`.
    pub fn new(id: String, cells: Vec<usize>) -> Placed {
        let slots = cells.iter().map(|_| AtomicUsize::new(0)).collect();
        let cells = cells.into_iter().map(AtomicUsize::new).collect();
        let (settings, changes, moving) = (Mutex::new(()), RwLock::new(()), Mutex::new(None));
        let waiting = AtomicUsize::new(0);
        Placed { id, cells, slots, settings, changes, waiting, moving, link: OnceLock::new() }
    }

    /// The right to change points. While a part is moved, some wait for it, and the others hear
    /// that at once.
    pub fn enter(&self) -> ApiResult<RwLockReadGuard<'_, ()>> {
        if let Some(entered) = self.changes.try_read() {
            return Ok(entered);
        }
        let few = self.waiting.fetch_add(1, Ordering::SeqCst) < WAITING;
        let entered = if few { self.changes.try_read_for(MOVED_FOR) } else { None };
        self.waiting.fetch_sub(1, Ordering::SeqCst);
        let m = "a part of the collection is being moved to another cell. Nothing was changed; send the request again later";
        entered.ok_or_else(|| ApiError::Outside(m.into()))
    }

    /// Into how many parts the collection is divided.
    pub fn count(&self) -> usize {
        self.cells.len()
    }

    /// Where a part is now.
    pub fn cell(&self, part: usize) -> usize {
        self.cells[part].load(Ordering::SeqCst)
    }

    /// The cell of every part.
    pub fn cells(&self) -> Vec<usize> {
        (0..self.count()).map(|i| self.cell(i)).collect()
    }

    /// Takes over what is stored.
    pub fn take(&self, cells: &[usize]) {
        self.cells.iter().zip(cells).for_each(|(have, new)| have.store(*new, Ordering::SeqCst));
    }

    /// The move that is going on.
    pub fn moving(&self) -> Option<Moving> {
        *self.moving.lock()
    }

    /// Shows a move until the result is dropped.
    pub fn show(&self, part: usize, from: usize, to: usize) -> Shown<'_> {
        *self.moving.lock() = Some(Moving { part, from, to, step: "" });
        Shown(self)
    }

    /// All cells. `known` are those that this server was started with.
    pub fn link(&self, known: Option<&Arc<Cells>>) -> ApiResult<&Arc<Cells>> {
        if let (None, Some(cells)) = (self.link.get(), known) {
            let _ = self.link.set(cells.clone());
        }
        let missing = "the parts of this collection are in other cells, and this server does not know them";
        self.link.get().ok_or_else(|| ApiError::Outside(missing.into()))
    }

    /// Clients cannot use names with a `/`.
    pub fn name(&self, part: usize) -> String {
        format!("{HIDDEN}{}/{part}", self.id)
    }

    /// With its parts in these cells.
    pub fn json(&self, cells: &[usize]) -> Value {
        json!({"id": self.id, "cells": cells})
    }

    /// Reads the places as they are stored.
    pub fn read(v: &Value) -> Option<Placed> {
        let cells = v["cells"].as_array()?.iter().map(|c| Some(c.as_u64()? as usize));
        Some(Placed::new(v["id"].as_str()?.into(), cells.collect::<Option<_>>()?))
    }
}

pub const HIDDEN: &str = "part/";

/// The answer to a change of points while somebody has the collection for long, for example to
/// build an index. Nothing was tried.
pub const OCCUPIED: &str = "the collection is occupied";

/// Changes of points wait so long for that.
pub(super) const OCCUPIED_FOR: Duration = Duration::from_secs(60);

/// So many changes of a collection wait for a move. Each keeps one of the places for changes of all
/// collections.
pub(super) const WAITING: usize = 64;

/// And they wait so long, for the same reason as above. It is a little longer than a move takes if
/// nothing else is set, so that the move is given up and not the change.
pub(super) const MOVED_FOR: Duration = Duration::from_secs(70);

/// `GRAURI_MOVE_SECONDS`.
pub(super) static MOVE_TIME: AtomicU64 = AtomicU64::new(60);

/// How long writes may wait for a move, in seconds.
pub fn set_move_time(seconds: u64) {
    MOVE_TIME.store(seconds, Ordering::Relaxed);
}

/// A move keeps changes of the collection out for at most so long.
pub fn move_time() -> Duration {
    Duration::from_secs(MOVE_TIME.load(Ordering::Relaxed))
}
