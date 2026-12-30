//! Parts of a collection in other cells. A cell is a complete Grauri. A part is an ordinary
//! collection there with a name that no client can use, so storing it, taking it over and backing
//! it up work as always. The first cell is the front: clients talk to it, and it knows all
//! collections.
//!
//! `Far` is the side that asks, for one part and one request. `answer` is the other side.
use crate::collection::{as_stored, prepare, Inner, Later, SearchParams};
use crate::db::{Collection, Db, Update};
use crate::engine::Error;
use crate::explain::Sent;
use crate::filter::Filter;
use crate::formula::Expr;
use crate::limits;
use crate::parts::{Blend, Counts, Facets, Given, Order, Part, Scope, Search, State, Tally, What};
use crate::query::Shape;
use crate::relay::{Connector, NEWEST, RETRY};
use crate::rights;
use crate::types::{ApiError, ApiResult, Fault, Point, PointId, Vector};
use crate::wire::{put_all, put_text, Wire};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::{Mutex, RwLock, RwLockReadGuard};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

/// Of the messages. A cell answers only the version that it knows.
const VERSION: u8 = 1;

/// Where the parts of a collection are. This is stored with its settings.
pub struct Placed {
    /// Different for every collection that was ever made, also if the name is the same.
    pub id: String,
    /// The cell of each part, by its place in the list of cells. What is stored decides, and this
    /// follows it.
    cells: Vec<AtomicUsize>,
    /// What each part said last about its size.
    slots: Vec<AtomicUsize>,
    /// Held by whoever changes the settings of all parts, or moves one of them.
    pub settings: Mutex<()>,
    /// Changes of points hold this for reading. A move keeps them out while it copies.
    pub changes: RwLock<()>,
    /// So many of them wait for a move.
    waiting: AtomicUsize,
    /// The move that is running.
    moving: Mutex<Option<Moving>>,
    /// The way there. Known as soon as somebody asks for the collection.
    link: OnceLock<Arc<Cells>>,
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
pub struct Shown<'a>(&'a Placed);

impl Shown<'_> {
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

    pub fn cells(&self) -> Vec<usize> {
        (0..self.count()).map(|i| self.cell(i)).collect()
    }

    /// Takes over what is stored.
    pub fn take(&self, cells: &[usize]) {
        self.cells.iter().zip(cells).for_each(|(have, new)| have.store(*new, Ordering::SeqCst));
    }

    pub fn moving(&self) -> Option<Moving> {
        *self.moving.lock()
    }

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

    pub fn read(v: &Value) -> Option<Placed> {
        let cells = v["cells"].as_array()?.iter().map(|c| Some(c.as_u64()? as usize));
        Some(Placed::new(v["id"].as_str()?.into(), cells.collect::<Option<_>>()?))
    }
}

pub const HIDDEN: &str = "part/";

thread_local! {
    static STRICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static WAITS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether this thread carries out a request and may wait for other cells. The threads that
/// receive requests must not.
pub fn waits() -> bool {
    WAITS.get()
}

/// Ends what `strict` has begun.
pub struct Strict(());

impl Drop for Strict {
    fn drop(&mut self) {
        STRICT.set(false);
        WAITS.set(false);
    }
}

/// To be called by the thread that carries out a request. `on`: it has to see the newest state, so
/// the leaders of other cells make sure that they still lead.
pub fn strict(on: bool) -> Strict {
    STRICT.set(on);
    WAITS.set(true);
    Strict(())
}

enum Place {
    /// This process.
    Here,
    /// Name and port.
    There(String),
}

/// How the other cells are reached.
struct Net {
    client: Client<Connector, Body>,
    runtime: Handle,
    key: Option<String>,
    encrypted: bool,
}

/// What a question needs on its way.
#[derive(Clone, Copy, PartialEq)]
enum Way {
    Ask,
    /// The answer must be the newest state.
    Strict,
    Change,
    /// A change of settings, for which all points can have to be read.
    Slow,
    /// For the leader of the cell, which has no more time than this.
    Soon(Duration),
}

impl Way {
    fn changes(self) -> bool {
        matches!(self, Way::Change | Way::Slow | Way::Soon(_))
    }
}

/// The longest time for a change of settings in a cell.
const LONG: Duration = Duration::from_secs(4 * 3600);

/// A question that got no answer.
enum Lost {
    /// It did not arrive.
    Never(String),
    /// It may have arrived.
    Maybe(String),
    /// It was turned away, and would be again.
    Refused(String),
    /// This server is the front, but does not lead any more. Nothing was tried.
    Standby,
}

/// Which leader of the front sent a change (its time of leading, and its number in a group), and how
/// often it has lost sight of one before. A cell
/// refuses changes with a lower number than it has seen. So nothing arrives late, once its sender
/// has given it up and something newer was stored.
pub type Term = (u64, u64, u64);

/// The answer to a change of points while somebody has the collection for long, for example to
/// build an index. Nothing was tried.
pub const OCCUPIED: &str = "the collection is occupied";
/// Changes of points wait so long for that.
const OCCUPIED_FOR: Duration = Duration::from_secs(60);
/// So many changes of a collection wait for a move. Each keeps one of the places for changes of all
/// collections.
const WAITING: usize = 64;
/// And they wait so long, for the same reason as above. It is a little longer than a move takes if
/// nothing else is set, so that the move is given up and not the change.
const MOVED_FOR: Duration = Duration::from_secs(70);
/// The answer to a change with a lower number.
pub const OUTDATED: &str = "the front has sent something newer meanwhile";
/// A standby hears of a move at most so much later than the leader.
const HEARD: Duration = Duration::from_secs(2);
/// A change is tried again for so long while a cell does not answer.
const PATIENCE: Duration = Duration::from_secs(20);

/// All cells, the front first.
pub struct Cells {
    db: Weak<Db>,
    places: Vec<Place>,
    net: Option<Net>,
    /// The last number of `Term`.
    lost: AtomicU64,
    /// Collections whose parts are being made.
    pub making: Mutex<HashSet<String>>,
}

impl Cells {
    /// So many cells that are all this process, for tests.
    pub fn here(db: &Arc<Db>, n: usize) -> Arc<Cells> {
        crate::filter::KEEP.store(true, Ordering::Relaxed);
        Cells::new(db, (0..n).map(|_| Place::Here).collect(), None)
    }

    fn new(db: &Arc<Db>, places: Vec<Place>, net: Option<Net>) -> Arc<Cells> {
        let (db, lost, making) = (Arc::downgrade(db), AtomicU64::new(0), Mutex::default());
        Arc::new(Cells { db, places, net, lost, making })
    }

    /// This server as the front, and the other cells by name and port. They share the API key,
    /// and the certificate if there is one (`expected`).
    pub fn connect(
        db: &Arc<Db>,
        others: &[String],
        key: Option<String>,
        expected: Option<Arc<std::sync::Mutex<String>>>,
        runtime: Handle,
    ) -> Arc<Cells> {
        let encrypted = expected.is_some();
        let mut builder = Client::builder(TokioExecutor::new());
        builder.pool_idle_timeout(Duration::from_secs(20));
        let client = builder.build(Connector { expected: expected.unwrap_or_default(), grpc: false });
        let places = [Place::Here].into_iter().chain(others.iter().cloned().map(Place::There));
        Cells::new(db, places.collect(), Some(Net { client, runtime, key, encrypted }))
    }

    pub fn count(&self) -> usize {
        self.places.len()
    }

    /// The cells for so many parts of a new collection.
    pub fn choose(&self, parts: usize) -> Vec<usize> {
        (0..parts).map(|i| i % self.places.len()).collect()
    }

    /// Whether these are two servers. In one server, a part would have the same name twice.
    pub fn apart(&self, a: usize, b: usize) -> bool {
        let same = match (self.places.get(a), self.places.get(b)) {
            (Some(Place::Here), Some(Place::Here)) => true,
            (Some(Place::There(a)), Some(Place::There(b))) => a == b,
            _ => a == b,
        };
        !same
    }

    /// What a cell is called in messages.
    pub fn name(&self, cell: usize) -> String {
        match self.places.get(cell) {
            Some(Place::There(address)) => format!("the cell {address}"),
            _ => format!("the cell {cell}"),
        }
    }

    fn send(&self, cell: usize, question: Vec<u8>, way: Way) -> Result<Vec<u8>, Lost> {
        let lost = |why: &dyn std::fmt::Display| format!("{} does not answer: {why}", self.name(cell));
        match self.places.get(cell) {
            None => Err(Lost::Never(format!("cell {cell} is not in the list of cells"))),
            Some(Place::Here) => {
                let db = self.db.upgrade().ok_or_else(|| Lost::Never(lost(&"it ends")))?;
                let mut told = Told::default();
                let raw = answer(&db, &question, !way.changes(), &mut told);
                match told.0 {
                    None => Ok(raw),
                    // Not `Never`: the relay of this server looks for the new leader.
                    Some(ApiError::Standby) => Err(Lost::Standby),
                    Some(_) => Err(Lost::Maybe("the leader changed".into())),
                }
            }
            Some(Place::There(address)) => {
                let net = self.net.as_ref().expect("other cells come with a way to them");
                let time = match way {
                    Way::Soon(time) => time,
                    Way::Slow => limits::left().unwrap_or(LONG) + Duration::from_secs(1),
                    _ => limits::left().unwrap_or(limits::USUAL) + Duration::from_secs(1),
                };
                let ask = net.ask(address, question, way, time);
                net.runtime.block_on(ask).map_err(|e| match e {
                    Lost::Never(m) => Lost::Never(lost(&m)),
                    Lost::Maybe(m) => Lost::Maybe(lost(&m)),
                    Lost::Refused(m) => Lost::Refused(format!("{} refuses: {m}", self.name(cell))),
                    Lost::Standby => Lost::Standby,
                })
            }
        }
    }

    /// Asks a cell. `put` adds what the question needs besides its kind. The second part of the
    /// answer is the number of slots of the collection.
    fn put_and_send<T: Wire>(
        &self,
        cell: usize,
        name: &str,
        (what, way): (u8, Way),
        rules: &[Value],
        put: &dyn Fn(&mut Vec<u8>),
    ) -> Result<(ApiResult<T>, usize), Lost> {
        let mut q = vec![VERSION];
        put_text(name, &mut q);
        put_all(rules, &mut q);
        limits::left().map(|t| t.as_millis() as u64).put(&mut q);
        q.push(what);
        put(&mut q);
        let _question = limits::borrow(q.len());
        let raw = self.send(cell, q, way)?;
        let _answer = limits::borrow(raw.len());
        let b = &mut &raw[..];
        let head = <(usize, usize, bool)>::read(b);
        let done = match head {
            Some((_, _, true)) => T::read(b).map(Ok),
            Some((_, _, false)) => ApiError::read(b).map(|e| Err(limits::own(e))),
            None => None,
        };
        let done = done.unwrap_or_else(|| {
            Err(ApiError::Outside(format!("{} gave an answer of another version", self.name(cell))))
        });
        // It counts as if the work had been done here.
        limits::spend(head.map_or(0, |h| h.0));
        Ok((done, head.map_or(0, |h| h.1)))
    }

    /// Asks for one part. Nothing changes, so it can be asked again if the cell was not reached,
    /// for example while it changes its leader.
    fn ask<T: Wire>(
        &self,
        placed: &Placed,
        part: usize,
        what: (u8, Way),
        rules: &[Value],
        put: &dyn Fn(&mut Vec<u8>),
    ) -> ApiResult<T> {
        let (end, name) = (Instant::now() + patience(), placed.name(part));
        loop {
            let cell = placed.cell(part);
            match self.put_and_send(cell, &name, what, rules, put) {
                // It was moved since this server has looked where it is.
                Ok((Err(ApiError::NotFound(m)), _))
                    if m == not_here(&name) && Instant::now() < end && self.moved(placed, part, cell) => {}
                Ok((done, slots)) => {
                    placed.slots[part].store(slots, Ordering::Relaxed);
                    return done;
                }
                Err(lost) => once_more(lost, end)?,
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Whether a part that is not in this cell is in another one now. The leader knows that before
    /// the old copy goes, so without a new place the part is missing. A standby waits a moment.
    fn moved(&self, placed: &Placed, part: usize, cell: usize) -> bool {
        let end = Instant::now() + HEARD.min(patience());
        loop {
            let Some(db) = self.db.upgrade() else { return false };
            // First this: whoever leads now has seen all moves until now.
            let last = db.still_leads() || Instant::now() >= end;
            let Some(now) = db.placed(&placed.id) else { return false };
            // Everything was loaded again, and only what is new hears of later changes.
            if !std::ptr::eq(&*now, placed) {
                placed.take(&now.cells());
            }
            if placed.cell(part) != cell || last {
                return placed.cell(part) != cell;
            }
            drop((now, db));
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Asks this cell about a part, wherever the part belongs. The answer is the newest state.
    pub fn ask_newest<T: Wire>(
        &self,
        cell: usize,
        name: &str,
        what: u8,
        put: &dyn Fn(&mut Vec<u8>),
    ) -> ApiResult<T> {
        let end = Instant::now() + patience();
        loop {
            match self.put_and_send(cell, name, (what, Way::Strict), &[], put) {
                Ok((done, _)) => return done,
                Err(lost) => once_more(lost, end)?,
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Asks a cell for a change. `again`: it may be carried out twice if nobody knows about the
    /// first time.
    pub fn change(
        &self,
        cell: usize,
        name: &str,
        what: u8,
        again: bool,
        put: &dyn Fn(&mut Vec<u8>),
    ) -> ApiResult<()> {
        let db = self.db.upgrade().ok_or(ApiError::Standby)?;
        let led = db.front_term()?.1;
        self.change_in(led, cell, name, (what, again), put)
    }

    /// The same, but only while this server leads for the time with the number `led`. If it leads
    /// again later, others may have changed what the caller has looked at.
    pub fn change_in(
        &self,
        led: (u64, u64),
        cell: usize,
        name: &str,
        (what, again): (u8, bool),
        put: &dyn Fn(&mut Vec<u8>),
    ) -> ApiResult<()> {
        let db = self.db.upgrade().ok_or(ApiError::Standby)?;
        let begun = Instant::now();
        let mut end = begun + patience();
        let occupied = limits::left().unwrap_or(OCCUPIED_FOR).min(OCCUPIED_FOR);
        // Tests have this process at several places. It is always the first one.
        let place = if matches!(self.places.get(cell), Some(Place::Here)) { 0 } else { cell };
        loop {
            let (front, epoch) = db.front_term()?;
            if epoch != led {
                return Err(ApiError::Standby);
            }
            let term: Term = (epoch.0, epoch.1, self.lost.load(Ordering::SeqCst));
            let way = if what >= SCHEMA { Way::Slow } else { Way::Change };
            let sent = self.put_and_send::<()>(cell, name, (what, way), &[], &|q| {
                front.put(q);
                term.put(q);
                place.put(q);
                put(q);
            });
            match sent {
                Ok((Err(ApiError::Outside(m)), _)) if m == OUTDATED => {
                    // Nothing was stored. Another change of this leader was lost meanwhile, or
                    // another one leads.
                    let most = if way == Way::Slow { LONG } else { 2 * PATIENCE };
                    if self.lost.load(Ordering::SeqCst) == term.2 || begun.elapsed() > most {
                        return Err(ApiError::Standby);
                    }
                }
                // As in an undivided collection, changes wait until it is done. But not for long: a
                // client that has given up must not find its change after a newer one.
                Ok((Err(ApiError::Outside(m)), _)) if m == OCCUPIED => {
                    if what == DELETE || begun.elapsed() > occupied {
                        let m = "a part of the collection is busy with a change of its settings. Nothing was changed there; try again later";
                        return Err(ApiError::Outside(m.into()));
                    }
                    std::thread::sleep(Duration::from_millis(200));
                    end = Instant::now() + patience();
                }
                Ok((done, _)) => return done,
                Err(Lost::Never(_)) if Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(Lost::Never(m) | Lost::Refused(m)) => return Err(ApiError::Outside(m)),
                Err(Lost::Standby) => return Err(ApiError::Standby),
                Err(Lost::Maybe(m)) => {
                    // From now on, it is refused if it is still on its way.
                    self.lost.fetch_add(1, Ordering::SeqCst);
                    if !again || Instant::now() > end {
                        let m = format!("{m}. It is unknown whether the request was carried out");
                        return Err(ApiError::Outside(m));
                    }
                }
            }
        }
    }

    /// The next points of one part after `after`, in the order of their ids and encoded as in a
    /// snapshot: at most `most`, and fewer if they are large. One answer is one state of the part.
    pub fn rows(
        &self,
        placed: &Placed,
        part: usize,
        after: Option<PointId>,
        most: usize,
    ) -> ApiResult<Vec<(PointId, Vec<u8>)>> {
        let cell = self.name(placed.cell(part));
        let rows = self.ask(placed, part, (ROWS, Way::Strict), &[], &|q| (after, most).put(q));
        rows.map_err(|e| match e {
            // The cell has answered, but without its name.
            ApiError::NotFound(m) | ApiError::Outside(m) | ApiError::BadRequest(m)
                if !m.starts_with(&cell) =>
            {
                ApiError::Outside(format!("{cell} cannot give the points of its part: {m}"))
            }
            e => e,
        })
    }

    /// The cells that are other servers.
    pub fn others(&self) -> Vec<usize> {
        (0..self.places.len()).filter(|i| matches!(self.places[*i], Place::There(_))).collect()
    }

    /// The other cells refuse every change that was sent before this, once they have seen a later one.
    pub fn outdate(&self) {
        self.lost.fetch_add(1, Ordering::SeqCst);
    }

    /// Lets a cell keep this moment for the backup `set` of all cells, and store it afterwards. It is
    /// asked only once, because the second time would be another moment.
    pub fn mark(&self, cell: usize, set: &str, until: Instant) -> Result<(), String> {
        let db = self.db.upgrade().ok_or("this server ends")?;
        let (front, epoch) = db.front_term().map_err(|e| e.text())?;
        let term: Term = (epoch.0, epoch.1, self.lost.load(Ordering::SeqCst));
        let way = Way::Soon(until.saturating_duration_since(Instant::now()));
        let sent = self.put_and_send::<()>(cell, "", (MARK, way), &[], &|q| {
            front.put(q);
            term.put(q);
            cell.put(q);
            put_text(set, q);
        });
        match sent {
            Ok((done, _)) => done.map_err(|e| self.refusal(cell, e)),
            Err(Lost::Never(m) | Lost::Maybe(m) | Lost::Refused(m)) => Err(m),
            Err(Lost::Standby) => Err("the leader changed".into()),
        }
    }

    /// Waits until a cell has stored its part of the backup `set`, and returns the name of that.
    pub fn stored(&self, cell: usize, set: &str) -> Result<String, String> {
        let (mut heard, mut pause) = (Instant::now(), Duration::from_millis(50));
        loop {
            let way = Way::Soon(Duration::from_secs(10));
            match self.put_and_send(cell, "", (MARKED, way), &[], &|q| put_text(set, q)) {
                Ok((Ok(Some(name)), _)) => return Ok(name),
                Ok((Ok(None), _)) => heard = Instant::now(),
                Ok((Err(e), _)) => return Err(self.refusal(cell, e)),
                Err(Lost::Never(_) | Lost::Maybe(_)) if heard.elapsed() < PATIENCE => {}
                Err(Lost::Never(m) | Lost::Maybe(m) | Lost::Refused(m)) => return Err(m),
                Err(Lost::Standby) => return Err("the leader changed".into()),
            }
            if !self.db.upgrade().is_some_and(|db| db.still_leads()) {
                return Err("another instance leads now".into());
            }
            std::thread::sleep(pause);
            pause = (pause * 2).min(Duration::from_secs(2));
        }
    }

    /// What a cell says about a backup of all cells if it cannot take part.
    fn refusal(&self, cell: usize, e: ApiError) -> String {
        match e {
            // It looks for a part of a collection.
            ApiError::NotFound(_) => {
                format!("{} has an older version, which knows no backup of all cells", self.name(cell))
            }
            e => format!("{}: {}", self.name(cell), e.text()),
        }
    }

    /// All parts in a cell: their names, settings and payload indexes.
    pub fn list(&self, cell: usize) -> ApiResult<Vec<(String, Value, Value)>> {
        match self.put_and_send(cell, "", (LIST, Way::Strict), &[], &|_| {}) {
            Ok((all, _)) => all,
            Err(Lost::Never(m) | Lost::Maybe(m) | Lost::Refused(m)) => Err(ApiError::Outside(m)),
            Err(Lost::Standby) => Err(ApiError::Standby),
        }
    }
}

/// How long a question is asked again if a cell does not answer.
fn patience() -> Duration {
    PATIENCE.min(limits::left().unwrap_or(PATIENCE))
}

/// Whether a question that changes nothing can be asked again.
fn once_more(lost: Lost, end: Instant) -> ApiResult<()> {
    match lost {
        Lost::Never(_) | Lost::Maybe(_) if Instant::now() < end => Ok(()),
        Lost::Never(m) | Lost::Maybe(m) | Lost::Refused(m) => Err(ApiError::Outside(m)),
        Lost::Standby => Err(ApiError::Standby),
    }
}

impl Net {
    async fn ask(&self, address: &str, question: Vec<u8>, way: Way, time: Duration) -> Result<Vec<u8>, Lost> {
        let scheme = if self.encrypted { "https" } else { "http" };
        let what = if way.changes() { "change" } else { "ask" };
        let mut request = Request::post(format!("{scheme}://{address}/part/{what}"));
        if let Some(key) = &self.key {
            request = request.header("api-key", key);
        }
        if way == Way::Strict {
            request = request.header(NEWEST, "all");
        }
        let request = request.body(question.into()).map_err(|e| Lost::Never(e.to_string()))?;
        let work = async {
            let answer = self.client.request(request).await.map_err(|e| match e.is_connect() {
                true => Lost::Never("no connection".into()),
                false => Lost::Maybe("the connection broke".into()),
            })?;
            let (status, retry) = (answer.status(), answer.headers().get(RETRY).cloned());
            let body = Limited::new(answer.into_body(), 1 << 30).collect().await;
            let body = body.map_err(|_| Lost::Maybe("the answer is cut off".into()))?.to_bytes();
            if status == StatusCode::OK {
                return Ok(body.to_vec());
            }
            let text = String::from_utf8_lossy(&body[..body.len().min(500)]).into_owned();
            Err(match status.is_client_error() {
                true => Lost::Refused(text),
                false if retry.is_some_and(|r| r == "no") => Lost::Never(text),
                false => Lost::Maybe(text),
            })
        };
        let late = |_| Lost::Maybe(format!("no answer in {time:.1?}"));
        tokio::time::timeout(time, work).await.map_err(late)?
    }
}

const STATE: u8 = 1;
pub const COUNT: u8 = 2;
const FIND: u8 = 3;
const SCAN: u8 = 4;
const SAMPLE: u8 = 5;
const ORDERED: u8 = 6;
const COUNTS: u8 = 7;
const BEST: u8 = 8;
const TALLY: u8 = 9;
const FORMULA: u8 = 10;
const VECTORS: u8 = 11;
const VALUES: u8 = 12;
const POINTS: u8 = 13;
const FACET: u8 = 14;
const FAILED: u8 = 15;
const LIST: u8 = 16;
/// The next points after an id, as they are stored. For a move.
pub const COPY: u8 = 20;
/// Stores such points as they are. This is a change.
pub const FILL: u8 = 21;
/// Of a backup of all cells: keep this moment, and whether it is stored.
const MARK: u8 = 30;
const MARKED: u8 = 31;
/// The next points of a part as they are stored, for a snapshot.
const ROWS: u8 = 40;
/// Once an answer to that has so many bytes, the rest comes with the next one. Smaller answers are
/// not refused because of large ones at the same time.
const PAGE: usize = 2 << 20;
/// The most points in such an answer if they are read from files. Changes of the part wait for it.
const FROM_FILES: usize = 200;
/// The same as `CHANGE`, for points of a snapshot: their vectors are as they are stored.
pub const STORED: u8 = 41;
/// From here on, something changes.
pub const CHANGE: u8 = 64;
pub const CREATE: u8 = 65;
pub const DELETE: u8 = 66;
pub const SCHEMA: u8 = 67;
pub const SETTINGS: u8 = 68;
pub const ADD_VECTOR: u8 = 69;
pub const REMOVE_VECTOR: u8 = 70;
/// All settings as they are given, instead of some of them.
pub const REPLACE: u8 = 71;

fn changes(what: u8) -> bool {
    what >= CHANGE || matches!(what, FILL | STORED)
}

/// So many bytes of points are copied at a time. Larger questions and answers count as memory of
/// all requests together.
const COPIED: usize = 900 << 10;

/// `GRAURI_MOVE_SECONDS`.
static MOVE_TIME: AtomicU64 = AtomicU64::new(60);

pub fn set_move_time(seconds: u64) {
    MOVE_TIME.store(seconds, Ordering::Relaxed);
}

/// A move keeps changes of the collection out for at most so long.
pub fn move_time() -> Duration {
    Duration::from_secs(MOVE_TIME.load(Ordering::Relaxed))
}

// ---------- the side that asks ----------

/// Ids by the numbers that this side gave them.
#[derive(Default)]
struct Names {
    ids: Vec<PointId>,
    numbers: HashMap<PointId, u32>,
}

/// One part for one request.
pub struct Far {
    cells: Arc<Cells>,
    placed: Arc<Placed>,
    part: usize,
    /// The rules for documents that apply to the request.
    rules: Arc<Vec<Value>>,
    strict: bool,
    names: RwLock<Names>,
}

impl Far {
    /// All parts of a collection.
    pub fn all(cells: &Arc<Cells>, placed: &Arc<Placed>, rules: Vec<Value>) -> Vec<Far> {
        let rules = Arc::new(rules);
        let one = |part| Far {
            cells: cells.clone(),
            placed: placed.clone(),
            part,
            rules: rules.clone(),
            strict: STRICT.get(),
            names: RwLock::default(),
        };
        (0..placed.count()).map(one).collect()
    }

    fn ask<T: Wire>(&self, what: u8, put: impl Fn(&mut Vec<u8>)) -> ApiResult<T> {
        let what = if self.strict { (what, Way::Strict) } else { (what, Way::Ask) };
        self.cells.ask(&self.placed, self.part, what, &self.rules, &put)
    }

    /// For calls that cannot fail in this process. The request ends with the error.
    fn get<T: Wire>(&self, what: u8, put: impl Fn(&mut Vec<u8>)) -> T {
        self.ask(what, put).unwrap_or_else(|e| limits::fail(e))
    }

    fn number(&self, ids: impl IntoIterator<Item = PointId>) -> Vec<u32> {
        let names = &mut *self.names.write();
        let one = |id| {
            *names.numbers.entry(id).or_insert_with(|| {
                names.ids.push(id);
                names.ids.len() as u32 - 1
            })
        };
        ids.into_iter().map(one).collect()
    }

    fn ids(&self, slots: &[u32]) -> Vec<PointId> {
        let names = self.names.read();
        slots.iter().map(|s| names.ids[*s as usize]).collect()
    }

    fn named<T>(&self, found: Vec<(PointId, T)>) -> Vec<(u32, T)> {
        let (ids, rest): (Vec<_>, Vec<_>) = found.into_iter().unzip();
        self.number(ids).into_iter().zip(rest).collect()
    }

    fn put_scope(&self, scope: &Scope<u32>, out: &mut Vec<u8>) {
        put_filters(scope.filters, out);
        put_all(&scope.without.iter().copied().collect::<Vec<_>>(), out);
        scope.among.map(|a| self.ids(a)).put(out);
    }
}

fn put_filters(all: Option<&[&Filter]>, out: &mut Vec<u8>) {
    all.is_some().put(out);
    let all = all.unwrap_or(&[]);
    all.len().put(out);
    all.iter().for_each(|f| f.sent().put(out));
}

fn put_filter(f: Option<&Filter>, out: &mut Vec<u8>) {
    f.is_some().put(out);
    f.into_iter().for_each(|f| f.sent().put(out));
}

impl Part for Far {
    fn state(&self) -> State {
        self.get(STATE, |_| {})
    }

    /// Only decides how to search, so what the part said last is good enough.
    fn slots(&self) -> usize {
        match self.placed.slots[self.part].load(Ordering::Relaxed) {
            0 => self.state().slots,
            n => n,
        }
    }

    fn count(&self, filter: Option<&Filter>) -> usize {
        self.get(COUNT, |q| put_filter(filter, q))
    }

    fn id(&self, slot: u32) -> PointId {
        self.names.read().ids[slot as usize]
    }

    fn find(&self, ids: &[PointId]) -> Vec<Option<u32>> {
        let found: Vec<bool> = self.get(FIND, |q| put_all(ids, q));
        let one = |(id, found): (&PointId, bool)| found.then(|| self.number([*id])[0]);
        ids.iter().zip(found).map(one).collect()
    }

    fn scan(
        &self,
        from: Option<PointId>,
        filters: Option<&[&Filter]>,
        skip: usize,
        limit: usize,
    ) -> Vec<u32> {
        let found: Vec<PointId> = self.get(SCAN, |q| {
            from.put(q);
            put_filters(filters, q);
            (skip, limit).put(q);
        });
        self.number(found)
    }

    fn sample(&self, filters: Option<&[&Filter]>, n: usize) -> (Vec<u32>, usize) {
        let (found, total): (Vec<PointId>, usize) = self.get(SAMPLE, |q| {
            put_filters(filters, q);
            n.put(q);
        });
        (self.number(found), total)
    }

    fn ordered(&self, by: &Order, scope: &Scope<u32>, once: bool, limit: usize) -> Vec<(f64, u32, Value)> {
        let rows: Vec<(f64, PointId, Value)> = self.get(ORDERED, |q| {
            put_text(by.key, q);
            (by.desc, by.from).put(q);
            self.put_scope(scope, q);
            (once, limit).put(q);
        });
        let numbers = self.number(rows.iter().map(|r| r.1));
        rows.into_iter().zip(numbers).map(|((x, _, v), n)| (x, n, v)).collect()
    }

    fn counts(&self, s: &Search, corpus: Option<&Filter>) -> ApiResult<Counts> {
        self.ask(COUNTS, |q| {
            put_search(s, q);
            put_filter(corpus, q);
        })
    }

    fn best(&self, s: &Search, scope: &Scope<u32>, c: &Counts, take: usize) -> ApiResult<Vec<(u32, f32)>> {
        let found: Vec<(PointId, f32)> = self.ask(BEST, |q| {
            put_search(s, q);
            self.put_scope(scope, q);
            c.put(q);
            take.put(q);
        })?;
        Ok(self.named(found))
    }

    fn tally(&self, s: &Search, scope: &Scope<u32>, counts: &Counts, own: f32) -> ApiResult<Tally> {
        self.ask(TALLY, |q| {
            put_search(s, q);
            self.put_scope(scope, q);
            counts.put(q);
            own.put(q);
        })
    }

    fn formula(
        &self,
        f: (&Expr, &Value),
        defaults: &Value,
        scope: &Scope<u32>,
        scores: &[Given],
    ) -> Result<Vec<(u32, f32)>, (usize, ApiError)> {
        type Found = Result<Vec<(PointId, f32)>, (usize, ApiError)>;
        let found: ApiResult<Found> = self.ask(FORMULA, |q| {
            f.1.put(q);
            defaults.put(q);
            self.put_scope(scope, q);
            put_all(scores, q);
        });
        Ok(self.named(found.map_err(|e| (0, e))??))
    }

    fn vectors(&self, slots: &[u32], name: &str) -> Vec<Option<Vector>> {
        self.get(VECTORS, |q| {
            self.ids(slots).put(q);
            put_text(name, q);
        })
    }

    fn values(&self, slots: &[u32], path: &str) -> Vec<Vec<Value>> {
        self.get(VALUES, |q| {
            self.ids(slots).put(q);
            put_text(path, q);
        })
    }

    fn points(&self, slots: &[u32], shape: &Shape) -> Vec<Option<Map<String, Value>>> {
        self.get(POINTS, |q| {
            self.ids(slots).put(q);
            shape.put(q);
        })
    }

    fn facet(&self, path: &str, filter: Option<&Filter>, all: &mut Facets) -> Option<Later> {
        let found: Vec<(String, Value, usize)> = self.get(FACET, |q| {
            put_text(path, q);
            put_filter(filter, q);
        });
        for (text, v, n) in found {
            all.entry(text).or_insert((v, 0)).1 += n;
        }
        None
    }

    fn failed(&self, slot: u32, filters: &[&Filter], sent: &[Sent]) -> ApiResult<(bool, Vec<Value>)> {
        self.ask(FAILED, |q| {
            self.id(slot).put(q);
            put_filters(Some(filters), q);
            sent.len().put(q);
            for (f, at) in sent {
                f.put(q);
                at.put(q);
            }
        })
    }
}

// ---------- the side that answers ----------

/// What the relay of this cell has to know about an answer: `Standby` if nothing was tried because
/// this server does not lead, `Stopped` if it is unknown.
#[derive(Default)]
pub struct Told(pub Option<ApiError>);

/// Answers a question of the front. An error is an answer as well.
pub fn answer(db: &Db, question: &[u8], reads: bool, told: &mut Told) -> Vec<u8> {
    let b = &mut &question[..];
    let head = (|| {
        let version = u8::read(b)?;
        Some((version, String::read(b)?, Vec::<Value>::read(b)?, Option::<u64>::read(b)?, u8::read(b)?))
    })();
    let mut out = Vec::new();
    let mut reply = |spent: usize, slots: usize, done: ApiResult<Vec<u8>>| {
        (spent, slots).put(&mut out);
        done.is_ok().put(&mut out);
        match done {
            Ok(raw) => out.extend(raw),
            Err(e) => e.put(&mut out),
        }
    };
    let Some((VERSION, name, rules, left, what)) = head else {
        reply(0, 0, Err(ApiError::Outside("this cell has another version than the front".into())));
        return out;
    };
    let set = matches!(what, MARK | MARKED);
    if reads && (changes(what) || set) {
        reply(0, 0, Err(unread()));
        return out;
    }
    if set {
        let done = backed_up(db, what, b);
        // The relay looks for the leader.
        told.0 = matches!(done, Err(ApiError::Standby)).then_some(ApiError::Standby);
        reply(0, 0, done);
        return out;
    }
    if changes(what) {
        let done = limits::unlimited(|| change(db, &name, what, b));
        if matches!(done, Err(ApiError::Storage(Error::Fenced))) && db.ha.is_none() {
            // Answers from this process would be outdated from now on.
            eprintln!("{}; stopping", Error::Fenced);
            std::process::exit(4);
        }
        told.0 = match &done {
            Err(ApiError::Standby) => Some(ApiError::Standby),
            // Another leader can have found it in the log.
            Err(ApiError::Storage(Error::Fenced | Error::Stopped(_))) => {
                Some(ApiError::Storage(Error::Stopped("the leader changed".into())))
            }
            _ => None,
        };
        // The front passes only the text on, so that says what helps.
        let done = done.map_err(|e| match e {
            ApiError::Storage(Error::Full(_) | Error::Memory(..)) => e,
            ApiError::Storage(e) if db.ha.is_none() && db.found_damage() => {
                ApiError::Outside(format!("{e}. {}", db.what_now()))
            }
            e => e,
        });
        reply(0, 0, done.map(|()| Vec::new()));
        return out;
    }
    if what == LIST {
        let mut raw = Vec::new();
        db.list_parts().put(&mut raw);
        reply(0, 0, Ok(raw));
        return out;
    }
    let mut slots = 0;
    let c = db.hidden(&name);
    let work = || {
        let c = c.as_ref().map_err(|_| ApiError::NotFound(not_here(&name)))?;
        let parse = |v: &Value| Ok(Arc::new(Filter::parse(Some(v))?.ok_or_else(unread)?));
        let rules: Vec<Arc<Filter>> = rules.iter().map(parse).collect::<ApiResult<_>>()?;
        // Without rules, too: this thread can belong to a request that has some.
        let _view = rights::enter_for(c, rules);
        let mut raw = Vec::new();
        slots = find_out(c, what, b, &mut raw)?;
        Ok(raw)
    };
    let left = left.map_or(limits::USUAL, Duration::from_millis);
    let (done, held) = limits::run_for(left, work);
    reply(held.size(), slots, done);
    out
}

/// The part of this cell in a backup of all cells.
fn backed_up(db: &Db, what: u8, b: &mut &[u8]) -> ApiResult<Vec<u8>> {
    if !db.still_leads() {
        return Err(ApiError::Standby);
    }
    let backup = db.backup.get();
    let backup = backup.ok_or_else(|| ApiError::BadRequest("backups are not set up there".into()))?;
    let mut raw = Vec::new();
    if what == MARK {
        let (front, term, cell, set) = <(String, Term, usize, String)>::read(b).ok_or_else(unread)?;
        // Changes that were begun before are stored by now, and those that arrive later are refused.
        let _front = db.accept(&front, term, cell)?;
        backup.mark(db, &set, cell)?;
    } else {
        backup.marked(&String::read(b).ok_or_else(unread)?)?.put(&mut raw);
    }
    Ok(raw)
}

fn not_here(name: &str) -> String {
    format!("Not found: there is no `{name}` in this cell")
}

fn unread() -> ApiError {
    ApiError::Outside("a question of the front cannot be read".into())
}

/// `GRAURI_SLOW_SETTINGS_MS`, only for tests: as if all points had to be read.
pub fn slowly() {
    static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
    pause(&GIVEN, "GRAURI_SLOW_SETTINGS_MS");
}

fn pause(given: &OnceLock<Option<u64>>, name: &str) {
    let given = given.get_or_init(|| std::env::var(name).ok()?.parse().ok());
    given.iter().for_each(|ms| std::thread::sleep(Duration::from_millis(*ms)));
}

fn change(db: &Db, name: &str, what: u8, b: &mut &[u8]) -> ApiResult<()> {
    let (front, term, cell) = <(String, Term, usize)>::read(b).ok_or_else(unread)?;
    // Until the change is stored, nobody with a higher number begins. Changes of settings can take
    // long, and others must not wait for them. If one of them comes late, the front notices it and
    // puts it right.
    let accepted = db.accept(&front, term, cell)?;
    let _front = (what < SCHEMA).then_some(accepted);
    // Asked again once the collection is free: others can have come first while this one waited.
    let still = || {
        slowly();
        db.still(term)
    };
    match what {
        CHANGE | STORED => {
            let (update, again) = (Update::read(b).ok_or_else(unread)?, bool::read(b).ok_or_else(unread)?);
            let _stored = (what == STORED).then(as_stored);
            db.change_part(name, update, again)?;
        }
        FILL => db.fill_part(name, Vec::read(b).ok_or_else(unread)?)?,
        CREATE => {
            let (config, share) = <(Value, usize)>::read(b).ok_or_else(unread)?;
            db.create_part(name, config, share)?;
        }
        DELETE => {
            db.remove(name)?;
        }
        SCHEMA => {
            let (field, spec) = <(String, Option<Value>)>::read(b).ok_or_else(unread)?;
            let c = db.hidden(name)?;
            if c.held().settings().schema().get(&field).map(|f| &f.spec) != spec.as_ref() {
                db.set_schema_of(&c, name, &field, spec.as_ref(), &still)?;
            }
        }
        SETTINGS => {
            let new = Value::read(b).ok_or_else(unread)?;
            db.change_settings_of(&db.hidden(name)?, name, &new, false, &still)?;
        }
        REPLACE => {
            let new = Value::read(b).ok_or_else(unread)?;
            db.change_settings_of(&db.hidden(name)?, name, &new, true, &still)?;
        }
        ADD_VECTOR => {
            let (vector, spec) = <(String, Value)>::read(b).ok_or_else(unread)?;
            db.add_vector_to(&db.hidden(name)?, name, &vector, &spec, &still)?;
        }
        REMOVE_VECTOR => {
            let vector = String::read(b).ok_or_else(unread)?;
            db.remove_vector_from(&db.hidden(name)?, name, &vector, &still)?;
        }
        _ => return Err(unread()),
    }
    Ok(())
}

/// Filters that came with a question.
struct Filters(Option<Vec<Value>>);

impl Filters {
    fn read(b: &mut &[u8]) -> Option<Filters> {
        let some = bool::read(b)?;
        let all = Vec::read(b)?;
        Some(Filters(some.then_some(all)))
    }

    /// Reads payloads for the filters before anybody has to wait for them, as `prepare` does for
    /// a request of a client. `nearest` is for searches that look only at some of the points.
    fn ready(&self, c: &Collection, nearest: bool) -> ApiResult<crate::filter::Prepared> {
        let one = |f: &Value| json!({"filter": f, "query": if nearest { json!([]) } else { Value::Null }});
        let all: Vec<Value> = self.0.iter().flatten().map(one).collect();
        prepare(&c.parts, &json!({"prefetch": all}), false)
    }

    fn parse(&self) -> ApiResult<Option<Vec<Filter>>> {
        let one = |v| Filter::parse(Some(v))?.ok_or_else(unread);
        self.0.as_ref().map(|all| all.iter().map(one).collect()).transpose()
    }
}

struct Asked {
    filters: Filters,
    without: HashSet<PointId>,
    among: Option<Vec<PointId>>,
}

impl Asked {
    fn read(b: &mut &[u8]) -> Option<Asked> {
        let filters = Filters::read(b)?;
        Some(Asked { filters, without: Vec::read(b)?.into_iter().collect(), among: Option::read(b)? })
    }

    /// Calls `f` with the scope. `at` are the places of the candidates that are still there.
    fn with<T>(
        &self,
        c: &Collection,
        nearest: bool,
        f: impl FnOnce(&Inner, &Scope<u32>, &[usize]) -> ApiResult<T>,
    ) -> ApiResult<T> {
        let _ready = self.filters.ready(c, nearest && self.among.is_none())?;
        let filters = self.filters.parse()?;
        let filters: Option<Vec<&Filter>> = filters.as_ref().map(|all| all.iter().collect());
        let inner = c.parts[0].read();
        let (mut among, mut at) = (Vec::new(), Vec::new());
        for (i, id) in self.among.iter().flatten().enumerate() {
            if let Some(s) = inner.slot(*id) {
                among.push(s);
                at.push(i);
            }
        }
        let among = self.among.is_some().then_some(&among[..]);
        f(&inner, &Scope { filters: filters.as_deref(), without: &self.without, among }, &at)
    }
}

/// The answer to `ROWS`.
fn page(inner: &Inner, after: Option<PointId>, most: usize) -> Vec<(PointId, Vec<u8>)> {
    let most = if inner.in_files() { most.min(FROM_FILES) } else { most };
    // `scan` begins with the id itself.
    let next = inner.scan(after, None).filter(|s| Some(inner.id(*s)) != after);
    let slots: Vec<u32> = next.take(most).collect();
    let (mut rows, mut size) = (Vec::new(), 0);
    // Large points can fill the answer early, so not all are asked for at once.
    for some in slots.chunks(25) {
        inner.expect_points(some);
        for slot in some {
            let raw = inner.point(*slot).encode();
            limits::spend(raw.len());
            size += raw.len();
            rows.push((inner.id(*slot), raw));
            if size > PAGE {
                return rows;
            }
        }
    }
    rows
}

/// Answers a question that changes nothing. Returns the number of slots.
fn find_out(c: &Collection, what: u8, b: &mut &[u8], out: &mut Vec<u8>) -> ApiResult<usize> {
    let none = HashSet::new();
    match what {
        STATE => Part::state(&*c.parts[0].read()).put(out),
        COUNT => {
            let f = Filters(Option::read(b).ok_or_else(unread)?.map(|f| vec![f]));
            let _ready = f.ready(c, false)?;
            let f = f.parse()?;
            c.parts[0].read().count(f.as_ref().map(|f| &f[0])).put(out);
        }
        FIND => {
            let ids = Vec::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            Part::find(&*inner, &ids).iter().map(Option::is_some).collect::<Vec<_>>().put(out);
        }
        SCAN => {
            let read =
                |b: &mut &[u8]| Some((Option::read(b)?, Filters::read(b)?, <(usize, usize)>::read(b)?));
            let (from, filters, (skip, limit)) = read(b).ok_or_else(unread)?;
            let all = filters.parse()?;
            let all: Option<Vec<&Filter>> = all.as_ref().map(|a| a.iter().collect());
            let inner = c.parts[0].read();
            ids(&inner, &Part::scan(&*inner, from, all.as_deref(), skip, limit)).put(out);
        }
        COPY => {
            let after = Option::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            let (mut n, mut page) = (0usize, Vec::new());
            for slot in inner.scan(after, None).filter(|s| Some(inner.id(*s)) != after) {
                inner.point(slot).put(&mut page);
                n += 1;
                if page.len() > COPIED {
                    break;
                }
            }
            // The same as a list of them.
            n.put(out);
            out.extend(page);
        }
        SAMPLE => {
            let read = |b: &mut &[u8]| Some((Filters::read(b)?, usize::read(b)?));
            let (filters, n) = read(b).ok_or_else(unread)?;
            let _ready = filters.ready(c, false)?;
            let all = filters.parse()?;
            let all: Option<Vec<&Filter>> = all.as_ref().map(|a| a.iter().collect());
            let inner = c.parts[0].read();
            let (found, total) = inner.sample(all.as_deref(), n);
            (ids(&inner, &found), total).put(out);
        }
        ORDERED => {
            let read = |b: &mut &[u8]| {
                let order = <(String, bool, Option<f64>)>::read(b)?;
                Some((order, Asked::read(b)?, <(bool, usize)>::read(b)?))
            };
            let ((key, desc, from), scope, (once, limit)) = read(b).ok_or_else(unread)?;
            let rows = scope.with(c, false, |inner, scope, _| {
                let rows = inner.ordered(&Order { key: &key, desc, from }, scope, once, limit);
                Ok(rows.into_iter().map(|(x, s, v)| (x, inner.id(s), v)).collect::<Vec<_>>())
            })?;
            rows.put(out);
        }
        COUNTS => {
            let read = |b: &mut &[u8]| Some((Wanted::read(b)?, Option::read(b)?));
            let (s, corpus) = read(b).ok_or_else(unread)?;
            let corpus = Filters(corpus.map(|f| vec![f]));
            let _ready = corpus.ready(c, false)?;
            let corpus = corpus.parse()?;
            c.parts[0].read().counts(&s.search(), corpus.as_ref().map(|f| &f[0]))?.put(out);
        }
        BEST => {
            let read =
                |b: &mut &[u8]| Some((Wanted::read(b)?, Asked::read(b)?, Counts::read(b)?, usize::read(b)?));
            let (s, scope, counts, take) = read(b).ok_or_else(unread)?;
            let nearest = matches!(s.what, Kind::Nearest(_, p) if !p.exact);
            let found = scope.with(c, nearest, |inner, scope, _| {
                let found = inner.best(&s.search(), scope, &counts, take)?;
                Ok(found.into_iter().map(|(s, x)| (inner.id(s), x)).collect::<Vec<_>>())
            })?;
            found.put(out);
        }
        TALLY => {
            let read =
                |b: &mut &[u8]| Some((Wanted::read(b)?, Asked::read(b)?, Counts::read(b)?, f32::read(b)?));
            let (s, scope, counts, own) = read(b).ok_or_else(unread)?;
            scope.with(c, false, |inner, scope, _| inner.tally(&s.search(), scope, &counts, own))?.put(out);
        }
        FORMULA => {
            let read = |b: &mut &[u8]| {
                Some((Value::read(b)?, Value::read(b)?, Asked::read(b)?, Vec::<Given>::read(b)?))
            };
            let (sent, defaults, scope, scores) = read(b).ok_or_else(unread)?;
            let expr = Expr::parse(&sent)?;
            let found = scope.with(c, false, |inner, scope, at| {
                let scores = crate::parts::pick(&scores, at);
                let found = inner.formula((&expr, &sent), &defaults, scope, &scores);
                let found = found.map(|f| f.into_iter().map(|(s, x)| (inner.id(s), x)).collect::<Vec<_>>());
                Ok(found.map_err(|(i, e)| (at[i], e)))
            })?;
            found.put(out);
        }
        VECTORS => {
            let (ids, name) = <(Vec<PointId>, String)>::read(b).ok_or_else(unread)?;
            each(c, &ids, |inner, slots| Part::vectors(inner, slots, &name)).put(out);
        }
        VALUES => {
            let (ids, path) = <(Vec<PointId>, String)>::read(b).ok_or_else(unread)?;
            let found =
                each(c, &ids, |inner, slots| inner.values(slots, &path).into_iter().map(Some).collect());
            found.into_iter().map(Option::unwrap_or_default).collect::<Vec<Vec<Value>>>().put(out);
        }
        POINTS => {
            let read = |b: &mut &[u8]| Some((Vec::read(b)?, Shape::read(b)?));
            let (ids, shape) = read(b).ok_or_else(unread)?;
            each(c, &ids, |inner, slots| inner.points(slots, &shape)).put(out);
        }
        FACET => {
            let read = |b: &mut &[u8]| Some((String::read(b)?, Option::read(b)?));
            let (path, filter) = read(b).ok_or_else(unread)?;
            let filter = Filters(filter.map(|f| vec![f]));
            let _ready = filter.ready(c, false)?;
            let filter = filter.parse()?;
            let found = c.held().facet(&path, filter.as_ref().map(|f| &f[0]));
            found.into_iter().map(|(text, (v, n))| (text, v, n)).collect::<Vec<_>>().put(out);
        }
        FAILED => {
            let read = |b: &mut &[u8]| {
                Some((PointId::read(b)?, Filters::read(b)?, Vec::<(Value, String)>::read(b)?))
            };
            let (id, filters, sent) = read(b).ok_or_else(unread)?;
            let sent: Vec<Sent> = sent.iter().map(|(v, at)| (v, at.clone())).collect();
            let scope = Asked { filters, without: none, among: Some(vec![id]) };
            let found = scope.with(c, false, |inner, scope, _| match scope.among {
                Some([slot]) => Part::failed(inner, *slot, scope.filters.unwrap_or(&[]), &sent),
                _ => Err(Fault::no_point(id)),
            })?;
            found.put(out);
        }
        ROWS => {
            let (after, most) = <(Option<PointId>, usize)>::read(b).ok_or_else(unread)?;
            let inner = c.parts[0].read();
            // Whoever reads a damaged vector panics. The front has to know why there is no answer.
            let found = catch_unwind(AssertUnwindSafe(|| page(&inner, after, most)));
            let found = found.map_err(|e| match e.downcast::<String>() {
                Ok(why) => ApiError::Outside(*why),
                Err(e) => resume_unwind(e),
            })?;
            found.put(out);
        }
        _ => return Err(unread()),
    }
    Ok(c.parts[0].read().slots())
}

fn ids(inner: &Inner, slots: &[u32]) -> Vec<PointId> {
    slots.iter().map(|s| inner.id(*s)).collect()
}

/// Asks about points of which some may be gone meanwhile.
fn each<T>(
    c: &Collection,
    ids: &[PointId],
    f: impl FnOnce(&Inner, &[u32]) -> Vec<Option<T>>,
) -> Vec<Option<T>> {
    let inner = c.parts[0].read();
    let slots: Vec<Option<u32>> = ids.iter().map(|id| inner.slot(*id)).collect();
    let mut found = f(&inner, &slots.iter().copied().flatten().collect::<Vec<_>>()).into_iter();
    slots.iter().map(|s| s.and_then(|_| found.next().flatten())).collect()
}

/// A search that came with a question.
struct Wanted {
    using: String,
    what: Kind,
}

enum Kind {
    Nearest(Vector, SearchParams),
    Examples(Vec<Vector>, Blend),
    Text(String, f32, f32),
}

impl Wanted {
    fn search(&self) -> Search<'_> {
        let what = match &self.what {
            Kind::Nearest(v, p) => What::Nearest(v, *p),
            Kind::Examples(all, blend) => What::Examples(all, blend),
            Kind::Text(words, k, b) => What::Text { words, k: *k, b: *b },
        };
        Search { using: &self.using, what }
    }

    fn read(b: &mut &[u8]) -> Option<Wanted> {
        let using = String::read(b)?;
        let what = match u8::read(b)? {
            0 => {
                let v = Vector::read(b)?;
                let (idf, exact, complete, raw_codes) = <(bool, bool, bool, bool)>::read(b)?;
                let (slots, ef, oversampling) = <(usize, Option<usize>, Option<f64>)>::read(b)?;
                Kind::Nearest(v, SearchParams { idf, slots, exact, complete, ef, raw_codes, oversampling })
            }
            1 => Kind::Examples(Vec::read(b)?, Blend::read(b)?),
            2 => {
                let (words, k, b) = Wire::read(b)?;
                Kind::Text(words, k, b)
            }
            _ => return None,
        };
        Some(Wanted { using, what })
    }
}

impl Wire for Point {
    fn put(&self, out: &mut Vec<u8>) {
        self.id.put(out);
        self.payload.put(out);
        self.vectors.put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Point> {
        Some(Point { id: Wire::read(b)?, payload: Wire::read(b)?, vectors: Wire::read(b)? })
    }
}

fn put_search(s: &Search, out: &mut Vec<u8>) {
    put_text(s.using, out);
    match s.what {
        What::Nearest(v, p) => {
            out.push(0);
            v.put(out);
            (p.idf, p.exact, p.complete, p.raw_codes).put(out);
            (p.slots, p.ef, p.oversampling).put(out);
        }
        What::Examples(all, blend) => {
            out.push(1);
            put_all(all, out);
            blend.put(out);
        }
        What::Text { words, k, b } => {
            out.push(2);
            put_text(words, out);
            (k, b).put(out);
        }
    }
}

impl Wire for Blend {
    fn put(&self, out: &mut Vec<u8>) {
        let (kind, n) = match self {
            Blend::First => (0u8, 0),
            Blend::Best(n) => (1, *n),
            Blend::Sum(n) => (2, *n),
            Blend::Discover => (3, 0),
            Blend::Context => (4, 0),
            Blend::Feedback(..) => (5, 0),
        };
        (kind, n).put(out);
        if let Blend::Feedback(a, pairs) = self {
            a.put(out);
            pairs.put(out);
        }
    }
    fn read(b: &mut &[u8]) -> Option<Blend> {
        let (kind, n) = <(u8, usize)>::read(b)?;
        Some(match kind {
            0 => Blend::First,
            1 => Blend::Best(n),
            2 => Blend::Sum(n),
            3 => Blend::Discover,
            4 => Blend::Context,
            5 => Blend::Feedback(f32::read(b)?, Vec::read(b)?),
            _ => return None,
        })
    }
}

impl Wire for Counts {
    fn put(&self, out: &mut Vec<u8>) {
        (self.points, self.length).put(out);
        self.having.put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Counts> {
        let (points, length, having) = Wire::read(b)?;
        Some(Counts { points, length, having })
    }
}

impl Wire for Tally {
    fn put(&self, out: &mut Vec<u8>) {
        (self.better, self.equal, self.compared).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Tally> {
        let (better, equal, compared) = Wire::read(b)?;
        Some(Tally { better, equal, compared })
    }
}

impl Wire for Given {
    fn put(&self, out: &mut Vec<u8>) {
        (self.candidate, self.branch, self.score).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<Given> {
        let (candidate, branch, score) = Wire::read(b)?;
        Some(Given { candidate, branch, score })
    }
}

impl Wire for State {
    fn put(&self, out: &mut Vec<u8>) {
        (self.slots, self.indexed, self.payloads_failed).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<State> {
        let (slots, indexed, payloads_failed) = Wire::read(b)?;
        Some(State { slots, indexed, payloads_failed })
    }
}

impl<T: Wire, E: Wire> Wire for Result<T, E> {
    fn put(&self, out: &mut Vec<u8>) {
        self.is_ok().put(out);
        match self {
            Ok(x) => x.put(out),
            Err(e) => e.put(out),
        }
    }
    fn read(b: &mut &[u8]) -> Option<Self> {
        Some(if bool::read(b)? { Ok(T::read(b)?) } else { Err(E::read(b)?) })
    }
}

impl Wire for ApiError {
    fn put(&self, out: &mut Vec<u8>) {
        let (kind, text): (u8, String) = match self {
            ApiError::BadRequest(m) => (0, m.clone()),
            ApiError::NotFound(m) => (1, m.clone()),
            ApiError::Conflict(m) => (2, m.clone()),
            ApiError::Unauthorized(m) => (3, m.clone()),
            ApiError::Forbidden(m) => (4, m.clone()),
            ApiError::Query(f) => {
                out.push(5);
                put_text(f.code, out);
                f.message.put(out);
                return f.point.put(out);
            }
            ApiError::Standby => (6, String::new()),
            ApiError::Storage(Error::Full(free)) => {
                out.push(7);
                return free.put(out);
            }
            ApiError::Storage(Error::Memory(used, limit)) => {
                out.push(8);
                return (*used, *limit).put(out);
            }
            ApiError::Storage(e) => (9, e.to_string()),
            ApiError::Outside(m) => (9, m.clone()),
            ApiError::Busy(m) => (10, m.clone()),
            ApiError::Late(m) => (11, m.clone()),
        };
        (kind, text).put(out);
    }
    fn read(b: &mut &[u8]) -> Option<ApiError> {
        Some(match u8::read(b)? {
            0 => ApiError::BadRequest(Wire::read(b)?),
            1 => ApiError::NotFound(Wire::read(b)?),
            2 => ApiError::Conflict(Wire::read(b)?),
            3 => ApiError::Unauthorized(Wire::read(b)?),
            4 => ApiError::Forbidden(Wire::read(b)?),
            5 => {
                let (code, message, point) = <(String, String, _)>::read(b)?;
                let known = ["point_not_found", "not_found"].into_iter().find(|c| *c == code);
                ApiError::Query(Fault { code: known.unwrap_or("bad_request"), message, point })
            }
            6 => {
                String::read(b)?;
                ApiError::Standby
            }
            7 => ApiError::Storage(Error::Full(u64::read(b)?)),
            8 => {
                let (used, limit) = Wire::read(b)?;
                ApiError::Storage(Error::Memory(used, limit))
            }
            9 => ApiError::Outside(Wire::read(b)?),
            10 => ApiError::Busy(Wire::read(b)?),
            11 => ApiError::Late(Wire::read(b)?),
            _ => return None,
        })
    }
}
