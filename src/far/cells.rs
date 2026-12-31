//! The other cells: sending questions and changes to them, and asking again where that is right.
use super::*;

/// Whether this thread carries out a request and may wait for other cells. The threads that
/// receive requests must not.
pub fn waits() -> bool {
    WAITS.get()
}

/// Ends what `strict` has begun.
pub struct Strict(pub(super) ());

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

pub(super) enum Place {
    /// This process.
    Here,
    /// Name and port.
    There(String),
}

/// How the other cells are reached.
pub(super) struct Net {
    pub(super) client: Client<Connector, Body>,
    pub(super) runtime: Handle,
    pub(super) key: Option<String>,
    pub(super) encrypted: bool,
}

/// What a question needs on its way.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Way {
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
    pub(super) fn changes(self) -> bool {
        matches!(self, Way::Change | Way::Slow | Way::Soon(_))
    }
}

/// The longest time for a change of settings in a cell.
pub(super) const LONG: Duration = Duration::from_secs(4 * 3600);

/// A question that got no answer.
pub(super) enum Lost {
    /// It did not arrive.
    Never(String),
    /// It may have arrived.
    Maybe(String),
    /// It was turned away, and would be again.
    Refused(String),
    /// This server is the front, but does not lead any more. Nothing was tried.
    Standby,
}

/// A standby hears of a move at most so much later than the leader.
pub(super) const HEARD: Duration = Duration::from_secs(2);

/// A change is tried again for so long while a cell does not answer.
pub(super) const PATIENCE: Duration = Duration::from_secs(20);

/// All cells, the front first.
pub struct Cells {
    pub(super) db: Weak<Db>,
    pub(super) places: Vec<Place>,
    pub(super) net: Option<Net>,
    /// The last number of `Term`.
    pub(super) lost: AtomicU64,
    /// Collections whose parts are being made.
    pub making: Mutex<HashSet<String>>,
}

impl Cells {
    /// So many cells that are all this process, for tests.
    pub fn here(db: &Arc<Db>, n: usize) -> Arc<Cells> {
        crate::filter::KEEP.store(true, Ordering::Relaxed);
        Cells::new(db, (0..n).map(|_| Place::Here).collect(), None)
    }

    pub(super) fn new(db: &Arc<Db>, places: Vec<Place>, net: Option<Net>) -> Arc<Cells> {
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

    /// How many cells there are, with this one.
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

    pub(super) fn send(&self, cell: usize, question: Vec<u8>, way: Way) -> Result<Vec<u8>, Lost> {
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
    pub(super) fn put_and_send<T: Wire>(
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
    pub(super) fn ask<T: Wire>(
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
    pub(super) fn moved(&self, placed: &Placed, part: usize, cell: usize) -> bool {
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
    pub(super) fn refusal(&self, cell: usize, e: ApiError) -> String {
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
pub(super) fn patience() -> Duration {
    PATIENCE.min(limits::left().unwrap_or(PATIENCE))
}

/// Whether a question that changes nothing can be asked again.
pub(super) fn once_more(lost: Lost, end: Instant) -> ApiResult<()> {
    match lost {
        Lost::Never(_) | Lost::Maybe(_) if Instant::now() < end => Ok(()),
        Lost::Never(m) | Lost::Maybe(m) | Lost::Refused(m) => Err(ApiError::Outside(m)),
        Lost::Standby => Err(ApiError::Standby),
    }
}

impl Net {
    pub(super) async fn ask(
        &self,
        address: &str,
        question: Vec<u8>,
        way: Way,
        time: Duration,
    ) -> Result<Vec<u8>, Lost> {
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
