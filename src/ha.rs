//! Leader and standbys on one shared directory.
//!
//! One thread per process decides the role. A standby follows the leader's log
//! and takes over when the leader stays silent or says that it stops.
use crate::db::Db;
use crate::engine::{owned_by, Engine, Error, Status};
use crate::follow::{Beat, Follower, Takeover};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;
use std::time::{Duration, Instant};

const BEAT: Duration = Duration::from_millis(400);

pub struct Settings {
    /// Where other instances reach this one, REST and gRPC.
    pub address: String,
    pub grpc: String,
    /// Silence after which a standby takes over.
    pub timeout: Duration,
}

/// A place in the log. Names sort in the order the logs were written.
pub type Position = (String, u64);

#[derive(Default, Clone)]
pub struct State {
    pub leading: bool,
    /// All data is loaded.
    pub ready: bool,
    pub leader: Option<Beat>,
    /// The contents include the log up to here.
    pub at: Position,
    /// Newest write that was acknowledged through this instance.
    pub floor: Position,
}

impl State {
    /// Reads can be answered here without hiding a write from its own client.
    pub fn current(&self) -> bool {
        self.ready && self.at >= self.floor
    }
}

pub struct Ha {
    settings: Settings,
    state: Mutex<State>,
    stop: AtomicBool,
    /// The own term as leader, the last one if it is over.
    term: Mutex<Option<Arc<Term>>>,
    /// SHA-256 of the own certificate, empty without TLS.
    pub fingerprint: Mutex<String>,
}

/// One period of leading.
pub struct Term {
    dir: PathBuf,
    token: String,
    status: Arc<Status>,
}

impl Term {
    /// Asks the shared directory whether nobody else leads. Gives the position
    /// of the newest write, also when this instance has just stopped leading.
    pub fn confirm(&self) -> Option<Position> {
        let at = self.status.at();
        owned_by(&self.dir, &self.token).then_some(at)
    }
}

enum Next {
    Lead(Engine),
    Reload,
}

/// Calls `end` if `work` panics.
pub(crate) fn or_else(work: impl FnOnce(), end: impl FnOnce()) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).is_err() {
        end();
    }
}

impl Ha {
    pub fn new(settings: Settings) -> Ha {
        Ha {
            settings,
            state: Mutex::default(),
            stop: AtomicBool::new(false),
            term: Mutex::default(),
            fingerprint: Mutex::default(),
        }
    }

    pub fn state(&self) -> State {
        self.state.lock().clone()
    }

    /// A write up to this position was acknowledged through this instance.
    pub fn raise(&self, at: Position) {
        let mut s = self.state.lock();
        if at > s.floor {
            s.floor = at;
        }
    }

    /// Hands the lead over. The process keeps following and answering.
    pub fn step_down(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    /// Lets it lead again.
    #[cfg(test)]
    pub fn step_up(&self) {
        self.stop.store(false, Ordering::SeqCst);
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    pub(crate) fn run(&self, db: &Arc<Db>, ready: SyncSender<()>) {
        let mut follower = None;
        let mut told = false;
        loop {
            let current = match follower.take() {
                Some(f) => Ok(f),
                None => {
                    self.state.lock().ready = false;
                    self.load(db)
                }
            };
            let next = match current {
                Ok(f) => {
                    {
                        let mut s = self.state.lock();
                        s.at = f.position();
                        s.ready = true;
                    }
                    if !std::mem::replace(&mut told, true) {
                        let _ = ready.send(());
                    }
                    self.follow(db, f)
                }
                Err(Some(e)) => {
                    // Files can vanish while they are read; the next try finds newer ones.
                    eprintln!("standby: {e}; trying again");
                    std::thread::sleep(Duration::from_millis(300));
                    continue;
                }
                // Nobody has used this directory, or its first leader died early.
                Err(None) => match self.first(db) {
                    Ok(engine) => Next::Lead(engine),
                    Err(e) => {
                        eprintln!("cannot lead: {e}; trying again");
                        std::thread::sleep(Duration::from_millis(300));
                        continue;
                    }
                },
            };
            if let Next::Lead(engine) = next {
                follower = self.lead(db, engine, &mut || {
                    if !std::mem::replace(&mut told, true) {
                        let _ = ready.send(());
                    }
                });
            }
        }
    }

    fn first(&self, db: &Arc<Db>) -> Result<Engine, Error> {
        if let Ok(engine) = db.load_as_leader(true) {
            return Ok(engine);
        }
        let end = Instant::now() + self.settings.timeout;
        while Instant::now() < end {
            std::thread::sleep(Duration::from_millis(50));
            if Follower::exists(db.dir())? {
                return Err(Error::Fenced);
            }
        }
        db.load_as_leader(false)
    }

    pub fn term(&self) -> Option<Arc<Term>> {
        self.term.lock().clone()
    }

    fn load(&self, db: &Arc<Db>) -> Result<Follower, Option<Error>> {
        match db.load_as_standby() {
            Ok(Some(f)) => Ok(f),
            Ok(None) => Err(None),
            Err(e) => Err(Some(e)),
        }
    }

    fn follow(&self, db: &Arc<Db>, mut f: Follower) -> Next {
        let mut newest = (0, 0);
        let mut heard = Instant::now();
        loop {
            let round = Instant::now();
            let beat = Beat::read(db.dir()).filter(|b| b.epoch >= newest.0);
            if let Some(b) = &beat {
                if (b.epoch, b.count) != newest {
                    newest = (b.epoch, b.count);
                    heard = Instant::now();
                }
            }
            let released = beat.as_ref().is_some_and(|b| b.released);
            let done = match f.poll(beat.as_ref().map_or(0, |b| b.version)) {
                Ok(batches) => db.absorb(batches),
                Err(e) => Err(e),
            }
            .map_err(|e| eprintln!("standby: {e}; loading again"));
            if done.is_err() {
                return Next::Reload;
            }
            {
                let mut s = self.state.lock();
                s.at = f.position();
                if beat.is_some() {
                    s.leader = beat.filter(|b| !b.released);
                }
            }
            // If reading took long, the storage was slow for the leader as well.
            if round.elapsed() > Duration::from_secs(1) {
                heard = Instant::now();
            }
            if (released || heard.elapsed() > self.settings.timeout) && !self.stopping() {
                self.state.lock().leader = None;
                match f.take_over() {
                    Ok(Takeover::Done(engine, rest)) => {
                        if let Err(e) = db.absorb(rest) {
                            // Dropping the engine gives the lead up again.
                            eprintln!("could not take over: {e}");
                            return Next::Reload;
                        }
                        println!("took over as leader after {:.1?} of silence", heard.elapsed());
                        return Next::Lead(engine);
                    }
                    // Another standby was faster.
                    Ok(Takeover::Lost) => heard = Instant::now(),
                    Err(e) => {
                        eprintln!("could not take over: {e}");
                        std::thread::sleep(Duration::from_millis(500));
                        return Next::Reload;
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(15));
        }
    }

    /// Returns a follower if the lead was handed over on purpose.
    fn lead(&self, db: &Arc<Db>, engine: Engine, ready: &mut dyn FnMut()) -> Option<Follower> {
        let status = engine.status();
        let mut beat = Beat {
            epoch: status.epoch,
            version: status.version(),
            count: 0,
            address: self.settings.address.clone(),
            grpc: self.settings.grpc.clone(),
            fingerprint: self.fingerprint.lock().clone(),
            released: false,
        };
        let engine = Arc::new(engine);
        let send = |b: &Beat| b.write(db.dir()).map_err(|e| eprintln!("beat: {e}"));
        let _ = send(&beat);
        if let Err(e) = db.start_leading(engine.clone()) {
            eprintln!("cannot lead: {e}");
            db.stop_leading();
            return None;
        }
        let term =
            Term { dir: db.dir().to_path_buf(), token: engine.token().to_string(), status: status.clone() };
        *self.term.lock() = Some(Arc::new(term));
        {
            let mut s = self.state.lock();
            s.leading = true;
            s.ready = true;
            // Newer than all own logs, older than those of a later leader.
            s.at = (format!("log-{:020}-~", status.epoch), 0);
            s.leader = Some(beat.clone());
        }
        println!("leading");
        ready();
        let mut last = Instant::now();
        while !self.stopping() && !status.failed() {
            if last.elapsed() >= BEAT || status.version() != beat.version {
                if !engine.is_owner() {
                    break;
                }
                beat.count += 1;
                beat.version = status.version();
                beat.fingerprint = self.fingerprint.lock().clone();
                let _ = send(&beat);
                last = Instant::now();
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        {
            let mut s = self.state.lock();
            s.leading = false;
            s.leader = None;
        }
        db.stop_leading();
        // Writes that are being synced finish first.
        let mut shared = engine;
        let engine = loop {
            match Arc::try_unwrap(shared) {
                Ok(e) => break e,
                Err(e) => shared = e,
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        let follower = engine.release();
        if self.stopping() && follower.is_some() {
            beat.version = status.version();
            beat.count += 1;
            beat.released = true;
            let _ = send(&beat);
            println!("handed over");
            return follower;
        }
        eprintln!("no longer leading");
        None
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_panic_is_not_silent() {
        let ended = std::cell::Cell::new(0);
        super::or_else(|| {}, || ended.set(1));
        assert_eq!(ended.get(), 0);
        super::or_else(|| panic!("on purpose"), || ended.set(2));
        assert_eq!(ended.get(), 2);
    }
}
