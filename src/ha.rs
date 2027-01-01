//! Leader and standbys on one shared directory.
//!
//! One thread per process decides the role. A standby follows the leader's log
//! and takes over when the leader stays silent or says that it stops.
use crate::db::Db;
use crate::engine::{owned_by, Engine, Error, Lead, Status};
use crate::follow::{Beat, Follower, Takeover};
use crate::group::{Group, Turn};
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const BEAT: Duration = Duration::from_millis(400);
/// Before the data is loaded again after an error. Every try can read all of it, also while the
/// leader writes to the same storage, so the pause grows while they fail.
const PAUSE: Duration = Duration::from_millis(300);
const LONGEST_PAUSE: Duration = Duration::from_secs(10);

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
    /// SHA-256 of the own certificate.
    pub fingerprint: Mutex<String>,
    /// The certificate comes from the operator, so nothing is ever sent without encryption.
    pub strict: AtomicBool,
    /// Set if each instance has its own directory.
    group: OnceLock<Arc<Group>>,
}

/// One period of leading.
pub enum Term {
    Shared { dir: PathBuf, token: String, status: Arc<Status> },
    Group(Arc<Turn>),
}

/// Waits before the next try to load, and longer before the one after it.
fn pause(time: &mut Duration) {
    std::thread::sleep(*time);
    *time = LONGEST_PAUSE.min(*time * 2);
}

/// The place in the common log of a group.
fn place(index: u64) -> Position {
    ("group".into(), index)
}

impl Term {
    /// Higher for every later leader. The others know it from `Beat::epoch`.
    pub fn number(&self) -> u64 {
        match self {
            Term::Shared { status, .. } => status.epoch,
            Term::Group(turn) => turn.number().0,
        }
    }

    /// Asks the shared directory or the group whether nobody else leads. Gives the position
    /// of the newest write, also when this instance has just stopped leading.
    pub fn confirm(&self) -> Option<Position> {
        match self {
            Term::Shared { dir, token, status } => {
                let at = status.at();
                owned_by(dir, token).then_some(at)
            }
            Term::Group(turn) => turn.confirm().map(place),
        }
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
    /// An instance that does not lead yet.
    pub fn new(settings: Settings) -> Ha {
        Ha {
            settings,
            state: Mutex::default(),
            stop: AtomicBool::new(false),
            term: Mutex::default(),
            fingerprint: Mutex::default(),
            strict: AtomicBool::new(false),
            group: OnceLock::new(),
        }
    }

    /// Every instance has its own directory, and the group decides who leads.
    pub fn join(&self, group: Arc<Group>) {
        let _ = self.group.set(group);
    }

    /// The group, if every instance has a volume of its own.
    pub fn group(&self) -> Option<&Arc<Group>> {
        self.group.get()
    }

    /// Who leads, and how far this instance is.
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

    /// Decides about the role as long as the process lives. `ready` hears once all data is loaded.
    pub(crate) fn run(&self, db: &Arc<Db>, ready: SyncSender<()>) {
        if let Some(group) = self.group.get() {
            return self.run_in_group(group, db, ready);
        }
        let mut follower = None;
        let mut told = false;
        let mut time = PAUSE;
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
                    time = PAUSE;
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
                    pause(&mut time);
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

    /// The time of leading that goes on or was the last one.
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
            let done = match f.poll(beat.as_ref().map_or(0, |b| b.version)) {
                Ok(batches) => db.absorb(batches),
                Err(e) => Err(e),
            }
            .map_err(|e| eprintln!("standby: {e}; loading again"));
            if done.is_err() {
                return Next::Reload;
            }
            // If the manifest is newer, another standby has reacted to it already. It has as much time
            // until its first sign of life as a leader has between two of them.
            let released = beat.as_ref().is_some_and(|b| b.released && b.version >= f.version());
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
                    // Another standby was faster. The next round goes on from its manifest.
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
        let (dir, token) = (db.dir().to_path_buf(), engine.token().to_string());
        let term = Term::Shared { dir, token, status: status.clone() };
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

impl Ha {
    /// The same with a directory for each instance. What is final comes into the own engine, and
    /// its log is followed like that of a leader elsewhere.
    fn run_in_group(&self, group: &Arc<Group>, db: &Arc<Db>, ready: SyncSender<()>) {
        let stop = |what: &str, e: &dyn std::fmt::Display| -> ! {
            eprintln!("{what}: {e}; stopping");
            std::process::exit(5);
        };
        let engine = match db.load_as_leader(false) {
            Ok(e) => Arc::new(e),
            Err(e) => {
                eprintln!("cannot open {}: {e}", db.dir().display());
                std::process::exit(3);
            }
        };
        let status = engine.status();
        let _ = db.member.set(status.clone());
        // Before the group writes into it.
        let mut follower = Follower::beside(db.dir(), &status).ok();
        let at = db.at.lock().clone();
        if let Err(e) = group.start(engine.clone(), at) {
            stop("the group cannot start", &e);
        }
        // The addresses answer from now on; others need them to begin the group.
        let _ = ready.send(());
        db.clean_files();
        let (mut seen, mut tidied) = (0, Instant::now());
        let mut time = PAUSE;
        loop {
            let mut f = match follower.take().map_or_else(|| self.load(db), Ok) {
                Ok(f) => f,
                Err(e) => {
                    self.state.lock().ready = false;
                    eprintln!("loading: {}; trying again", e.map_or("no data".into(), |e| e.to_string()));
                    // The others would wait for ever: they hear from it, but it cannot begin.
                    if group.pass_on() {
                        eprintln!("another member is asked to lead");
                    }
                    pause(&mut time);
                    continue;
                }
            };
            time = PAUSE;
            loop {
                if let Some(e) = group.broken() {
                    stop("the group has ended here", &e);
                }
                if status.failed() {
                    stop("the own data cannot be written", &"see above");
                }
                if let Err(e) = f.poll(status.version()).and_then(|batches| db.absorb(batches)) {
                    eprintln!("following: {e}; loading again");
                    self.state.lock().ready = false;
                    break;
                }
                self.tell(group, db);
                // The leader does this for itself when it refuses new data.
                if tidied.elapsed() > Duration::from_secs(60) {
                    tidied = Instant::now();
                    if db.tight().is_some() {
                        let _ = engine.tidy();
                    }
                }
                if !self.stopping() {
                    if let Some(turn) = group.begin() {
                        // Nobody writes now: this member leads and has not begun.
                        let rest = f.poll(status.version()).and_then(|batches| db.absorb(batches));
                        if let Err(e) = rest {
                            eprintln!("following: {e}; loading again");
                            self.state.lock().ready = false;
                            break;
                        }
                        follower = self.lead_group(group, db, &engine, turn);
                        break;
                    }
                }
                group.wait(&mut seen, Duration::from_millis(50));
            }
        }
    }

    /// Notes how far this instance is, and who leads.
    fn tell(&self, group: &Group, db: &Db) {
        let (at, m) = (db.at.lock().index(), group.metrics());
        let mut s = self.state.lock();
        s.at = place(at);
        s.leader = group.leader();
        // With a leader, it is known how much there is. Before that, much may be missing.
        let all = m.filter(|m| m.current_leader.is_some()).and_then(|m| m.cluster_committed);
        s.ready |= all.is_some_and(|all| at >= all.index);
    }

    /// Returns a follower if the lead was handed over on purpose.
    fn lead_group(
        &self,
        group: &Arc<Group>,
        db: &Arc<Db>,
        engine: &Arc<Engine>,
        turn: Arc<Turn>,
    ) -> Option<Follower> {
        engine.follow_group(Some(turn.clone()));
        let began = db.start_leading(engine.clone());
        let status = engine.status();
        if let Err(e) = &began {
            eprintln!("cannot lead: {e}");
        }
        if began.is_ok() {
            *self.term.lock() = Some(Arc::new(Term::Group(turn.clone())));
            {
                let mut s = self.state.lock();
                (s.leading, s.ready) = (true, true);
                s.at = place(u64::MAX);
                s.leader = group.leader();
            }
            println!("leading");
            while !self.stopping() && !status.failed() && engine.is_owner() {
                std::thread::sleep(Duration::from_millis(15));
            }
        }
        {
            let mut s = self.state.lock();
            (s.leading, s.leader) = (false, None);
            s.at = place(0);
        }
        db.stop_leading();
        engine.follow_group(None);
        let planned = began.is_ok() && self.stopping() && !status.failed();
        if !planned {
            turn.end();
        }
        // Changes on their way become visible first. The group and this function have the engine.
        let end = Instant::now() + Duration::from_secs(3);
        while db.changing() > 0 {
            if Instant::now() > end {
                turn.end();
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        if planned && Instant::now() < end {
            // The same before and after: nobody has written meanwhile.
            let at = turn.confirm();
            let follower = Follower::beside(db.dir(), &status).ok();
            let applied = group.applied();
            let same = at.is_some() && turn.confirm() == at && at == applied.id.map(|i| i.index);
            if let (Some(f), true) = (follower, same) {
                self.state.lock().at = place(applied.index());
                *db.at.lock() = applied;
                turn.end();
                group.hand_over();
                println!("handed over");
                return Some(f);
            }
        }
        turn.end();
        if began.is_err() {
            // It would only fail again, and nobody else leads meanwhile.
            group.pass_on();
        }
        self.state.lock().ready = false;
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
