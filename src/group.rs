//! High availability with a volume for each pod. The members agree on one common log by the
//! protocol Raft (openraft). Every member puts what is final into its own engine.
//!
//! A member is a volume, not a pod: its number is made once and never used again. A volume that
//! has lost its contents would have forgotten its votes and what it has acknowledged. With the
//! old number it could help to choose a leader that misses acknowledged writes.
pub mod log;
pub mod net;
pub mod state;

use crate::engine::{read_manifest, Engine, Error, Lead, Op, Pending};
use crate::follow::Beat;
use crate::frame;
use crate::relay::{Connector, UNKNOWN};
use crate::storage::Storage;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use net::{Hello, Links};
use openraft::errors::ClientWriteError;
use openraft::impls::ProgressResponder;
use openraft::vote::RaftLeaderId;
use openraft::{ChangeMembers, Raft, RaftMetrics, ReadPolicy, SnapshotPolicy};
use parking_lot::{Condvar, Mutex};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use state::{At, Machine};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

/// Changes that belong together, as `frame::encode_ops` writes them.
#[derive(Clone, Default, PartialEq)]
pub struct Batch(pub Arc<Vec<u8>>);

impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

impl std::fmt::Display for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} bytes", self.0.len())
    }
}

// The library asks for these. The contents are written beside the rest of an entry, see `log`.
impl Serialize for Batch {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de> Deserialize<'de> for Batch {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Batch, D::Error> {
        Vec::deserialize(d).map(|v| Batch(Arc::new(v)))
    }
}

/// Where a member is reached.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    /// Name of its pod. A pod with a new volume has the same name and another number.
    pub name: String,
    pub address: String,
    pub grpc: String,
}

openraft::declare_raft_types!(
    pub Kind:
        D = Batch,
        R = (),
        Node = Member,
);

pub type Id = openraft::alias::LogIdOf<Kind>;
pub type Vote = openraft::alias::VoteOf<Kind>;
pub type Entry = openraft::alias::EntryOf<Kind>;
pub type Members = openraft::alias::StoredMembershipOf<Kind>;
type Leader = openraft::alias::CommittedLeaderIdOf<Kind>;

/// The common log may have this many old files before they go, or take a tenth of the volume. A
/// member that was away for longer gets everything anew.
const KEEP: u64 = 4;
/// What a member said about itself counts for this time.
const RECENT: Duration = Duration::from_secs(20);

pub struct Settings {
    pub own: Member,
    /// Names of all pods with their port, also the own one. The same list everywhere.
    pub all: Vec<String>,
    /// Signs the messages.
    pub secret: String,
    /// Silence of the leader after which another one is chosen, at the latest.
    pub timeout: Duration,
    /// SHA-256 of the certificate that all pods share, empty without TLS.
    pub fingerprint: String,
    /// SHA-256 of the certificate that this pod made for itself, if it was given none.
    pub made: String,
    /// Watches the own volume.
    pub storage: Arc<Storage>,
}

#[derive(Serialize, Deserialize)]
struct Volume {
    id: u64,
    name: String,
}

pub struct Group {
    pub id: u64,
    own: Member,
    others: Vec<String>,
    /// This pod begins the group if nobody has one.
    first: bool,
    dir: PathBuf,
    timeout: Duration,
    key: hmac::Key,
    client: Client<Connector, axum::body::Body>,
    fingerprint: Arc<std::sync::Mutex<String>>,
    made: String,
    storage: Arc<Storage>,
    runtime: Handle,
    log: log::Log,
    raft: OnceLock<Raft<Kind, Machine>>,
    engine: OnceLock<Arc<Engine>>,
    /// Present addresses. Those in the common log can be old.
    known: Mutex<HashMap<u64, (Hello, Instant)>>,
    /// Held while everything comes from the leader. When there was too little room for it last.
    receiving: tokio::sync::Mutex<Option<Instant>>,
    /// Members that get everything: the last entry in it, and when that ended. They need the
    /// next ones after that.
    copies: Mutex<HashMap<u64, (u64, Option<Instant>)>>,
    joining: tokio::sync::Mutex<()>,
    /// Held as long as this process lives.
    _lock: std::fs::File,
    changes: Mutex<u64>,
    changed: Condvar,
}

/// Random bytes from the system.
pub(crate) fn random<const N: usize>() -> [u8; N] {
    let mut out = [0; N];
    SystemRandom::new().fill(&mut out).expect("the system gives random numbers");
    out
}

/// Name of the pod in `name.service:port`.
fn pod(address: &str) -> &str {
    address.split([':', '.']).next().unwrap_or_default()
}

impl Group {
    /// Prepares the volume. Nothing is sent before `start`.
    pub fn open(dir: &Path, s: Settings, runtime: Handle) -> Result<Arc<Group>, Error> {
        crate::fsio::make_folder(dir)?;
        let own = dir.join("group");
        let file = own.join("member");
        let fail = |m: String| Error::Unfit(m);
        let mine: Vec<&String> = s.all.iter().filter(|a| pod(a) == s.own.name).collect();
        if mine.len() != 1 {
            return Err(fail(format!("the list of the group must name the pod `{}` once", s.own.name)));
        }
        if !file.is_file() {
            if read_manifest(dir, None)?.is_some() {
                return Err(fail(
                    "this volume has data that was not made by a group. Start with empty volumes, and restore a backup or use `grauri copy`"
                        .into(),
                ));
            }
            if own.join("state").exists() {
                return Err(Error::Corrupt("group/member is missing".into()));
            }
            crate::fsio::make_folder(&own)?;
            crate::fsio::sync_dir(dir)?;
            // Not 0, which means that a number is not known.
            let id = u64::from_le_bytes(random()) >> 12 | 1;
            let volume = Volume { id, name: s.own.name.clone() };
            log::replace(&own, "member", &serde_json::to_vec(&volume).expect("it is valid json"))?;
        }
        // The engine notices a second process, but the common log would be damaged before.
        // NFS only locks files that are open for writing.
        let lock = std::fs::OpenOptions::new().read(true).write(true).open(&file)?;
        // An NFS server keeps the lock of a computer that has died for a while.
        let end = Instant::now() + Duration::from_secs(180);
        let mut told = false;
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::Error(e)) => {
                    return Err(Error::Io(format!("the volume cannot be locked: {e}")));
                }
                Err(_) if Instant::now() > end => {
                    return Err(fail("another process uses this volume".into()));
                }
                Err(_) if !std::mem::replace(&mut told, true) => {
                    println!("waiting for another process that uses this volume");
                }
                Err(_) => std::thread::sleep(Duration::from_millis(100)),
            }
        }
        let volume: Volume = serde_json::from_slice(&std::fs::read(&file)?)
            .map_err(|_| Error::Corrupt("group/member".into()))?;
        if volume.name != s.own.name {
            return Err(fail(format!("this volume belongs to the pod `{}`", volume.name)));
        }
        let fingerprint = Arc::new(std::sync::Mutex::new(s.fingerprint));
        let mut builder = Client::builder(TokioExecutor::new());
        builder.pool_idle_timeout(Duration::from_secs(20));
        let client = builder.build(Connector { expected: fingerprint.clone(), grpc: false });
        Ok(Arc::new(Group {
            id: volume.id,
            first: s.all.first().is_some_and(|a| pod(a) == s.own.name),
            others: s.all.iter().filter(|a| pod(a) != s.own.name).cloned().collect(),
            own: s.own,
            dir: dir.to_path_buf(),
            timeout: s.timeout,
            key: net::key_of(&s.secret),
            client,
            fingerprint,
            made: s.made,
            storage: s.storage,
            runtime,
            log: log::Log::open(&own)?,
            raft: OnceLock::new(),
            engine: OnceLock::new(),
            known: Mutex::default(),
            receiving: tokio::sync::Mutex::default(),
            copies: Mutex::default(),
            joining: tokio::sync::Mutex::default(),
            _lock: lock,
            changes: Mutex::new(0),
            changed: Condvar::new(),
        }))
    }

    /// Takes part from now on. `at` is how far the engine is. To be called once, from a thread
    /// that may wait.
    pub(crate) fn start(self: &Arc<Self>, engine: Arc<Engine>, at: At) -> Result<(), Error> {
        engine.follow_group(None);
        let _ = self.engine.set(engine.clone());
        let most = self.timeout.as_millis() as u64;
        let config = openraft::Config {
            cluster_name: "grauri".into(),
            election_timeout_min: most / 2,
            election_timeout_max: most,
            heartbeat_interval: (most / 10).clamp(50, 500),
            // As long as it takes. Whoever stands still is noticed on the way.
            install_snapshot_timeout: 6 * 3600 * 1000,
            // The bytes that go together are limited where they are read.
            max_payload_entries: 1024,
            snapshot_policy: SnapshotPolicy::Never,
            // Otherwise every look at the contents would remove all entries before it, also those
            // that others need next. Only `tidy` removes any.
            max_in_snapshot_log_to_keep: u64::MAX,
            enable_pre_vote: Some(true),
            ..Default::default()
        };
        let config = config.validate().map_err(|e| Error::Io(format!("settings of the group: {e}")))?;
        let weak = Arc::downgrade(self);
        let told = Arc::new(move || {
            if let Some(g) = weak.upgrade() {
                *g.changes.lock() += 1;
                g.changed.notify_all();
            }
        });
        let machine = Machine::new(engine, self.dir.clone(), at, told);
        let raft = Raft::new(self.id, Arc::new(config), Links(self.clone()), self.log.clone(), machine);
        let raft = self.runtime.block_on(raft).map_err(|e| Error::Io(format!("the group: {e}")))?;
        let _ = self.raft.set(raft);
        self.runtime.spawn(self.clone().meet());
        self.runtime.spawn(self.clone().tidy());
        Ok(())
    }

    fn raft(&self) -> &Raft<Kind, Machine> {
        self.raft.get().expect("the group was started")
    }

    /// What the library says about the state of the group.
    pub fn metrics(&self) -> Option<RaftMetrics<Kind>> {
        use openraft::async_runtime::WatchReceiver;
        Some(self.raft.get()?.metrics().borrow_watched().clone())
    }

    /// The pods see a new certificate one after the other. Until all have it, the last one counts
    /// as well.
    pub fn renew_certificate(&self, new: &str) {
        let mut own = self.fingerprint.lock().unwrap();
        let last = own.split(',').next().unwrap_or_default().to_string();
        if last != new {
            *own = format!("{new},{last}");
        }
    }

    /// Waits until the engine has changed since `seen`, or for the time.
    pub fn wait(&self, seen: &mut u64, time: Duration) {
        let mut now = self.changes.lock();
        if *now == *seen {
            self.changed.wait_for(&mut now, time);
        }
        *seen = *now;
    }

    /// The leader as this member knows it.
    pub fn leader(&self) -> Option<Beat> {
        let m = self.metrics()?;
        let id = m.current_leader?;
        let member = match id == self.id {
            true => self.own.clone(),
            false => self.where_is(id).or_else(|| m.membership_config.get_node(&id).cloned())?,
        };
        // The one that all share, and the one that the leader names in its signed messages.
        let shared = self.fingerprint.lock().unwrap().clone();
        // Without a message so far, its address is from the log and may belong to somebody else by now.
        let named = self.known.lock().get(&id).map(|(h, _)| h.fingerprint.clone());
        let named = named.unwrap_or_else(|| UNKNOWN.into());
        let both = [shared, named].into_iter().filter(|f| !f.is_empty()).collect::<Vec<_>>();
        let fingerprint = both.join(",");
        let (address, grpc) = (member.address, member.grpc);
        Some(Beat { epoch: m.current_term, address, grpc, fingerprint, ..Beat::default() })
    }

    /// The address of a member, if it said one.
    pub fn where_is(&self, id: u64) -> Option<Member> {
        self.known.lock().get(&id).map(|(h, _)| h.member.clone())
    }

    /// Free bytes of another member that has too few for new data.
    pub fn short_of_room(&self) -> Option<u64> {
        let known = self.known.lock();
        known.values().filter(|(_, at)| at.elapsed() < RECENT).filter_map(|(h, _)| h.short).min()
    }

    fn hello(&self) -> Hello {
        let m = self.metrics();
        let leader = m.as_ref().and_then(|m| m.current_leader);
        let voters = m.filter(|_| leader.is_some()).map(|m| m.membership_config.voter_ids().collect());
        // Never from the volume itself, which may not answer.
        let room = self.storage.room();
        let short = room.filter(|(free, all)| *free < crate::fsio::reserve(*all)).map(|r| r.0);
        Hello {
            id: self.id,
            member: self.own.clone(),
            fresh: self.log.is_fresh(),
            leader,
            voters: voters.unwrap_or_default(),
            short,
            fingerprint: match self.made.is_empty() {
                true => self.fingerprint.lock().unwrap().clone(),
                false => self.made.clone(),
            },
            hangs: self.storage.hangs(),
        }
    }

    /// `answered`: it answered a question of this pod just now. Another message may be an old one that
    /// somebody recorded, so it cannot say by itself that a member has no certificate.
    fn met(&self, other: &Hello, answered: bool) {
        let (mut known, mut other) = (self.known.lock(), other.clone());
        if other.fingerprint.is_empty() && !answered {
            let said = |h: &Hello| h.fingerprint.is_empty() && h.member.address == other.member.address;
            if !known.get(&other.id).is_some_and(|(h, _)| said(h)) {
                other.fingerprint = UNKNOWN.into();
            }
        }
        known.insert(other.id, (other, Instant::now()));
    }

    async fn greet(&self) -> Vec<Hello> {
        let me = self.hello();
        let time = Duration::from_secs(2);
        let ask = async |a: &String| {
            let hello = self.ask::<_, Hello>("hello", 0, a, &me, time).await.ok()?;
            self.met(&hello, true);
            Some(hello)
        };
        futures_util::future::join_all(self.others.iter().map(ask)).await.into_iter().flatten().collect()
    }

    /// Tells the others the own address, and becomes a member if this volume is none.
    async fn meet(self: Arc<Self>) {
        let mut told = Instant::now();
        loop {
            let all = self.greet().await;
            self.storage.compare(all.iter().any(|h| !h.hangs));
            if self.storage.is_behind() {
                // It would go on leading from memory, and nothing could be stored any more.
                if let Some(best) = self.successor() {
                    println!("the volume does not answer; another member is asked to lead");
                    let _ = self.raft().trigger().transfer_leader(best).await;
                }
            }
            let fresh = self.log.is_fresh();
            // Also a volume that got everything, but whose leader died before it could vote, and
            // one that comes back after another one has taken its place.
            let without = all.iter().find(|h| h.leader.is_some() && !h.voters.contains(&self.id));
            if !fresh && without.is_none() {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            if let Some(old) = without.or_else(|| all.iter().find(|h| !h.fresh)) {
                // There is a group already, so this volume is a new member of it.
                let leader = old.leader.filter(|id| *id != self.id);
                let leader = leader.and_then(|id| self.where_is(id).map(|m| (id, m.address)));
                if let Some((id, address)) = leader {
                    println!("asking the leader at {address} to be let in");
                    // Not for ever, because the leader may stand still. The next question goes on
                    // where this one ended.
                    let time = Duration::from_secs(60);
                    if let Err(e) = self.ask::<_, bool>("join", id, &address, &self.hello(), time).await {
                        eprintln!("not let in: {e}; trying again");
                    }
                }
            } else if all.len() == self.others.len() && self.first {
                // Everybody has answered, and nobody has ever belonged to a group.
                let mut members: BTreeMap<u64, Member> = all.into_iter().map(|h| (h.id, h.member)).collect();
                members.insert(self.id, self.own.clone());
                if members.len() == self.others.len() + 1 {
                    println!("beginning a group of {}", members.len());
                    if let Err(e) = self.raft().initialize(members).await {
                        eprintln!("the group cannot begin: {e}");
                    }
                }
            } else if told.elapsed() > Duration::from_secs(30) {
                told = Instant::now();
                println!("waiting for the group: {} of {} others answer", all.len(), self.others.len());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// A change of the voters can have two steps. If the leader dies between them, both the old
    /// and the new voters count, also a volume that is lost, and the next failure would stop all
    /// writes. The library leaves the second step to whoever leads then. Only for those who hold
    /// `joining`.
    async fn finish_change(&self) -> Result<(), String> {
        let Some(m) = self.metrics().filter(|m| m.current_leader == Some(self.id)) else { return Ok(()) };
        let configs = m.membership_config.membership().get_joint_config();
        let Some(new) = configs.last().filter(|_| configs.len() > 1) else { return Ok(()) };
        println!("finishing a change of the members that was interrupted");
        self.raft().change_membership(new.clone(), false).await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Makes a volume a member, in the place of the last one of the same pod. It votes only once
    /// it has everything.
    async fn let_in(&self, other: Hello) -> Result<(), String> {
        let _one = self.joining.lock().await;
        let raft = self.raft();
        let text = |e: &dyn std::fmt::Display| e.to_string();
        self.finish_change().await?;
        let m = self.metrics().ok_or("this member is just starting")?;
        if m.current_leader != Some(self.id) {
            return Err("another member leads".into());
        }
        let config = m.membership_config.membership();
        let mut voters: BTreeSet<u64> = config.voter_ids().collect();
        if voters.contains(&other.id) {
            return Ok(());
        }
        println!("letting in the volume of {}", other.member.name);
        let old: BTreeSet<u64> = config
            .nodes()
            .filter(|(id, m)| m.name == other.member.name && **id != other.id)
            .map(|(id, _)| *id)
            .collect();
        let add = raft.add_learner(other.id, other.member.clone(), true);
        add.await.map_err(|e| text(&e))?;
        voters.retain(|id| !old.contains(id));
        voters.insert(other.id);
        raft.change_membership(voters, false).await.map_err(|e| text(&e))?;
        // Volumes that asked before and are gone again.
        let config = self.metrics().map(|m| m.membership_config.clone());
        let left: BTreeSet<u64> = config.iter().flat_map(|c| c.nodes()).map(|(id, _)| *id).collect();
        let left: BTreeSet<u64> = left.intersection(&old).copied().collect();
        if !left.is_empty() {
            raft.change_membership(ChangeMembers::RemoveNodes(left), false).await.map_err(|e| text(&e))?;
        }
        println!("the volume of {} is a member now", other.member.name);
        Ok(())
    }

    /// Takes the vote of pods that are not in the list any more. Otherwise they would count as
    /// pods that have failed.
    async fn dismiss(&self) {
        // Whoever is let in takes a while. What is read here must not be older than that.
        let Ok(_one) = self.joining.try_lock() else { return };
        if let Err(e) = self.finish_change().await {
            eprintln!("the change of the members is not finished: {e}; trying again");
            return;
        }
        let Some(m) = self.metrics().filter(|m| m.current_leader == Some(self.id)) else { return };
        let config = m.membership_config.membership();
        let listed = |name: &str| name == self.own.name || self.others.iter().any(|a| pod(a) == name);
        let voters: BTreeSet<u64> = config.voter_ids().collect();
        let gone = config.nodes().filter(|(id, m)| voters.contains(id) && !listed(&m.name));
        // One after the other, so that a wrong list does less harm.
        let Some((id, member)) = gone.map(|(id, m)| (*id, m.name.clone())).next() else { return };
        println!("{member} is not in the list of the group and leaves it");
        let rest: BTreeSet<u64> = voters.into_iter().filter(|v| *v != id).collect();
        if let Err(e) = self.raft().change_membership(rest, false).await {
            eprintln!("{member} cannot leave: {e}");
        }
    }

    /// Removes old files of the common log once the engine has what is in them.
    async fn tidy(self: Arc<Self>) {
        let (mut asked, mut rounds) = (0, 0);
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            self.dismiss().await;
            // The library removes them once nobody is behind them any more. A later number would
            // only make it wait longer, for a member that is always a little behind for ever.
            if self.metrics().and_then(|m| m.purged).map_or(0, |i| i.index) < asked && rounds < 20 {
                rounds += 1;
                let _ = self.raft().trigger().purge_log(asked).await;
                continue;
            }
            // Not from the volume itself: if it does not answer, nothing would be served any more.
            let (free, all) = self.storage.room().unwrap_or((u64::MAX, u64::MAX));
            let most = (KEEP * log::file_size()).min(all / 10);
            // Half of them stay, for members that are a little behind.
            let (size, Some(last)) = self.log.old(most / 2) else { continue };
            let applied = self.metrics().and_then(|m| m.last_applied).map_or(0, |i| i.index);
            if size <= most || applied < last {
                continue;
            }
            // Whoever gets everything would have to begin again without the entries that follow.
            let needed = {
                let mut copies = self.copies.lock();
                copies.retain(|_, (_, end)| end.is_none_or(|at| at.elapsed() < RECENT));
                copies.values().any(|(at, _)| *at < last)
            };
            if needed && free > 2 * crate::fsio::reserve(all) {
                continue;
            }
            // The library only lets go of what it has seen in contents of this member.
            let raft = self.raft();
            if raft.trigger().snapshot().await.is_ok() {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let _ = raft.trigger().purge_log(last).await;
                (asked, rounds) = (last, 0);
            }
        }
    }

    /// Asks the others whether this member leads. Then its engine has everything that can ever
    /// become final of what is in the common log now, and it may begin.
    pub(crate) fn begin(self: &Arc<Self>) -> Option<Arc<Turn>> {
        if self.metrics()?.current_leader != Some(self.id) {
            return None;
        }
        let leader = self.newest()?.0;
        // If it led before and nobody else did meanwhile, changes of that time can still be on
        // their way, and nobody would tell the memory about them. An empty change comes after all
        // of them.
        let nothing = Batch(Arc::new(frame::encode_ops(&[]).ok()?));
        let (tx, rx) = ProgressResponder::complete_only();
        let last = self.raft().write(nothing).with_leader(leader).responder(tx);
        let done = async {
            // This only puts it into the queue. The other end hears once the engine has it.
            last.await.ok()?;
            tokio::time::timeout(self.timeout, rx).await.ok()?.ok()?.ok()
        };
        self.runtime.block_on(done)?;
        let turn =
            Turn { group: self.clone(), leader, over: AtomicBool::new(false), asked: Mutex::default() };
        Some(Arc::new(turn))
    }

    /// The leadership of this member and the last entry, once a majority has confirmed both and
    /// the engine has it.
    fn newest(&self) -> Option<(Leader, u64)> {
        let ask = self.raft().ensure_linearizable(ReadPolicy::ReadIndex);
        let done = self.runtime.block_on(async { tokio::time::timeout(self.timeout, ask).await });
        let read = done.ok()?.ok()?;
        Some((*read.committed_leader_id(), read.index()))
    }

    /// Lets the best of the others lead.
    pub(crate) fn hand_over(&self) {
        if let Some(best) = self.successor() {
            let _ = self.runtime.block_on(self.raft().trigger().transfer_leader(best));
        }
    }

    /// The best of the others to lead. None if this member does not lead.
    fn successor(&self) -> Option<u64> {
        let m = self.metrics()?;
        let voters: BTreeSet<u64> = m.membership_config.voter_ids().filter(|id| *id != self.id).collect();
        // One whose volume does not answer would be no better.
        let known = self.known.lock();
        let hangs = |id: &u64| known.get(id).is_some_and(|(h, _)| h.hangs);
        let all = m.replication.iter().flatten().filter(|(id, _)| voters.contains(id) && !hangs(id));
        all.max_by_key(|(_, at)| **at).map(|(best, _)| *best)
    }

    /// Gives the lead away if this member has it. Says whether it had.
    pub(crate) fn pass_on(&self) -> bool {
        let leads = self.metrics().is_some_and(|m| m.current_leader == Some(self.id));
        if leads {
            self.hand_over();
        }
        leads
    }

    /// How far the engine is.
    pub(crate) fn applied(&self) -> At {
        At { id: self.metrics().and_then(|m| m.last_applied), ..At::default() }
    }

    /// Why the library has ended, if it has.
    pub fn broken(&self) -> Option<String> {
        self.metrics()?.running_state.err().map(|e| e.to_string())
    }
}

/// One time of leading. Changes are only accepted while it lasts: if this member loses the lead
/// and gets it back, others may have written in between, which the memory does not have.
pub struct Turn {
    group: Arc<Group>,
    leader: Leader,
    /// Nobody waits for changes any longer that may still become final.
    over: AtomicBool,
    /// When the last question to the others began, and the last entry if the answer was yes.
    asked: Mutex<Option<(Instant, Option<u64>)>>,
}

impl Turn {
    /// Nobody waits any longer for changes of this time.
    pub(crate) fn end(&self) {
        self.over.store(true, Ordering::SeqCst);
    }

    /// Asks the others whether this member still leads. Gives the last entry. Whoever comes
    /// while others ask shares the next question.
    pub fn confirm(&self) -> Option<u64> {
        let came = Instant::now();
        let mut asked = self.asked.lock();
        let applied = || self.group.metrics().and_then(|m| m.last_applied).map(|i| i.index);
        let over = || self.over.load(Ordering::SeqCst);
        if over() {
            return None;
        }
        if let Some((_, last)) = asked.filter(|(at, _)| *at >= came) {
            // Not what the metrics say: they can be older than the write that the caller has just made.
            return last;
        }
        let begin = Instant::now();
        let found = self.group.newest().filter(|(leader, _)| *leader == self.leader && !over());
        let last = found.and_then(|(_, last)| Some(last.max(applied()?)));
        *asked = Some((begin, last));
        last
    }
}

impl Lead for Turn {
    fn number(&self) -> (u64, u64) {
        (self.leader.term, self.group.id)
    }

    fn propose(self: Arc<Self>, ops: Vec<Op>) -> Result<Pending, Error> {
        let batch = Batch(Arc::new(frame::encode_ops(&ops)?));
        let (tx, mut rx) = ProgressResponder::complete_only();
        let ended = |e: &dyn std::fmt::Display| format!("the group ended: {e}");
        let write = self.group.raft().write(batch).with_leader(self.leader).responder(tx);
        // In the order of the calls: this only puts it into the queue.
        self.group.runtime.block_on(async { write.await }).map_err(|e| Error::Stopped(ended(&e)))?;
        // Whether it may be sent again if its end is unknown is for the caller to say.
        Ok(Pending::Group(Box::new(move || loop {
            let step = Duration::from_millis(200);
            let done = self.group.runtime.block_on(async { tokio::time::timeout(step, &mut rx).await });
            return match done {
                Ok(Ok(Ok(_))) => Ok(()),
                Ok(Ok(Err(ClientWriteError::LogEntryDiscarded(_)))) => {
                    Err(Error::Io("another member leads; it is unknown whether this was stored".into()))
                }
                Ok(Ok(Err(_))) => Err(Error::Fenced),
                Ok(Err(e)) => Err(Error::Io(ended(&e))),
                Err(_) if self.over.load(Ordering::SeqCst) => {
                    Err(Error::Io("the lead was lost; it is unknown whether this was stored".into()))
                }
                Err(_) => continue,
            };
        })))
    }

    fn leads(&self) -> bool {
        use openraft::async_runtime::Instant as _;
        let Some(m) = self.group.metrics() else { return false };
        let heard = m.last_quorum_acked.is_some_and(|at| at.into_inner().elapsed() < self.group.timeout);
        m.current_leader == Some(self.group.id)
            && m.vote.leader_id().to_committed() == self.leader
            && heard
            && !self.over.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    /// A standby answers by itself once it has everything up to this position. If it were too low,
    /// the client could see an older value than the one that it has just stored.
    #[test]
    fn the_position_after_a_write_covers_the_write() {
        let d = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let own = Member { name: "a".into(), address: "127.0.0.1:1".into(), grpc: String::new() };
        let settings = Settings {
            own,
            all: vec!["a:1".into()],
            secret: "secret of the test".into(),
            timeout: Duration::from_secs(2),
            fingerprint: String::new(),
            made: String::new(),
            storage: Storage::watch(d.path()),
        };
        let group = Group::open(d.path(), settings, runtime.handle().clone()).unwrap();
        let (engine, at) = state::tests::open(d.path());
        group.start(engine, at).unwrap();
        let end = Instant::now() + Duration::from_secs(30);
        let turn = loop {
            if let Some(turn) = group.begin() {
                break turn;
            }
            assert!(Instant::now() < end, "nobody leads");
            std::thread::sleep(Duration::from_millis(20));
        };
        let first = turn.confirm().unwrap();
        let (stored, low) = (AtomicU64::new(0), AtomicU64::new(0));
        std::thread::scope(|s| {
            for _ in 0..16 {
                s.spawn(|| {
                    for _ in 0..400 {
                        let op = Op::Put(b"x".to_vec(), b"y".to_vec());
                        turn.clone().propose(vec![op]).unwrap().wait().unwrap();
                        // Each of these is an entry of its own, and all of them are final.
                        let least = first + stored.fetch_add(1, Ordering::SeqCst) + 1;
                        if turn.confirm().unwrap() < least {
                            low.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                });
            }
        });
        assert_eq!(low.load(Ordering::SeqCst), 0, "positions that were too low, of 6400");
        turn.end();
    }
}
