//! What the group has agreed on goes into the engine of this member, together with the number of
//! the last entry. So the engine always knows how far it is.
use super::{Entry, Id, Kind, Members};
use crate::engine::{merged, Delta, Engine, Error, Frozen, Incoming, Op};
use crate::frame;
use futures_util::{Stream, StreamExt};
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend, SnapshotMeta};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

/// The entry of the engine that says how far it is.
pub const KEY: &[u8] = b"m/group";
/// Changes that are written into the engine together.
const TOGETHER: usize = 16 << 20;

/// The last entry of the common log that the contents include, and who belongs to the group.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct At {
    pub id: Option<Id>,
    pub members: Members,
}

impl At {
    /// Reads the place as it is stored.
    pub fn read(raw: &[u8]) -> Result<At, Error> {
        serde_json::from_slice(raw).map_err(|_| Error::Corrupt("the place in the common log".into()))
    }

    /// The entry that stores this place together with the changes.
    pub fn write(&self) -> Op {
        Op::Put(KEY.to_vec(), serde_json::to_vec(self).expect("it is valid json"))
    }

    /// The number of the last entry, 0 if there is none.
    pub fn index(&self) -> u64 {
        self.id.map_or(0, |i| i.index)
    }
}

/// Everything up to one moment.
pub enum Contents {
    /// In the segments of this member. They stay as long as this exists.
    Here(Arc<Frozen>, PathBuf),
    /// From another member, complete and synced.
    Came(Incoming),
}

impl Contents {
    /// Hands over every entry in the order of the keys.
    pub fn visit(&self, f: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<(), Error>) -> Result<(), Error> {
        let Contents::Here(frozen, dir) = self else {
            return Err(Error::Io("these contents are only taken over".into()));
        };
        merged(dir, &frozen.segments, &Delta::new(), &mut |k, v| v.map_or(Ok(()), |v| f(k, v)))
    }
}

pub type Snapshot = openraft::alias::SnapshotOf<Kind, Contents>;

pub struct Machine {
    engine: Arc<Engine>,
    dir: PathBuf,
    at: At,
    /// Told after every change of the engine.
    told: Arc<dyn Fn() + Send + Sync>,
}

fn failed(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T, Error> + Send + 'static) -> io::Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(failed)?.map_err(failed)
}

impl Machine {
    /// `told` is called after every change.
    pub fn new(engine: Arc<Engine>, dir: PathBuf, at: At, told: Arc<dyn Fn() + Send + Sync>) -> Machine {
        Machine { engine, dir, at, told }
    }

    /// The present contents. No entry is applied meanwhile, so the number belongs to them.
    async fn freeze(&self) -> io::Result<Snapshot> {
        let (engine, dir) = (self.engine.clone(), self.dir.clone());
        let frozen = blocking(move || engine.freeze()).await?;
        let meta = SnapshotMeta { last_log_id: self.at.id, last_membership: self.at.members.clone() };
        Ok(Snapshot { meta, snapshot: Contents::Here(Arc::new(frozen), dir) })
    }
}

pub struct Builder(Option<io::Result<Snapshot>>);

impl RaftSnapshotBuilder<Kind> for Builder {
    type SnapshotData = Contents;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        self.0.take().unwrap_or_else(|| Err(failed("the contents were taken already")))
    }
}

impl RaftStateMachine<Kind> for Machine {
    type SnapshotData = Contents;
    type SnapshotBuilder = Builder;

    async fn applied_state(&mut self) -> io::Result<(Option<Id>, Members)> {
        Ok((self.at.id, self.at.members.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = Result<EntryResponder<Kind>, io::Error>> + Unpin + OptionalSend,
    {
        let mut more = true;
        while more {
            let (mut ops, mut waiting, mut size) = (Vec::new(), Vec::new(), 0);
            let mut at = self.at.clone();
            while size < TOGETHER {
                let Some(next) = entries.next().await else {
                    more = false;
                    break;
                };
                let (entry, answer): (Entry, _) = next?;
                at.id = Some(entry.log_id);
                match entry.payload {
                    EntryPayload::Blank => {}
                    EntryPayload::Membership(m) => at.members = Members::new(at.id, m),
                    EntryPayload::Normal(b) => {
                        size += b.0.len();
                        let own = frame::decode_ops(&b.0);
                        ops.extend(own.ok_or_else(|| failed("an entry of the common log is damaged"))?);
                    }
                }
                waiting.extend(answer);
            }
            if at == self.at {
                continue;
            }
            // In the same batch, so that both are there after a crash or none.
            ops.push(at.write());
            let engine = self.engine.clone();
            blocking(move || engine.write_final(ops)).await?;
            let half = at.members != self.at.members && at.members.get_joint_config().len() > 1;
            self.at = at;
            (self.told)();
            if half {
                crate::fsio::crash_point("group-half-changed");
            }
            waiting.into_iter().for_each(|w| w.send(()));
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Builder {
        // Not later: entries are applied while the builder works.
        Builder(Some(self.freeze().await))
    }

    async fn install_snapshot(
        &mut self,
        meta: &openraft::alias::SnapshotMetaOf<Kind>,
        contents: Contents,
    ) -> io::Result<()> {
        let at = At { id: meta.last_log_id, members: meta.last_membership.clone() };
        if matches!(contents, Contents::Here(..)) && at == self.at {
            return Ok(());
        }
        let (engine, dir) = (self.engine.clone(), self.dir.clone());
        blocking(move || {
            let new = match contents {
                Contents::Came(new) => new,
                here => {
                    let mut new = Incoming::new(&dir, engine.status().epoch)?;
                    here.visit(&mut |k, v| new.add(k, v))?;
                    new.finish()?;
                    new
                }
            };
            new.hand_to(&engine)
        })
        .await?;
        self.at = at;
        (self.told)();
        Ok(())
    }

    /// Always the newest, so that no old files have to be kept.
    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        if self.at.id.is_none() {
            return Ok(None);
        }
        self.freeze().await.map(Some)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::engine::Options;
    use crate::group::log::Log;
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::vote::RaftLeaderId;
    use openraft::StorageError;
    use std::path::Path;

    /// An engine that follows a group, and how far it is.
    pub fn open(dir: &Path) -> (Arc<Engine>, At) {
        let mut at = At::default();
        let engine = Engine::open_with(dir, Options::default(), &mut |k, v| {
            if k == KEY {
                at = At::read(&v)?;
            }
            Ok(())
        });
        let engine = engine.unwrap();
        engine.follow_group(None);
        (Arc::new(engine), at)
    }

    struct Stores;

    impl StoreBuilder<Kind, Log, Machine, tempfile::TempDir> for Stores {
        async fn build(&self) -> Result<(tempfile::TempDir, Log, Machine), StorageError<Kind>> {
            let d = tempfile::tempdir().unwrap();
            let (engine, at) = open(d.path());
            let log = Log::open(&d.path().join("group")).unwrap();
            let machine = Machine::new(engine, d.path().into(), at, Arc::new(|| {}));
            Ok((d, log, machine))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tests_of_the_library_for_stores_pass() {
        Suite::test_all(Stores).await.unwrap();
    }

    fn contents(engine: &Engine, dir: &Path) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut all = Vec::new();
        let here = Contents::Here(Arc::new(engine.freeze().unwrap()), dir.into());
        here.visit(&mut |k, v| {
            all.push((k, v));
            Ok(())
        })
        .unwrap();
        all
    }

    /// After a crash of the computer, the engine says truly how far it is, whatever is missing.
    #[test]
    fn what_was_not_synced_is_not_counted() {
        let d = tempfile::tempdir().unwrap();
        let (engine, _) = open(d.path());
        let at = |n: u64| {
            let leader = <Kind as openraft::RaftTypeConfig>::LeaderId::new(1, 1);
            At { id: Some(Id::new(leader.to_committed(), n)), members: Members::default() }
        };
        let write = |from: u64, to: u64| {
            for n in from..to {
                let own = Op::Put(format!("p/{n:03}").into(), vec![n as u8; 300]);
                engine.write_final(vec![own, at(n).write()]).unwrap();
            }
        };
        write(1, 20);
        engine.flush().unwrap();
        write(20, 60);
        let (name, end) = engine.status().at();
        drop(engine);
        let path = d.path().join(name);
        let raw = std::fs::read(&path).unwrap();
        assert_eq!(raw.len() as u64, end);
        // A hole with later parts behind it is possible too: the disk writes in any order.
        for (cut, hole) in
            [(raw.len(), None), (raw.len() / 2, None), (30, None), (raw.len(), Some(raw.len() / 3))]
        {
            let own = tempfile::tempdir().unwrap();
            for f in std::fs::read_dir(d.path()).unwrap().flatten().filter(|f| f.path().is_file()) {
                std::fs::copy(f.path(), own.path().join(f.file_name())).unwrap();
            }
            let mut bytes = raw[..cut].to_vec();
            hole.iter().for_each(|h| bytes[*h..*h + 100].fill(0));
            std::fs::write(own.path().join(path.file_name().unwrap()), bytes).unwrap();
            let (engine, at) = open(own.path());
            let n = contents(&engine, own.path()).len() as u64 - 1;
            assert_eq!(at.index(), n, "{cut} {hole:?}");
            assert!((19..60).contains(&n) && (n == 59) == (cut == raw.len() && hole.is_none()), "{n}");
        }
    }

    #[test]
    fn contents_of_another_member_replace_the_own_ones() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let put = |k: &str, v: &str| Op::Put(k.into(), v.into());
        let (one, _) = open(a.path());
        one.write_final(vec![put("p/1", "a"), put("p/2", "b"), put("p/3", "c")]).unwrap();
        one.write_final(vec![Op::Delete("p/2".into())]).unwrap();
        let (two, _) = open(b.path());
        two.write_final(vec![put("p/0", "old"), put("p/2", "old")]).unwrap();
        let copy = |to: &Engine| {
            let mut new = Incoming::new(b.path(), to.status().epoch).unwrap();
            for (k, v) in contents(&one, a.path()) {
                new.add(k, v).unwrap();
            }
            new
        };
        // Given up: nothing changes and nothing stays.
        drop(copy(&two));
        assert!(copy(&two).hand_to(&two).is_err(), "it is not complete");
        let mut new = copy(&two);
        new.finish().unwrap();
        new.hand_to(&two).unwrap();
        two.write_final(vec![put("p/4", "new")]).unwrap();
        let mut want = contents(&one, a.path());
        want.push(("p/4".into(), "new".into()));
        assert_eq!(contents(&two, b.path()), want);
        assert!(matches!(two.write(vec![put("p/5", "x")]), Err(Error::Fenced)), "only the group writes");
        drop(two);
        let (two, _) = open(b.path());
        assert_eq!(contents(&two, b.path()), want);
        let left = std::fs::read_dir(b.path())
            .unwrap()
            .filter(|f| f.as_ref().unwrap().file_name().to_string_lossy().contains("-in-"));
        assert!(left.count() <= 1);
    }
}
