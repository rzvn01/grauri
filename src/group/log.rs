//! The common log of a group on the volume of one member, and its votes.
//!
//! Files `log-<number of the first entry>` hold the entries one after the other. `state` holds
//! the vote, and up to where entries were removed. One thread writes both, in the order in
//! which the library asks for it.
use super::{Batch, Entry, Id, Kind, Vote};
use crate::engine::Error;
use crate::frame::{self, HEADER};
use crate::fsio::{self, crash_point};
use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::{EntryPayload, RaftLogReader};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::ops::{Bound, RangeBounds};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, OnceLock};
use tokio::sync::oneshot;

/// A file that is larger is followed by a new one. Tests make them small, so that they see many.
pub fn file_size() -> u64 {
    static GIVEN: OnceLock<Option<u64>> = OnceLock::new();
    let given = GIVEN.get_or_init(|| std::env::var("GRAURI_GROUP_FILE_BYTES").ok()?.parse().ok());
    given.unwrap_or(64 << 20)
}
/// Contents of entries that stay in memory for those who read them soon.
const KEPT: usize = 32 << 20;
/// Entries that are sent together, unless one alone is larger.
const TOGETHER: usize = 4 << 20;

type Member = openraft::alias::MembershipOf<Kind>;

/// The beginning of an entry in the log and on the network. The changes follow behind it.
#[derive(Serialize, Deserialize)]
struct Head {
    id: Id,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    members: Option<Member>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    data: bool,
}

/// An entry as bytes. The changes in it can be large and are not copied more than once.
pub fn encode(e: &Entry) -> Vec<u8> {
    let (members, data) = match &e.payload {
        EntryPayload::Blank => (None, None),
        EntryPayload::Normal(b) => (None, Some(&b.0)),
        EntryPayload::Membership(m) => (Some(m.clone()), None),
    };
    let head = Head { id: e.log_id, members, data: data.is_some() };
    let head = serde_json::to_vec(&head).expect("an entry is valid json");
    let mut out = Vec::with_capacity(4 + head.len() + data.map_or(0, |d| d.len()));
    out.extend_from_slice(&(head.len() as u32).to_le_bytes());
    out.extend_from_slice(&head);
    data.into_iter().for_each(|d| out.extend_from_slice(d));
    out
}

/// Reads an entry of the common log.
pub fn decode(raw: &[u8]) -> Option<Entry> {
    let n = u32::from_le_bytes(raw.get(..4)?.try_into().ok()?) as usize;
    let head: Head = serde_json::from_slice(raw.get(4..4 + n)?).ok()?;
    let rest = &raw[4 + n..];
    let payload = match (head.members, head.data) {
        (Some(m), false) if rest.is_empty() => EntryPayload::Membership(m),
        (None, true) => EntryPayload::Normal(Batch(Arc::new(rest.to_vec()))),
        (None, false) if rest.is_empty() => EntryPayload::Blank,
        _ => return None,
    };
    Some(Entry { log_id: head.id, payload })
}

fn size_of(e: &Entry) -> usize {
    match &e.payload {
        EntryPayload::Normal(b) => b.0.len() + 100,
        _ => 200,
    }
}

#[derive(Serialize, Deserialize, Default, Clone)]
struct State {
    vote: Option<Vote>,
    purged: Option<Id>,
}

#[derive(Serialize, Deserialize)]
struct Checked {
    crc: u32,
    state: String,
}

struct LogFile {
    path: PathBuf,
    open: OnceLock<File>,
}

struct Place {
    id: Id,
    file: Arc<LogFile>,
    at: u64,
    len: u32,
}

/// What is or will soon be on the disk.
struct Seen {
    state: State,
    places: BTreeMap<u64, Place>,
    files: Vec<Arc<LogFile>>,
    /// Length of the last file once everything is written.
    end: u64,
    kept: BTreeMap<u64, Entry>,
    kept_size: usize,
    /// Entries up to this one can be read from the disk.
    written: u64,
}

enum Work {
    /// Contents of entries for one file, from a place on.
    Append {
        file: Arc<LogFile>,
        at: u64,
        entries: Vec<Vec<u8>>,
        last: u64,
        done: IOFlushed<Kind>,
    },
    State(State, oneshot::Sender<io::Result<()>>),
    /// Removes files, the last one first, and what comes after `end` in the one that stays.
    Cut {
        gone: Vec<Arc<LogFile>>,
        stays: Option<(Arc<LogFile>, u64)>,
        done: oneshot::Sender<io::Result<()>>,
    },
    #[cfg(test)]
    Hold(Receiver<()>),
}

struct Shared {
    dir: PathBuf,
    seen: Mutex<Seen>,
    work: Mutex<Sender<Work>>,
}

/// To be cloned for everybody who reads.
#[derive(Clone)]
pub struct Log(Arc<Shared>);

fn failed(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

fn name(first: u64) -> String {
    format!("log-{first:020}")
}

/// Puts a file in the place of an older one, completely or not at all.
pub fn replace(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.new"));
    let _ = fs::remove_file(&tmp);
    let mut f = fsio::create_new(&tmp)?;
    io::Write::write_all(&mut f, bytes)?;
    f.sync_all()?;
    crash_point("group-file-written");
    fs::rename(&tmp, dir.join(name))?;
    fsio::sync_dir(dir)
}

fn read_state(dir: &Path) -> Result<State, Error> {
    let damaged = || Error::Corrupt("group/state".into());
    let raw = match fs::read(dir.join("state")) {
        Ok(raw) => raw,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(State::default()),
        Err(e) => return Err(e.into()),
    };
    let checked: Checked = serde_json::from_slice(&raw).map_err(|_| damaged())?;
    if crc32fast::hash(checked.state.as_bytes()) != checked.crc {
        return Err(damaged());
    }
    serde_json::from_str(&checked.state).map_err(|_| damaged())
}

fn write_state(dir: &Path, s: &State) -> io::Result<()> {
    let state = serde_json::to_string(s)?;
    let checked = Checked { crc: crc32fast::hash(state.as_bytes()), state };
    replace(dir, "state", &serde_json::to_vec(&checked)?)
}

impl Log {
    /// Reads what is on the volume, without an end that was not synced.
    pub fn open(dir: &Path) -> Result<Log, Error> {
        fs::create_dir_all(dir)?;
        let state = read_state(dir)?;
        let mut names = Vec::new();
        for f in fs::read_dir(dir)? {
            let f = f?.file_name().to_string_lossy().into_owned();
            names.extend(f.strip_prefix("log-").and_then(|n| n.parse::<u64>().ok()));
        }
        names.sort();
        let next = |s: &State| s.purged.map_or(0, |p| p.index + 1);
        let mut seen = Seen {
            places: BTreeMap::new(),
            files: Vec::new(),
            end: 0,
            kept: BTreeMap::new(),
            kept_size: 0,
            written: 0,
            state,
        };
        let mut seed = 0;
        for (i, first) in names.iter().enumerate() {
            let own = name(*first);
            let path = dir.join(&own);
            let raw = fs::read(&path)?;
            let damaged = |what: &str| Error::Corrupt(format!("group/{own}: {what}"));
            let (all, end, number) = frame::frames(&raw, &own)?;
            let last_file = i + 1 == names.len();
            if end < raw.len() as u64 && !last_file {
                // A file is only followed by another one when it is complete.
                return Err(damaged("the end is missing"));
            }
            let open = OpenOptions::new().read(true).write(true).open(&path)?;
            if all.is_empty() {
                // It was made just before the process ended. Nothing in it was ever acknowledged.
                drop(open);
                fs::remove_file(&path)?;
                continue;
            }
            if end < raw.len() as u64 {
                open.set_len(end)?;
                open.sync_all()?;
            }
            let file = Arc::new(LogFile { path, open: OnceLock::from(open) });
            for (at, to) in all.into_iter().skip(1) {
                let e = decode(&raw[at + HEADER..to]).ok_or_else(|| damaged("an entry cannot be read"))?;
                let n = e.log_id.index;
                if n < next(&seen.state) {
                    continue;
                }
                let wanted = seen.places.keys().next_back().map_or(next(&seen.state), |l| l + 1);
                if n != wanted {
                    return Err(damaged(&format!("entry {wanted} is missing")));
                }
                let place = Place { id: e.log_id, file: file.clone(), at: at as u64, len: (to - at) as u32 };
                seen.places.insert(n, place);
            }
            seen.files.push(file);
            (seen.end, seed) = (end, number);
        }
        seen.written = seen.places.keys().next_back().copied().unwrap_or(0);
        fsio::sync_dir(dir)?;
        let (work, rx) = channel();
        let shared = Arc::new(Shared { dir: dir.into(), work: Mutex::new(work), seen: Mutex::new(seen) });
        let last = {
            let s = shared.seen.lock();
            s.files.last().cloned().map(|f| Written { file: f, synced: s.end, seed })
        };
        let weak = Arc::downgrade(&shared);
        let own = dir.to_path_buf();
        let written = move |last: u64| {
            if let Some(s) = weak.upgrade() {
                s.seen.lock().wrote(last);
            }
        };
        std::thread::Builder::new().name("group-log".into()).spawn(move || write(rx, own, last, written))?;
        Ok(Log(shared))
    }

    /// True if this member has never taken part in anything.
    pub fn is_fresh(&self) -> bool {
        let s = self.0.seen.lock();
        s.places.is_empty() && s.state.purged.is_none() && s.state.vote.is_none()
    }

    /// Bytes on the disk that `purge` could free, and the last entry to remove if files of so many
    /// bytes shall stay besides the one that is being written.
    pub fn old(&self, keep: u64) -> (u64, Option<u64>) {
        let s = self.0.seen.lock();
        let stay = (keep / file_size()) as usize;
        let size = (s.files.len() as u64).saturating_sub(1) * file_size();
        let Some(first) = s.files.len().checked_sub(stay + 1).and_then(|i| s.files.get(i)) else {
            return (size, None);
        };
        let before = s.places.iter().take_while(|(_, p)| !Arc::ptr_eq(&p.file, first)).last();
        (size, before.map(|(n, _)| *n))
    }

    fn tell(&self, w: Work) -> io::Result<()> {
        self.0.work.lock().send(w).map_err(|_| failed("the thread of the common log ended"))
    }

    async fn ask(&self, make: impl FnOnce(oneshot::Sender<io::Result<()>>) -> Work) -> io::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tell(make(tx))?;
        rx.await.map_err(|_| failed("the thread of the common log ended"))?
    }

    async fn save(&self, change: impl FnOnce(&mut State)) -> io::Result<()> {
        // In one step, so that a later state never comes before an earlier one.
        let rx = {
            let mut s = self.0.seen.lock();
            change(&mut s.state);
            let (tx, rx) = oneshot::channel();
            self.tell(Work::State(s.state.clone(), tx))?;
            rx
        };
        rx.await.map_err(|_| failed("the thread of the common log ended"))?
    }

    fn get(&self, from: u64, to: u64, most: usize) -> io::Result<Vec<Entry>> {
        let mut out = Vec::new();
        let mut size = 0;
        for n in from..to {
            let place = {
                let s = self.0.seen.lock();
                if let Some(e) = s.kept.get(&n) {
                    size += size_of(e);
                    out.push(e.clone());
                    None
                } else {
                    let Some(p) = s.places.get(&n) else { break };
                    Some((p.file.clone(), p.at, p.len as usize, p.id))
                }
            };
            if let Some((file, at, len, id)) = place {
                let damaged = || failed(format!("{}: entry {n} is damaged", file.path.display()));
                let mut raw = vec![0; len];
                file.open.get().ok_or_else(damaged)?.read_exact_at(&mut raw, at)?;
                let (_, payload, _) = frame::decode(&raw, 0).ok_or_else(damaged)?;
                let e = decode(payload).filter(|e| e.log_id == id).ok_or_else(damaged)?;
                size += len;
                out.push(e);
            }
            if size >= most {
                break;
            }
        }
        Ok(out)
    }

    #[cfg(test)]
    fn hold(&self) -> Sender<()> {
        let (tx, rx) = channel();
        self.tell(Work::Hold(rx)).unwrap();
        tx
    }
}

impl Seen {
    fn wrote(&mut self, last: u64) {
        self.written = self.written.max(last);
        self.forget();
    }

    /// Contents leave the memory once they are on the disk, the oldest first.
    fn forget(&mut self) {
        while self.kept_size > KEPT {
            let Some(e) = self.kept.first_entry().filter(|e| *e.key() <= self.written) else { return };
            self.kept_size -= size_of(&e.remove());
        }
    }

    fn drop_kept(&mut self, gone: impl Fn(u64) -> bool) {
        let size = &mut self.kept_size;
        self.kept.retain(|n, e| {
            let gone = gone(*n);
            *size -= if gone { size_of(e) } else { 0 };
            !gone
        });
    }
}

/// The file that is written, as far as it is on the disk.
struct Written {
    file: Arc<LogFile>,
    synced: u64,
    seed: u64,
}

/// Writes until nobody can ask any more. After a failure, everything is refused: what is on the
/// disk is unknown then.
fn write(rx: Receiver<Work>, dir: PathBuf, mut last: Option<Written>, written: impl Fn(u64)) {
    let mut broken: Option<String> = None;
    let mut next = None;
    let guard = |broken: &mut Option<String>, f: &mut dyn FnMut() -> io::Result<()>| {
        if let Some(why) = broken {
            return Err(failed(why));
        }
        let r = f();
        if let Err(e) = &r {
            eprintln!("the common log cannot be written: {e}");
            *broken = Some(e.to_string());
        }
        r
    };
    while let Some(work) = next.take().or_else(|| rx.recv().ok()) {
        match work {
            Work::State(s, done) => {
                let _ = done.send(guard(&mut broken, &mut || write_state(&dir, &s)));
            }
            Work::Cut { gone, stays, done } => {
                let r = guard(&mut broken, &mut || {
                    for f in gone.iter().rev() {
                        fs::remove_file(&f.path)?;
                        crash_point("group-file-removed");
                    }
                    if !gone.is_empty() {
                        fsio::sync_dir(&dir)?;
                    }
                    let Some((file, end)) = &stays else { return Ok(()) };
                    let f = file.open.get().ok_or_else(|| failed("the file was never written"))?;
                    f.set_len(*end)?;
                    f.sync_all()
                });
                match (&stays, &mut last) {
                    (Some((file, end)), Some(l)) if Arc::ptr_eq(&l.file, file) => l.synced = *end,
                    (Some((file, end)), _) => {
                        let start = (|| {
                            let mut raw = vec![0; HEADER];
                            file.open.get()?.read_exact_at(&mut raw, 0).ok()?;
                            frame::seed_of(&raw)
                        })();
                        last = start.map(|seed| Written { file: file.clone(), synced: *end, seed });
                    }
                    _ => {}
                }
                let _ = done.send(r);
            }
            Work::Append { file, at, entries, last: mut number, done } => {
                // Whatever waits for the same file is synced together.
                let (mut all, mut waiting) = (entries, vec![done]);
                let mut size: usize = all.iter().map(Vec::len).sum();
                while size < 8 << 20 {
                    match rx.try_recv() {
                        Ok(Work::Append { file: f, entries, last, done, .. }) if Arc::ptr_eq(&f, &file) => {
                            size += entries.iter().map(Vec::len).sum::<usize>();
                            all.extend(entries);
                            waiting.push(done);
                            number = last;
                        }
                        Ok(other) => {
                            next = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                let r = guard(&mut broken, &mut || {
                    if !last.as_ref().is_some_and(|l| Arc::ptr_eq(&l.file, &file)) {
                        let (start, seed) = frame::log_start().map_err(failed)?;
                        let mut how = OpenOptions::new();
                        how.read(true).write(true).create_new(true).mode(0o640);
                        let f = how.open(&file.path)?;
                        f.write_all_at(&start, 0)?;
                        f.sync_all()?;
                        fsio::sync_dir(&dir)?;
                        crash_point("group-log-made");
                        let _ = file.open.set(f);
                        last = Some(Written { file: file.clone(), synced: start.len() as u64, seed });
                    }
                    let l = last.as_mut().expect("just made");
                    let mut buf = Vec::with_capacity(size + all.len() * HEADER);
                    for e in &all {
                        frame::encode(&mut buf, l.synced ^ l.seed, e).map_err(failed)?;
                    }
                    if at != l.synced {
                        return Err(failed("the common log has another length than expected"));
                    }
                    let f = l.file.open.get().expect("open since it was made");
                    let half = buf.len() / 2;
                    f.write_all_at(&buf[..half], at)?;
                    crash_point("group-log-half-written");
                    f.write_all_at(&buf[half..], at + half as u64)?;
                    crash_point("group-log-before-sync");
                    fsio::sync_log(f)?;
                    crash_point("group-log-after-sync");
                    l.synced += buf.len() as u64;
                    Ok(())
                });
                if r.is_ok() {
                    written(number);
                }
                for done in waiting {
                    done.io_completed(r.as_ref().map(|_| ()).map_err(failed));
                }
            }
            #[cfg(test)]
            Work::Hold(wait) => drop(wait.recv()),
        }
    }
}

fn bounds(range: &impl RangeBounds<u64>) -> (u64, u64) {
    let from = match range.start_bound() {
        Bound::Included(n) => *n,
        Bound::Excluded(n) => n + 1,
        Bound::Unbounded => 0,
    };
    let to = match range.end_bound() {
        Bound::Included(n) => n + 1,
        Bound::Excluded(n) => *n,
        Bound::Unbounded => u64::MAX,
    };
    (from, to)
}

impl RaftLogReader<Kind> for Log {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<Entry>> {
        let (from, to) = bounds(&range);
        let own = self.clone();
        // Entries that were removed are left out at the start.
        let from = from.max(self.0.seen.lock().places.keys().next().copied().unwrap_or(from));
        tokio::task::spawn_blocking(move || own.get(from, to, usize::MAX)).await.map_err(failed)?
    }

    async fn limited_get_log_entries(&mut self, from: u64, to: u64) -> io::Result<Vec<Entry>> {
        let own = self.clone();
        tokio::task::spawn_blocking(move || own.get(from, to, TOGETHER)).await.map_err(failed)?
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.0.seen.lock().state.vote)
    }
}

impl RaftLogStorage<Kind> for Log {
    type LogReader = Log;

    async fn get_log_state(&mut self) -> io::Result<LogState<Kind>> {
        let s = self.0.seen.lock();
        let last_purged_log_id = s.state.purged;
        let last_log_id = s.places.values().next_back().map(|p| p.id).or(last_purged_log_id);
        Ok(LogState { last_purged_log_id, last_log_id })
    }

    async fn get_log_reader(&mut self) -> Log {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        self.save(|s| s.vote = Some(*vote)).await
    }

    async fn append<I>(&mut self, entries: I, done: IOFlushed<Kind>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        let Some(last) = entries.last().map(|e| e.log_id.index) else {
            done.io_completed(Ok(()));
            return Ok(());
        };
        let raw: Vec<Vec<u8>> = entries.iter().map(encode).collect();
        let mut s = self.0.seen.lock();
        let first = entries[0].log_id.index;
        let before = s.places.keys().next_back().copied().or(s.state.purged.map(|p| p.index));
        if before.is_some_and(|b| b + 1 != first) {
            return Err(failed(format!("entry {first} does not follow {before:?}")));
        }
        if s.files.is_empty() || s.end >= file_size() {
            let path = self.0.dir.join(name(first));
            s.files.push(Arc::new(LogFile { path, open: OnceLock::new() }));
            s.end = HEADER as u64;
        }
        let file = s.files.last().cloned().expect("just made");
        let at = s.end;
        for (e, raw) in entries.into_iter().zip(&raw) {
            let len = (HEADER + raw.len()) as u32;
            let place = Place { id: e.log_id, file: file.clone(), at: s.end, len };
            s.end += len as u64;
            s.kept_size += size_of(&e);
            s.places.insert(e.log_id.index, place);
            s.kept.insert(e.log_id.index, e);
        }
        self.tell(Work::Append { file, at, entries: raw, last, done })
    }

    async fn truncate_after(&mut self, last: Option<Id>) -> io::Result<()> {
        let keep = last.map(|l| l.index);
        let (gone, stays) = {
            let mut s = self.0.seen.lock();
            let first_gone = keep.map_or(0, |k| k + 1);
            let cut = s.places.split_off(&first_gone);
            let Some(first) = cut.values().next() else { return Ok(()) };
            s.drop_kept(|n| n >= first_gone);
            s.written = s.written.min(keep.unwrap_or(0));
            // The file with the first entry that goes is the last one that stays.
            let at = s.files.iter().position(|f| Arc::ptr_eq(f, &first.file)).expect("its file is known");
            let gone = s.files.split_off(at + 1);
            s.end = first.at;
            (gone, Some((first.file.clone(), first.at)))
        };
        self.ask(|done| Work::Cut { gone, stays, done }).await
    }

    async fn purge(&mut self, to: Id) -> io::Result<()> {
        // First it is written that they are gone, then they go.
        self.save(|s| s.purged = s.purged.max(Some(to))).await?;
        let gone = {
            let mut s = self.0.seen.lock();
            let rest = s.places.split_off(&(to.index + 1));
            s.places = rest;
            s.drop_kept(|n| n <= to.index);
            let first = s.places.values().next().map(|p| p.file.clone());
            // Without an entry that stays, the next one begins a file of its own: its number
            // does not follow those in the old file.
            let n = first.map_or(s.files.len(), |f| {
                s.files.iter().position(|x| Arc::ptr_eq(x, &f)).expect("its file is known")
            });
            let rest = s.files.split_off(n);
            std::mem::replace(&mut s.files, rest)
        };
        if gone.is_empty() {
            return Ok(());
        }
        self.ask(|done| Work::Cut { gone, stays: None, done }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::type_config::TypeConfigExt;
    use openraft::vote::RaftLeaderId;

    fn id(term: u64, index: u64) -> Id {
        let leader = <Kind as openraft::RaftTypeConfig>::LeaderId::new(term, 1);
        Id::new(leader.to_committed(), index)
    }

    fn entry(term: u64, index: u64, size: usize) -> Entry {
        Entry {
            log_id: id(term, index),
            payload: EntryPayload::Normal(Batch(Arc::new(vec![index as u8; size]))),
        }
    }

    async fn put(log: &mut Log, all: Vec<Entry>) -> io::Result<()> {
        let (tx, rx) = Kind::oneshot();
        log.append(all, IOFlushed::signal(tx)).await?;
        rx.await.unwrap()
    }

    async fn all(log: &mut Log) -> Vec<(u64, u64, usize)> {
        let all = log.try_get_log_entries(0..1000).await.unwrap();
        let one = |e: &Entry| (e.log_id.committed_leader_id().term, e.log_id.index, size_of(e) - 100);
        all.iter().map(one).collect()
    }

    #[tokio::test]
    async fn entries_votes_and_removals_survive_a_restart() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(d.path()).unwrap();
        assert!(log.is_fresh());
        put(&mut log, (0..10).map(|i| entry(1, i, 50)).collect()).await.unwrap();
        let vote = Vote::new(3, 7);
        log.save_vote(&vote).await.unwrap();
        log.truncate_after(Some(id(1, 6))).await.unwrap();
        put(&mut log, vec![entry(2, 7, 60), entry(2, 8, 0)]).await.unwrap();
        log.purge(id(1, 2)).await.unwrap();
        let want: Vec<_> = (3..7).map(|i| (1, i, 50)).chain([(2, 7, 60), (2, 8, 0)]).collect();
        for _ in 0..3 {
            assert_eq!(all(&mut log).await, want);
            let s = log.get_log_state().await.unwrap();
            assert_eq!((s.last_purged_log_id, s.last_log_id), (Some(id(1, 2)), Some(id(2, 8))));
            assert_eq!(log.read_vote().await.unwrap(), Some(vote));
            log = Log::open(d.path()).unwrap();
            assert!(!log.is_fresh());
        }
        // After a snapshot the log can end before the entries that are gone.
        log.purge(id(5, 100)).await.unwrap();
        assert!(all(&mut log).await.is_empty() && put(&mut log, vec![entry(5, 102, 1)]).await.is_err());
        put(&mut log, vec![entry(5, 101, 1)]).await.unwrap();
        let mut log = Log::open(d.path()).unwrap();
        assert_eq!(all(&mut log).await, [(5, 101, 1)]);
        log.truncate_after(Some(id(5, 100))).await.unwrap();
        put(&mut log, vec![entry(6, 101, 2)]).await.unwrap();
        assert_eq!(all(&mut Log::open(d.path()).unwrap()).await, [(6, 101, 2)]);
    }

    #[tokio::test]
    async fn an_end_that_was_not_synced_is_dropped_and_damage_is_not() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(d.path()).unwrap();
        for i in 0..5 {
            put(&mut log, vec![entry(1, i, 100)]).await.unwrap();
        }
        drop(log);
        let path = d.path().join(name(0));
        let raw = fs::read(&path).unwrap();
        for less in [1, 60, 130] {
            fs::write(&path, &raw[..raw.len() - less]).unwrap();
            let mut log = Log::open(d.path()).unwrap();
            assert_eq!(all(&mut log).await.len(), 4, "{less}");
            put(&mut log, vec![entry(1, 4, 100)]).await.unwrap();
            assert_eq!(all(&mut Log::open(d.path()).unwrap()).await.len(), 5);
        }
        // The third entry was acknowledged: the later ones prove it.
        let mut bad = raw.clone();
        let at = raw.len() * 3 / 5;
        bad[at] ^= 1;
        fs::write(&path, &bad).unwrap();
        assert!(matches!(Log::open(d.path()), Err(Error::Corrupt(_))));
        fs::write(&path, &raw).unwrap();
        fs::write(d.path().join("state"), r#"{"crc":1,"state":"{}"}"#).unwrap();
        assert!(matches!(Log::open(d.path()), Err(Error::Corrupt(_))));
    }

    #[tokio::test]
    async fn large_logs_have_several_files_and_little_memory() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(d.path()).unwrap();
        for i in 0..90 {
            put(&mut log, vec![entry(1, i, 2 << 20)]).await.unwrap();
        }
        assert!(log.0.seen.lock().kept_size <= KEPT + (3 << 20));
        let files = || {
            fs::read_dir(d.path())
                .unwrap()
                .filter(|f| f.as_ref().unwrap().file_name().to_string_lossy().starts_with("log-"))
                .count()
        };
        assert_eq!((files(), log.old(0).0), (3, 2 * file_size()));
        // The first ones come from the disk. Not too many at once.
        let part = log.limited_get_log_entries(0, 90).await.unwrap();
        assert_eq!((part.len(), part[1].log_id.index), (2, 1));
        assert!(part[1].payload == entry(1, 1, 2 << 20).payload);
        // One of the finished files stays, or both.
        let last = log.old(file_size()).1.unwrap();
        assert!(last < log.old(0).1.unwrap() && log.old(2 * file_size()).1.is_none());
        log.purge(id(1, last)).await.unwrap();
        assert_eq!((files(), log.old(0).0), (2, file_size()));
        log.purge(id(1, log.old(0).1.unwrap())).await.unwrap();
        assert_eq!(files(), 1);
        log.truncate_after(None).await.unwrap();
        assert!(all(&mut Log::open(d.path()).unwrap()).await.is_empty());
    }

    #[tokio::test]
    async fn entries_can_be_read_before_they_are_on_the_disk() {
        let d = tempfile::tempdir().unwrap();
        let mut log = Log::open(d.path()).unwrap();
        let go_on = log.hold();
        let mut waiting = Vec::new();
        for i in 0..20 {
            let (tx, rx) = Kind::oneshot();
            log.append(vec![entry(1, i, 3 << 20)], IOFlushed::signal(tx)).await.unwrap();
            waiting.push(rx);
        }
        // More than is kept later, but nothing may be forgotten now.
        assert_eq!(all(&mut log).await.len(), 20);
        let moment = std::time::Duration::from_millis(50);
        assert!(tokio::time::timeout(moment, &mut waiting[0]).await.is_err(), "nobody may hear of it before");
        go_on.send(()).unwrap();
        for w in waiting {
            w.await.unwrap().unwrap();
        }
        assert_eq!(all(&mut log).await.len(), 20);
    }

    #[test]
    fn entries_become_bytes_and_come_back() {
        let nodes = [(7, super::super::Member { name: "a".into(), ..Default::default() })];
        let members = Member::new(vec![[7].into()], std::collections::BTreeMap::from(nodes)).unwrap();
        for payload in [
            EntryPayload::Blank,
            EntryPayload::Membership(members),
            entry(1, 1, 0).payload,
            entry(1, 1, 9).payload,
        ] {
            let e = Entry { log_id: id(4, 2), payload };
            let raw = encode(&e);
            assert!(decode(&raw).unwrap() == e);
            assert!((0..raw.len()).all(|n| n >= raw.len() - 9 || decode(&raw[..n]).is_none()));
        }
    }
}
