//! Payloads of one collection in their packed form, in memory or in cache files.
//!
//! They are appended to parts. A part is never changed: what is replaced or deleted
//! leaves a gap, and once gaps are the majority, a new part is written without them and
//! the old one is dropped. Nobody has to wait for that, see `Job`.
//!
//! As with vectors, the files are only a cache that is filled at every start, so they need
//! no syncing. Where they cannot be written, payloads stay in memory.
use crate::limits::{borrow, tick, Held};
use crate::packed::View;
use std::borrow::Cow;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Bytes that are written together.
const PIECE: usize = if cfg!(test) { 1 << 10 } else { 256 << 10 };
/// Smallest size of a full part, and how many parts there are about if there is more.
const PART: usize = if cfg!(test) { 16 << 10 } else { 16 << 20 };
const PARTS: usize = 64;
/// Gaps up to this size are read too if that saves a request.
const GAP: u64 = 16 << 10;
const TOGETHER: u64 = 1 << 20;
/// After a failure, files are tried again after this time.
const AGAIN: Duration = Duration::from_secs(60);
/// So many payloads are asked for at once.
const FEW: usize = 1024;

/// Where a payload is.
#[derive(Clone, Copy, PartialEq)]
pub struct Place {
    part: u32,
    at: u32,
    len: u32,
    sum: u32,
}

impl Place {
    /// For slots without a point.
    pub const NONE: Place = Place { part: u32::MAX, at: 0, len: 0, sum: 0 };

    /// Whether the payload there has the same length and checksum, so that it is most likely
    /// the same.
    pub fn resembles(&self, raw: &[u8]) -> bool {
        self.len as usize == raw.len() && self.sum == crc32fast::hash(raw)
    }
}

struct Cached {
    file: File,
    path: PathBuf,
}

impl Drop for Cached {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[derive(Clone, Default)]
struct Part {
    /// No other part has the same, in no collection.
    id: u64,
    /// The first `written` bytes are here, the others in `rest`.
    file: Option<Arc<Cached>>,
    written: usize,
    rest: Arc<Vec<u8>>,
    /// Bytes that are in use.
    live: usize,
}

#[derive(Clone)]
pub struct Payloads {
    parts: Vec<Option<Part>>,
    /// The part that grows.
    open: usize,
    /// Bytes in all parts.
    total: usize,
    cache: Option<PathBuf>,
    failed: Option<Instant>,
    /// Something in a file cannot be read, so nothing is moved any more.
    stuck: bool,
}

/// A payload, or the reason why it cannot be read.
pub type Read<'a> = Result<Raw<'a>, String>;

pub struct Raw<'a> {
    bytes: Cow<'a, [u8]>,
    _held: Option<Held>,
}

impl Raw<'_> {
    /// The payload, to be read without a copy.
    pub fn view(&self) -> View<'_> {
        View::new(&self.bytes)
    }
}

/// What was there at some moment: the parts and their sizes.
#[derive(Debug)]
pub struct Moment(Vec<(u64, usize)>);

fn next_id() -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    LAST.fetch_add(1, Ordering::Relaxed) + 1
}

fn checked(bytes: &[u8], place: Place) -> Result<(), String> {
    if crc32fast::hash(bytes) == place.sum {
        return Ok(());
    }
    Err("the payload cache is damaged; a restart fills it again".into())
}

/// Reads and counts the time that takes.
fn read_at(file: &Cached, at: u64, len: usize) -> Result<Vec<u8>, String> {
    let start = Instant::now();
    let mut raw = vec![0; len];
    let done = file.file.read_exact_at(&mut raw, at);
    tick(1 + start.elapsed().as_nanos() as usize / 100);
    done.map_err(|e| format!("the payload cache cannot be read: {e}"))?;
    Ok(raw)
}

impl Part {
    fn len(&self) -> usize {
        self.written + self.rest.len()
    }

    fn gaps(&self) -> usize {
        self.len() - self.live
    }

    fn put(&mut self, raw: &[u8]) -> usize {
        let at = self.len();
        Arc::make_mut(&mut self.rest).extend_from_slice(raw);
        self.live += raw.len();
        at
    }

    fn write(&mut self, cache: &Path) -> std::io::Result<()> {
        let file = match &self.file {
            Some(f) => f.clone(),
            None => {
                std::fs::create_dir_all(cache)?;
                let path = cache.join(uuid::Uuid::new_v4().to_string());
                let file = File::options().read(true).write(true).create_new(true).open(&path)?;
                Arc::new(Cached { file, path })
            }
        };
        // The cache may be on the volume of the data, which needs some room.
        let (free, total) = crate::fsio::room(cache)?;
        if free < crate::fsio::reserve(total) {
            return Err(std::io::Error::other("the disk is nearly full"));
        }
        file.file.write_all_at(&self.rest, self.written as u64)?;
        self.file = Some(file);
        self.written += self.rest.len();
        self.rest = Arc::default();
        Ok(())
    }

    fn get(&self, p: Place) -> Read<'_> {
        let (at, len) = (p.at as usize, p.len as usize);
        if at >= self.written {
            return Ok(Raw { bytes: Cow::Borrowed(&self.rest[at - self.written..][..len]), _held: None });
        }
        let held = borrow(len);
        let file = self.file.as_ref().ok_or("the payload cache has no file")?;
        let raw = read_at(file, at as u64, len)?;
        checked(&raw, p)?;
        Ok(Raw { bytes: Cow::Owned(raw), _held: held })
    }

    /// Calls `f` for payloads in this part, in the order of their places.
    fn each<T>(&self, all: &[(Place, T)], f: &mut dyn FnMut(&T, Read)) {
        // Neighbours are read together.
        let near = |a: &(Place, T), b: &(Place, T)| {
            let end = u64::from(a.0.at) + u64::from(a.0.len);
            u64::from(b.0.at) <= end + GAP && (b.0.at as usize) < self.written
        };
        let mut groups: Vec<&[(Place, T)]> = Vec::new();
        for run in all.chunk_by(near) {
            let mut from = 0;
            for i in 0..run.len() {
                if i > from
                    && u64::from(run[i].0.at) + u64::from(run[i].0.len) - u64::from(run[from].0.at) > TOGETHER
                {
                    groups.push(&run[from..i]);
                    from = i;
                }
            }
            groups.push(&run[from..]);
        }
        let range = |g: &[(Place, T)]| {
            let (first, last) = (g[0].0, g[g.len() - 1].0);
            (u64::from(first.at), (u64::from(last.at) + u64::from(last.len) - u64::from(first.at)) as usize)
        };
        let mut give = |g: &[(Place, T)], raw: Result<Vec<u8>, String>| {
            let start = g[0].0.at;
            for (p, x) in g {
                let one = raw.as_ref().map_err(String::clone).and_then(|raw| {
                    let bytes = &raw[(p.at - start) as usize..][..p.len as usize];
                    checked(bytes, *p)?;
                    Ok(Raw { bytes: Cow::Borrowed(bytes), _held: None })
                });
                f(x, one);
            }
        };
        let Some(file) = &self.file else { return };
        // If the first ones show that the storage is slow, the others are read side by side.
        let start = Instant::now();
        let (some, others) = groups.split_at(groups.len().min(2));
        for g in some {
            let (at, len) = range(g);
            let _held = borrow(len);
            give(g, read_at(file, at, len));
        }
        let slow = start.elapsed() > Duration::from_micros(800) && others.len() >= 8;
        for round in others.chunks(if slow { 16 } else { 1 }) {
            let (start, sizes) = (Instant::now(), round.iter().map(|g| range(g)).collect::<Vec<_>>());
            let _held = borrow(sizes.iter().map(|s| s.1).sum());
            if let [(at, len)] = sizes[..] {
                give(round[0], read_at(file, at, len));
                continue;
            }
            let all: Vec<_> = std::thread::scope(|scope| {
                let all: Vec<_> =
                    sizes.iter().map(|(at, len)| scope.spawn(|| read_at(file, *at, *len))).collect();
                let failed = |_| Err("reading the payload cache failed".into());
                all.into_iter().map(|t| t.join().unwrap_or_else(failed)).collect()
            });
            tick(1 + start.elapsed().as_nanos() as usize / 100);
            round.iter().zip(all).for_each(|(g, raw)| give(g, raw));
        }
    }
}

impl Default for Payloads {
    fn default() -> Payloads {
        Payloads {
            parts: vec![Some(Part { id: next_id(), ..Part::default() })],
            open: 0,
            total: 0,
            cache: None,
            failed: None,
            stuck: false,
        }
    }
}

impl Payloads {
    /// Later payloads go to files in this directory, or stay in memory. Those that are
    /// there already follow with `job`.
    pub fn keep_in(&mut self, cache: Option<PathBuf>) {
        if self.cache == cache {
            return;
        }
        self.cache = cache;
        self.failed = None;
        // Only closed parts are moved.
        self.close();
    }

    /// Files were asked for, but cannot be written.
    pub fn failed(&self) -> bool {
        self.cache.is_some() && self.failed.is_some()
    }

    /// Whether reading takes a request to the file system.
    pub fn any_in_files(&self) -> bool {
        self.parts.iter().flatten().any(|p| p.written > 0)
    }

    fn part(&self, n: u32) -> &Part {
        self.parts[n as usize].as_ref().expect("a part with payloads exists")
    }

    /// Size at which a part is full.
    fn full(&self) -> usize {
        (self.total / PARTS).clamp(PART, 1 << 30)
    }

    /// Writes if there is enough, and unless that failed a moment ago.
    fn write(part: &mut Part, cache: &Option<PathBuf>, failed: &mut Option<Instant>) {
        let Some(cache) = cache.as_ref().filter(|_| part.rest.len() >= PIECE) else { return };
        if failed.is_some_and(|at| at.elapsed() < AGAIN) {
            return;
        }
        match part.write(cache) {
            Ok(()) => *failed = None,
            Err(e) => {
                if failed.is_none() {
                    eprintln!("payload cache: {e}; keeping payloads in memory");
                }
                *failed = Some(Instant::now());
            }
        }
    }

    /// Whether there are so many that reading all of them takes a while, in all parts of the
    /// collection together.
    pub fn many_in_files(&self, share: usize) -> bool {
        self.in_files() > PIECE * 16 / share
    }

    /// Bytes in files.
    pub fn in_files(&self) -> usize {
        self.parts.iter().flatten().map(|p| p.written).sum()
    }

    /// Bytes in files that are on their way to memory.
    pub fn expected(&self) -> usize {
        if self.cache.is_none() {
            self.in_files()
        } else {
            0
        }
    }

    /// What is stored now, to see later what came after it.
    pub fn moment(&self) -> Moment {
        Moment(self.parts.iter().map(|p| p.as_ref().map_or((0, 0), |p| (p.id, p.len()))).collect())
    }

    /// Whether anything that was there at that moment still is.
    pub fn has_any_of(&self, then: &Moment) -> bool {
        let same = |(p, t): (&Option<Part>, &(u64, usize))| p.as_ref().is_some_and(|p| p.id == t.0);
        self.parts.iter().zip(&then.0).any(same)
    }

    /// Whether this payload was there already. A payload that changes gets a new place.
    pub fn known_at(&self, p: Place, then: &Moment) -> bool {
        let now = self.part(p.part).id;
        then.0.get(p.part as usize).is_some_and(|(id, len)| *id == now && (p.at as usize) < *len)
    }

    /// Asks the system to fetch payloads from files that are read soon.
    pub fn expect(&self, all: impl Iterator<Item = Place>) {
        for p in all {
            let part = self.part(p.part);
            if let Some(f) = part.file.as_ref().filter(|_| part.written > p.at as usize) {
                let file = std::os::fd::AsRawFd::as_raw_fd(&f.file);
                // SAFETY: this is only a hint, and the file is open.
                unsafe { libc::posix_fadvise(file, p.at.into(), p.len.into(), libc::POSIX_FADV_WILLNEED) };
            }
        }
    }

    /// Stores a payload. Returns its place.
    pub fn put(&mut self, raw: &[u8]) -> Place {
        if self.parts[self.open].as_ref().is_some_and(|p| p.len() >= self.full()) {
            self.close();
        }
        let part = self.parts[self.open].as_mut().expect("the open part exists");
        let at = part.put(raw);
        self.total += raw.len();
        Self::write(part, &self.cache, &mut self.failed);
        Place { part: self.open as u32, at: at as u32, len: raw.len() as u32, sum: crc32fast::hash(raw) }
    }

    fn add(&mut self, mut part: Part) -> usize {
        part.id = next_id();
        self.total += part.len();
        match self.parts.iter().position(Option::is_none) {
            Some(free) => {
                self.parts[free] = Some(part);
                free
            }
            None => {
                self.parts.push(Some(part));
                self.parts.len() - 1
            }
        }
    }

    fn close(&mut self) {
        if let Some(p) = &mut self.parts[self.open] {
            Arc::make_mut(&mut p.rest).shrink_to_fit();
        }
        let old = self.open;
        self.open = self.add(Part::default());
        self.drop_empty(old);
    }

    fn drop_empty(&mut self, n: usize) {
        if n != self.open && self.parts[n].as_ref().is_some_and(|p| p.live == 0) {
            self.total -= self.parts[n].take().map_or(0, |p| p.len());
        }
    }

    /// Gives the place of a payload back.
    pub fn free(&mut self, p: Place) {
        let part = self.parts[p.part as usize].as_mut().expect("a part with payloads exists");
        part.live -= p.len as usize;
        if p.part as usize == self.open && part.gaps() > PIECE && part.gaps() > part.live {
            self.close();
        }
        self.drop_empty(p.part as usize);
    }

    /// The payload if that needs no request to the file system.
    pub fn in_memory(&self, p: Place) -> Option<View<'_>> {
        let part = self.part(p.part);
        let at = (p.at as usize).checked_sub(part.written)?;
        Some(View::new(&part.rest[at..][..p.len as usize]))
    }

    /// The payload at a place, in memory or in a file.
    pub fn get(&self, p: Place) -> Read<'_> {
        self.part(p.part).get(p)
    }

    /// Reads many payloads in the order that is best for the storage.
    pub fn each<T>(&self, all: impl Iterator<Item = (Place, T)>, f: &mut dyn FnMut(&T, Read)) {
        let mut all = all.peekable();
        while all.peek().is_some() {
            let mut some: Vec<(Place, T)> = Vec::new();
            for (p, x) in all.by_ref() {
                if self.part(p.part).written > p.at as usize {
                    some.push((p, x));
                    if some.len() == 1 << 16 {
                        break;
                    }
                } else {
                    f(&x, self.get(p));
                }
            }
            some.sort_by_key(|(p, _)| (p.part, p.at));
            // A few from many files: the system fetches them side by side.
            if some.len() <= FEW {
                self.expect(some.iter().map(|(p, _)| *p));
            }
            for own in some.chunk_by(|a, b| a.0.part == b.0.part) {
                self.part(own[0].0.part).each(own, f);
            }
        }
    }

    /// Work that saves room or brings payloads to where they should be.
    /// `live` gives all payloads in use.
    pub fn job(&self, live: impl Iterator<Item = (u32, Place)>) -> Option<Job> {
        if self.stuck {
            return None;
        }
        let cache = self.cache.clone().filter(|_| self.failed.is_none_or(|at| at.elapsed() >= AGAIN));
        let closed = || {
            let all = self.parts.iter().enumerate().filter(|(n, _)| *n != self.open);
            all.filter_map(|(n, p)| Some((n, p.as_ref()?)))
        };
        let wanted = |p: &Part| {
            // What failed to move to a file is tried again, everything else is done once.
            let to_file = cache.is_some() && p.rest.len() >= PIECE;
            to_file || self.cache.is_none() && p.written > 0 || p.gaps() > p.live
        };
        let small = |p: &Part| p.live < PART / 4;
        let mut chosen: Vec<usize> = closed().filter(|(_, p)| wanted(p)).map(|(n, _)| n).take(1).collect();
        if chosen.is_empty() && closed().filter(|(_, p)| small(p)).count() >= 8 {
            chosen = closed().filter(|(_, p)| small(p)).map(|(n, _)| n).take(16).collect();
        }
        if chosen.is_empty() {
            return None;
        }
        let mut from = Payloads { parts: vec![None; self.parts.len()], ..Payloads::default() };
        chosen.iter().for_each(|n| from.parts[*n] = self.parts[*n].clone());
        let slots = live.filter(|(_, p)| chosen.contains(&(p.part as usize))).map(|(s, p)| (p, s)).collect();
        Some(Job { from, slots, cache })
    }

    /// Takes over the result of a job. `at` gives access to where a payload is now, if there
    /// still is one.
    pub fn finish(&mut self, done: Option<Moved>, mut at: impl FnMut(u32, &mut dyn FnMut(&mut Place))) {
        let Some(done) = done else {
            self.stuck = true;
            return;
        };
        let Moved { from, to, moved, failed } = done;
        self.failed = failed.or(self.failed.filter(|_| to.written == 0));
        let same = |n: usize| {
            let (a, b) = (self.parts.get(n).and_then(Option::as_ref), from.parts[n].as_ref());
            a.zip(b).is_some_and(|(a, b)| a.id == b.id)
        };
        let known: Vec<bool> = (0..from.parts.len()).map(same).collect();
        let number = self.add(Part { live: 0, ..to });
        for (slot, old, new) in moved {
            at(slot, &mut |now| {
                // It may have been replaced meanwhile.
                if *now != old || !known[old.part as usize] {
                    return;
                }
                *now = Place { part: number as u32, ..new };
                self.parts[number].as_mut().expect("just added").live += new.len as usize;
                self.parts[old.part as usize].as_mut().expect("it is in use").live -= old.len as usize;
                self.drop_empty(old.part as usize);
            });
        }
        self.drop_empty(number);
    }
}

/// Copies what is in use from some parts to a new one. Only the start and the end need the
/// collection.
pub struct Job {
    from: Payloads,
    slots: Vec<(Place, u32)>,
    cache: Option<PathBuf>,
}

pub struct Moved {
    from: Payloads,
    to: Part,
    moved: Vec<(u32, Place, Place)>,
    failed: Option<Instant>,
}

impl Job {
    /// None if a payload cannot be read.
    pub fn run(self) -> Option<Moved> {
        let Job { from, slots, cache } = self;
        let (mut to, mut failed) = (Part::default(), None);
        let mut moved = Vec::with_capacity(slots.len());
        let mut broken = None;
        from.each(slots.into_iter().map(|(p, s)| (p, (s, p))), &mut |(slot, old), raw| match raw {
            Ok(raw) if broken.is_none() => {
                let at = to.put(&raw.bytes) as u32;
                moved.push((*slot, *old, Place { at, ..*old }));
                Payloads::write(&mut to, &cache, &mut failed);
            }
            Ok(_) => {}
            Err(e) => broken = Some(e),
        });
        if let Some(e) = broken {
            eprintln!("payload cache: {e}");
            return None;
        }
        Arc::make_mut(&mut to.rest).shrink_to_fit();
        Some(Moved { from, to, moved, failed })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packed::pack;
    use serde_json::json;
    use std::collections::BTreeMap;

    struct Model {
        store: Payloads,
        slots: BTreeMap<u32, (Place, u64)>,
        seed: u64,
    }

    impl Model {
        fn new(cache: Option<&Path>) -> Model {
            let mut store = Payloads::default();
            store.keep_in(cache.map(Path::to_path_buf));
            Model { store, slots: BTreeMap::new(), seed: 7 }
        }

        fn pick(&mut self, n: u64) -> u64 {
            self.seed =
                self.seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (self.seed >> 33) % n
        }

        fn content(n: u64) -> Vec<u8> {
            pack(json!({"n": n, "t": "x".repeat((n % 90) as usize)}).as_object().unwrap())
        }

        fn change(&mut self) {
            let (slot, n) = (self.pick(400) as u32, self.pick(1 << 40));
            let new = (n % 5 > 0).then(|| (self.store.put(&Self::content(n)), n));
            let old = match new {
                Some(new) => self.slots.insert(slot, new),
                None => self.slots.remove(&slot),
            };
            old.into_iter().for_each(|(p, _)| self.store.free(p));
        }

        fn job(&self) -> Option<Job> {
            self.store.job(self.slots.iter().map(|(s, (p, _))| (*s, *p)))
        }

        fn finish(&mut self, moved: Option<Moved>) {
            let slots = &mut self.slots;
            self.store
                .finish(moved, |s, change| slots.get_mut(&s).into_iter().for_each(|x| change(&mut x.0)));
        }

        fn settle(&mut self) {
            while let Some(job) = self.job() {
                self.finish(job.run());
            }
        }

        fn check(&self) {
            for (p, n) in self.slots.values() {
                assert_eq!(*self.store.get(*p).unwrap().bytes, Self::content(*n));
            }
            let mut seen = 0;
            self.store.each(self.slots.values().copied(), &mut |n, raw| {
                assert_eq!(*raw.unwrap().bytes, Self::content(*n));
                seen += 1;
            });
            assert_eq!(seen, self.slots.len());
            let live: usize = self.slots.values().map(|(p, _)| p.len as usize).sum();
            let parts = || self.store.parts.iter().flatten();
            assert_eq!(parts().map(|p| p.live).sum::<usize>(), live);
            assert_eq!(parts().map(Part::len).sum::<usize>(), self.store.total);
        }

        fn in_files(&self) -> usize {
            self.store.parts.iter().flatten().map(|p| p.written).sum()
        }
    }

    fn files(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |d| d.count())
    }

    #[test]
    fn changes_keep_every_payload_and_little_room() {
        let dir = tempfile::tempdir().unwrap();
        for cache in [None, Some(dir.path())] {
            let mut m = Model::new(cache);
            for round in 0..300 {
                (0..50).for_each(|_| m.change());
                let job = m.job();
                // Changes while a job runs win.
                (0..20).for_each(|_| m.change());
                if let Some(job) = job {
                    let moved = job.run();
                    (0..20).for_each(|_| m.change());
                    m.finish(moved);
                }
                if round % 10 == 0 {
                    m.check();
                }
            }
            m.settle();
            m.check();
            assert_eq!(m.in_files() > 0, cache.is_some());
            // About 20 KB are in use, after a megabyte was written.
            assert!(m.store.total < 100 << 10, "{}", m.store.total);
            assert!(files(dir.path()) < 20);
        }
        assert_eq!(files(dir.path()), 0, "no file is left behind");
    }

    #[test]
    fn payloads_move_when_the_setting_changes() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = Model::new(None);
        for cache in [Some(dir.path().to_path_buf()), None, Some(dir.path().join("a/b"))] {
            (0..2000).for_each(|_| m.change());
            m.store.keep_in(cache.clone());
            m.settle();
            m.check();
            let live: usize = m.slots.values().map(|(p, _)| p.len as usize).sum();
            assert_eq!(m.in_files() > live / 2, cache.is_some());
        }
    }

    #[test]
    fn payloads_stay_in_memory_without_a_cache() {
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("file");
        std::fs::write(&blocked, "").unwrap();
        let mut m = Model::new(Some(&blocked));
        (0..3000).for_each(|_| m.change());
        m.settle();
        m.check();
        assert!(m.store.failed() && m.in_files() == 0);
        // Once the cache works again, everything moves.
        std::fs::remove_file(&blocked).unwrap();
        m.store.failed = None;
        m.settle();
        m.check();
        assert!(m.in_files() > 0);
    }

    #[test]
    fn damage_in_a_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = Model::new(Some(dir.path()));
        (0..1000).for_each(|_| m.change());
        for f in std::fs::read_dir(dir.path()).unwrap() {
            let path = f.unwrap().path();
            let mut raw = std::fs::read(&path).unwrap();
            raw.iter_mut().step_by(50).for_each(|b| *b ^= 1);
            std::fs::write(&path, raw).unwrap();
        }
        let bad = m.slots.values().filter(|(p, _)| m.store.get(*p).is_err()).count();
        let mut together = 0;
        m.store.each(m.slots.values().copied(), &mut |_, raw| together += usize::from(raw.is_err()));
        assert!(bad > 50 && bad == together, "{bad} {together}");
        // Nothing is copied from there, and nothing is tried without end.
        (0..5000).for_each(|_| m.change());
        m.settle();
        assert!(m.job().is_none());
    }
}
