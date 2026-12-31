//! Vectors of one name, stored by slot. Quantized columns keep short codes in
//! memory and move the originals to a cache file. That file is
//! rebuilt at every start, so it needs no syncing and no recovery. Every vector in it
//! has a checksum.
use crate::codes::{Code, Coder, Query};
use crate::collection::{Params, Type};
use crate::distance::Distance;
use crate::hnsw::Hnsw;
use crate::ids::keep;
use crate::limits::{borrow, tick};
use crate::memory::{self, Pages, LARGE};
use std::borrow::Cow;
use std::collections::HashSet;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::Instant;

const CHUNK: usize = 1024;
/// Vectors in the file that are at most this far apart are read together.
const GAP: usize = 16 << 10;
/// Most bytes that are read or written together, unless a single vector has more.
const TOGETHER: usize = 1 << 20;
const MANY: usize = 4 << 20;

enum Rows {
    Memory(Vec<f32>),
    Half(Vec<half::f16>),
    Bytes(Vec<u8>),
    Cached,
    /// No slot of the chunk has a vector.
    Absent,
}

pub struct Column {
    pub params: Params,
    rows: Vec<Rows>,
    /// None if the originals are searched.
    coder: Option<Coder>,
    codes: Vec<Pages>,
    /// Rows in each of these.
    per: usize,
    /// A row on its way there.
    row: Vec<u8>,
    pub present: Vec<bool>,
    pub graph: Hnsw,
    pub indexed: usize,
    /// Slots below `indexed` that wait to be inserted: true if they are not in the
    /// graph at all, false if they only have few links.
    pub open: Vec<(u32, bool)>,
    /// `indexed` when the graph was stored last.
    pub stored: usize,
    cache: Option<Cache>,
    /// The cache could not be written; originals stay in memory from then on.
    cache_failed: bool,
    /// The graph was given up, so its file is of no use either.
    pub outdated: bool,
    /// Slots whose original is lost until the point is written again. Only codes are left.
    damaged: HashSet<u32>,
}

/// Why an original cannot be read.
#[derive(Clone, Debug, PartialEq)]
pub enum Broken {
    /// It is not what was written.
    Row,
    Read(String),
}

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Broken::Row => f.write_str("the vector cache is damaged; a restart fills it again"),
            Broken::Read(e) => write!(f, "the vector cache cannot be read: {e}"),
        }
    }
}

impl From<Broken> for String {
    fn from(b: Broken) -> String {
        b.to_string()
    }
}

/// What a column had before deleted points were left out. Freeing it takes a while, so that is
/// for a moment at which nobody waits.
#[derive(Default)]
pub struct Gone {
    rows: Vec<Rows>,
    codes: Vec<Pages>,
    graph: Option<Hnsw>,
    cache: Option<Cache>,
}

/// A chunk of originals that is lent or given away.
trait Chunk {
    type Of<T: 'static>: std::ops::Deref<Target = [T]>;
    fn floats(self) -> Self::Of<f32>;
    fn halves(self) -> Self::Of<half::f16>;
    fn bytes(self) -> Self::Of<u8>;
}

impl<'a> Chunk for &'a Rows {
    type Of<T: 'static> = &'a [T];
    fn floats(self) -> &'a [f32] {
        if let Rows::Memory(r) = self {
            r
        } else {
            &[]
        }
    }
    fn halves(self) -> &'a [half::f16] {
        if let Rows::Half(r) = self {
            r
        } else {
            &[]
        }
    }
    fn bytes(self) -> &'a [u8] {
        if let Rows::Bytes(r) = self {
            r
        } else {
            &[]
        }
    }
}

impl Chunk for Rows {
    type Of<T: 'static> = Vec<T>;
    fn floats(self) -> Vec<f32> {
        if let Rows::Memory(r) = self {
            r
        } else {
            Vec::new()
        }
    }
    fn halves(self) -> Vec<half::f16> {
        if let Rows::Half(r) = self {
            r
        } else {
            Vec::new()
        }
    }
    fn bytes(self) -> Vec<u8> {
        if let Rows::Bytes(r) = self {
            r
        } else {
            Vec::new()
        }
    }
}

struct Cache {
    file: File,
    path: PathBuf,
}

impl Drop for Cache {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Originals of a column after deleted ones were left out.
pub struct Tidied {
    left: Left,
    /// New slots of originals that are lost, and old ones of those that nobody knew of.
    damaged: HashSet<u32>,
    pub found: Vec<u32>,
    /// The rest, if there was room to make it beside the old one.
    aside: Option<Aside>,
}

/// What a column has without deleted points, made while searches go on in the old one.
struct Aside {
    /// None if the originals are not in memory.
    rows: Option<Vec<Rows>>,
    codes: Vec<Pages>,
    graph: Hnsw,
    /// Its nodes with few links.
    weak: Vec<u32>,
}

enum Left {
    /// With their new cache, and whether that could not be written any more.
    New(Vec<Rows>, Option<Cache>, bool),
    /// They are all in memory and stay there.
    Here,
}

impl Cache {
    /// Writes a full chunk of vectors.
    fn write(cache: &mut Option<Cache>, params: &Params, chunk: usize, rows: &[f32]) -> std::io::Result<()> {
        if cache.is_none() {
            std::fs::create_dir_all(&params.cache)?;
            let path = params.cache.join(uuid::Uuid::new_v4().to_string());
            let file = File::options().read(true).write(true).create_new(true).open(&path)?;
            *cache = Some(Cache { file, path });
        }
        let cache = cache.as_ref().expect("cache was just opened");
        let width = (params.size + 1) * 4;
        let many = (MANY / width).clamp(1, CHUNK);
        let mut raw = Vec::with_capacity(many * (params.size + 1));
        for (i, part) in rows.chunks(many * params.size).enumerate() {
            raw.clear();
            for row in part.chunks_exact(params.size) {
                raw.extend_from_slice(row);
                raw.push(f32::from_bits(crc32fast::hash(bytes_of(row))));
            }
            cache.file.write_all_at(bytes_of(&raw), ((chunk * CHUNK + i * many) * width) as u64)?;
        }
        Ok(())
    }
}

/// The numbers as they are in memory. Only this process reads the file, so their order of
/// bytes does not matter.
fn bytes_of(v: &[f32]) -> &[u8] {
    // SAFETY: every byte of a number is initialised, and bytes need no alignment.
    unsafe { std::slice::from_raw_parts(v.as_ptr().cast(), v.len() * 4) }
}

fn bytes_of_mut(v: &mut [f32]) -> &mut [u8] {
    // SAFETY: as above, and all patterns of bits are valid numbers.
    unsafe { std::slice::from_raw_parts_mut(v.as_mut_ptr().cast(), v.len() * 4) }
}

/// Reads only if that needs no request to the storage. Fails where the file system cannot
/// tell, as NFS.
fn read_if_there(file: &File, out: &mut [f32], at: usize) -> std::io::Result<bool> {
    let out = bytes_of_mut(out);
    let to = libc::iovec { iov_base: out.as_mut_ptr().cast(), iov_len: out.len() };
    let (file, none) = (file.as_raw_fd(), 0usize);
    // SAFETY: `to` is one valid part, and the system writes no more than its length.
    let n = unsafe { libc::syscall(libc::SYS_preadv2, file, &to, 1usize, at, none, libc::RWF_NOWAIT) };
    if n >= 0 {
        return Ok(n as usize == out.len());
    }
    match std::io::Error::last_os_error() {
        e if e.kind() == std::io::ErrorKind::WouldBlock => Ok(false),
        e => Err(e),
    }
}

/// The vector in a row of the file. Its checksum is at the end.
fn checked(row: &[f32]) -> Result<&[f32], Broken> {
    match row.split_last() {
        Some((sum, v)) if crc32fast::hash(bytes_of(v)) == sum.to_bits() => Ok(v),
        _ => Err(Broken::Row),
    }
}

/// Leaves out rows that are gone. One chunk at a time is copied, so that this needs hardly
/// any memory. Chunks without a vector are empty.
fn squeeze<T: Copy, C: std::ops::Deref<Target = [T]>>(
    chunks: impl Iterator<Item = C>,
    width: usize,
    moved: &[u32],
    present: &[bool],
    zero: T,
) -> Vec<Vec<T>> {
    let left = moved.iter().filter(|new| **new != u32::MAX).count();
    let mut out: Vec<Vec<T>> = (0..left.div_ceil(CHUNK)).map(|_| Vec::new()).collect();
    for ((chunk, moved), present) in chunks.zip(moved.chunks(CHUNK)).zip(present.chunks(CHUNK)) {
        for (i, new) in moved.iter().enumerate().filter(|(i, new)| **new != u32::MAX && present[*i]) {
            let (to, at) = (&mut out[*new as usize / CHUNK], *new as usize % CHUNK);
            if to.is_empty() {
                to.reserve_exact(CHUNK * width);
            }
            to.resize(at * width, zero);
            to.extend_from_slice(&chunk[i * width..][..width]);
        }
    }
    for (n, to) in out.iter_mut().enumerate().filter(|(_, to)| !to.is_empty()) {
        to.resize((left - n * CHUNK).min(CHUNK) * width, zero);
    }
    out
}

/// Appends the code of a slot, or room for none.
fn add_code(codes: &mut Vec<Pages>, per: usize, slot: usize, width: usize, code: Option<&[u8]>) {
    if slot.is_multiple_of(per) {
        codes.push(Pages::new(per * width));
    }
    let last = codes.last_mut().expect("the first one opens a chunk");
    match code {
        Some(code) => last.push(code),
        None => last.skip(width),
    }
    if (slot + 1).is_multiple_of(per) {
        last.join();
    }
}

/// Room for a chunk that has zeros up to some place.
fn begun<T: Copy>(size: usize, at: usize, zero: T) -> Vec<T> {
    let mut v = Vec::with_capacity(CHUNK * size);
    v.resize(at * size, zero);
    v
}

/// Originals on their way to new slots.
struct Packer<'a> {
    from: &'a Column,
    /// Number of slots in the end.
    left: usize,
    to: Vec<Rows>,
    /// The chunk after these. Empty as long as it has no vector.
    now: Vec<f32>,
    cache: Option<Cache>,
    /// The cache cannot be written.
    full: bool,
    /// Nothing has to be copied, see `Left`.
    here: bool,
}

impl Packer<'_> {
    fn close(&mut self) -> Result<(), String> {
        let (size, at) = (self.from.params.size, self.to.len());
        if self.now.is_empty() {
            self.to.push(Rows::Absent);
            return Ok(());
        }
        let rows = self.left - at * CHUNK;
        self.now.resize(rows.min(CHUNK) * size, 0.0);
        if rows > CHUNK && !self.full {
            match Cache::write(&mut self.cache, &self.from.params, at, &self.now) {
                Ok(()) => {
                    self.to.push(Rows::Cached);
                    self.now.clear();
                    return Ok(());
                }
                Err(_) if !self.from.in_file() => {
                    self.here = true;
                    return Ok(());
                }
                Err(e) if memory::short(rows * size * 4).is_some() => {
                    return Err(format!("the vector cache cannot be written, and memory is short: {e}"));
                }
                Err(e) => eprintln!("vector cache: {e}; keeping original vectors in memory"),
            }
            self.full = true;
        }
        self.to.push(Rows::Memory(std::mem::take(&mut self.now)));
        Ok(())
    }

    /// Adds a vector, or zeros for one that is lost.
    fn add(&mut self, slot: usize, row: Option<&[f32]>) -> Result<(), String> {
        while slot / CHUNK > self.to.len() && !self.here {
            self.close()?;
        }
        let size = self.from.params.size;
        if self.now.capacity() == 0 {
            self.now.reserve_exact(CHUNK * size);
        }
        self.now.resize(slot % CHUNK * size, 0.0);
        match row {
            Some(row) => self.now.extend_from_slice(row),
            None => self.now.resize((slot % CHUNK + 1) * size, 0.0),
        }
        Ok(())
    }
}

impl Column {
    /// Without vectors.
    pub fn new(params: Params) -> Column {
        let graph = Hnsw::new(params.m, params.ef_construct);
        let coder = (params.bits > 0).then(|| {
            let middle = if params.kind == Type::Bytes { 127.5 } else { 0.0 };
            Coder::new(params.size, params.bits, middle, params.distance == Distance::Cosine)
        });
        Column {
            per: coder.as_ref().map_or(1, |c| (LARGE / c.row()).max(1)),
            coder,
            params,
            rows: Vec::new(),
            codes: Vec::new(),
            row: Vec::new(),
            present: Vec::new(),
            graph,
            indexed: 0,
            open: Vec::new(),
            stored: 0,
            cache: None,
            cache_failed: false,
            outdated: false,
            damaged: HashSet::new(),
        }
    }

    /// Bytes in memory for each vector under these settings, without the search index.
    pub fn cost(params: &Params) -> usize {
        if params.bits > 0 {
            let middle = if params.kind == Type::Bytes { 1.0 } else { 0.0 };
            return Coder::new(params.size, params.bits, middle, params.distance == Distance::Cosine).row();
        }
        params.size
            * match params.kind {
                Type::Full => 4,
                Type::Half => 2,
                Type::Bytes => 1,
            }
    }

    /// Gives the graph up. Searches compare everything until there is a new one.
    pub fn forget_graph(&mut self) {
        self.graph = Hnsw::new(self.params.m, self.params.ef_construct);
        (self.indexed, self.stored, self.outdated) = (0, 0, true);
        self.open.clear();
    }

    /// Whether originals are in a file, so that reading them can fail.
    pub fn in_file(&self) -> bool {
        self.rows.iter().any(|r| matches!(r, Rows::Cached))
    }

    /// Whether some originals cannot be read, or perhaps not.
    pub fn is_unsure(&self) -> bool {
        self.in_file() || !self.damaged.is_empty()
    }

    /// Slots from this one on, without chunks that have no vector. Those need no memory.
    pub fn used_slots(&self, from: usize) -> usize {
        let chunks = self.rows.iter().skip(from / CHUNK).filter(|r| !matches!(r, Rows::Absent));
        (chunks.count() * CHUNK).min(self.present.len() - from)
    }

    /// Bytes that the search index will need for vectors that are not in it.
    pub fn expected(&self) -> usize {
        match self.params.m {
            0 => 0,
            m => Hnsw::estimate(m, self.used_slots(self.indexed)),
        }
    }

    /// Appends the vector of the next slot, or none.
    pub fn push(&mut self, v: Option<&[f32]>) {
        let (size, at) = (self.params.size, self.present.len() % CHUNK);
        if at == 0 {
            self.move_to_cache();
            self.rows.push(Rows::Absent);
        }
        let last = self.rows.last_mut().expect("the first one opens a chunk");
        if let (Some(_), Rows::Absent) = (v, &*last) {
            *last = match self.params.kind {
                Type::Half if self.coder.is_none() => Rows::Half(begun(size, at, half::f16::ZERO)),
                Type::Bytes if self.coder.is_none() => Rows::Bytes(begun(size, at, 0)),
                _ => Rows::Memory(begun(size, at, 0.0)),
            };
        }
        let end = (at + 1) * size;
        match (last, v) {
            (Rows::Memory(last), Some(row)) => last.extend_from_slice(row),
            (Rows::Half(last), Some(row)) => last.extend(row.iter().map(|x| half::f16::from_f32(*x))),
            (Rows::Bytes(last), Some(row)) => last.extend(row.iter().map(|x| *x as u8)),
            (Rows::Memory(last), None) => last.resize(end, 0.0),
            (Rows::Half(last), None) => last.resize(end, half::f16::ZERO),
            (Rows::Bytes(last), None) => last.resize(end, 0),
            _ => {}
        }
        if let Some(c) = &self.coder {
            self.row.clear();
            v.into_iter().for_each(|row| c.store(row, &mut self.row));
            let code = v.map(|_| &self.row[..]);
            add_code(&mut self.codes, self.per, self.present.len(), c.row(), code);
        }
        self.present.push(v.is_some());
    }

    /// A column for points that have no such vector so far.
    pub fn absent(params: Params, slots: usize) -> Column {
        let mut c = Column::new(params);
        (0..slots).for_each(|_| c.push(None));
        c
    }

    /// The same vectors under other settings. Fails if one of them cannot be read, or if they
    /// would have to stay in memory because the cache cannot be written. Only those in use count.
    pub fn changed(&self, params: Params, used: impl Fn(u32) -> bool) -> Result<Column, String> {
        let mut c = Column::new(params);
        for slot in 0..self.present.len() {
            let there = self.present[slot] && used(slot as u32);
            let row = there.then(|| self.try_at(slot as u32)).transpose()?;
            c.push(row.as_deref());
            if c.cache_failed && !self.cache_failed {
                return Err("the vector cache cannot be written, see the log".into());
            }
        }
        Ok(c)
    }

    /// The same for vectors that are all in memory, which cannot fail. Memory for both forms
    /// is not needed at any time.
    pub fn change(&mut self, params: Params) {
        let mut c = Column::new(params);
        self.forget_graph();
        for slot in 0..self.present.len() {
            let row = self.present[slot].then(|| self.at(slot as u32));
            c.push(row.as_deref());
            if (slot + 1).is_multiple_of(CHUNK) {
                self.rows[slot / CHUNK] = Rows::Absent;
            }
        }
        *self = c;
    }

    /// Writes the newest full chunk to the cache file.
    fn move_to_cache(&mut self) {
        if self.coder.is_none() || self.cache_failed {
            return;
        }
        let at = self.rows.len().wrapping_sub(1);
        let Some(Rows::Memory(rows)) = self.rows.last() else { return };
        match Cache::write(&mut self.cache, &self.params, at, rows) {
            Ok(()) => self.rows[at] = Rows::Cached,
            Err(e) => {
                eprintln!("vector cache: {e}; keeping original vectors in memory");
                self.cache_failed = true;
            }
        }
    }

    /// Bytes of a vector in the file.
    fn width(&self) -> usize {
        (self.params.size + 1) * 4
    }

    /// Reads rows with their checksums.
    fn read(&self, slot: usize, rows: usize, out: &mut Vec<f32>) -> Result<(), Broken> {
        let start = Instant::now();
        out.resize(rows * (self.params.size + 1), 0.0);
        let cache = self.cache.as_ref().ok_or_else(|| Broken::Read("there is no file".into()))?;
        let done = cache.file.read_exact_at(bytes_of_mut(out), (slot * self.width()) as u64);
        tick(1 + start.elapsed().as_nanos() as usize / 100);
        done.map_err(|e| Broken::Read(e.to_string()))
    }

    fn row_of<'a>(&self, slot: u32, row: &'a [f32]) -> Result<&'a [f32], Broken> {
        if self.damaged.contains(&slot) {
            return Err(Broken::Row);
        }
        checked(row)
    }

    fn is_cached(&self, slot: u32) -> bool {
        matches!(self.rows[slot as usize / CHUNK], Rows::Cached)
    }

    /// The original vector, or why it cannot be read.
    pub fn try_at(&self, slot: u32) -> Result<Cow<'_, [f32]>, Broken> {
        if self.damaged.contains(&slot) {
            return Err(Broken::Row);
        }
        let (slot, size) = (slot as usize, self.params.size);
        Ok(match &self.rows[slot / CHUNK] {
            Rows::Memory(rows) => Cow::Borrowed(&rows[slot % CHUNK * size..][..size]),
            Rows::Half(rows) => {
                Cow::Owned(rows[slot % CHUNK * size..][..size].iter().map(|x| x.to_f32()).collect())
            }
            Rows::Bytes(rows) => {
                Cow::Owned(rows[slot % CHUNK * size..][..size].iter().map(|x| *x as f32).collect())
            }
            Rows::Cached => {
                let mut row = Vec::with_capacity(size + 1);
                self.read(slot, 1, &mut row)?;
                checked(&row)?;
                row.pop();
                Cow::Owned(row)
            }
            Rows::Absent => Cow::Owned(vec![0.0; size]),
        })
    }

    /// The original vector in a slot. Fails the request if it cannot be read.
    pub fn at(&self, slot: u32) -> Cow<'_, [f32]> {
        // The request fails, and the log says why.
        self.try_at(slot).unwrap_or_else(|e| panic!("{e}"))
    }

    /// Calls `f` with the original vectors of a few slots, in any order. All that are in the
    /// file are asked for at once, so that slow storage is waited for only once.
    pub fn few(&self, slots: &[u32], mut f: impl FnMut(u32, &[f32])) {
        let (mut cached, here): (Vec<u32>, Vec<u32>) = slots.iter().partition(|s| self.is_cached(**s));
        here.into_iter().for_each(|s| f(s, &self.at(s)));
        cached.sort_unstable();
        let width = self.width();
        let near = |a: &u32, b: &u32| (b - a) as usize * width <= GAP;
        let mut groups: Vec<&[u32]> = Vec::new();
        for mut run in cached.chunk_by(near) {
            while let Some(first) = run.first() {
                let fits = run.partition_point(|s| (s - first + 1) as usize * width <= TOGETHER).max(1);
                let (group, others) = run.split_at(fits);
                groups.push(group);
                run = others;
            }
        }
        let range = |g: &[u32]| (g[0] as usize, (g[g.len() - 1] - g[0]) as usize + 1);
        let (mut raw, one) = (Vec::new(), self.params.size + 1);
        let mut give = |g: &[u32], raw: &[f32]| {
            for s in g {
                let row = self.row_of(*s, &raw[(*s - g[0]) as usize * one..][..one]);
                f(*s, row.unwrap_or_else(|e| panic!("{e}")));
            }
        };
        let Some(cache) = &self.cache else { return };
        // What the system has in memory needs no request.
        let (mut later, mut knows) = (Vec::new(), groups.len() > 1);
        for g in groups {
            let (from, rows) = range(g);
            raw.resize(rows * one, 0.0);
            let there = if knows { read_if_there(&cache.file, &mut raw, from * width) } else { Ok(false) };
            knows &= there.is_ok();
            match there {
                Ok(true) => give(g, &raw),
                _ => later.push(g),
            }
        }
        if later.len() > 1 {
            for g in &later {
                let (from, rows) = range(g);
                let (at, len) = ((from * width) as i64, (rows * width) as i64);
                // SAFETY: this is only a hint, and the file is open.
                unsafe { libc::posix_fadvise(cache.file.as_raw_fd(), at, len, libc::POSIX_FADV_WILLNEED) };
            }
        }
        for g in later {
            let (from, rows) = range(g);
            self.read(from, rows, &mut raw).unwrap_or_else(|e| panic!("{e}"));
            give(g, &raw);
        }
    }

    /// Calls `f` with the original vectors. `slots` must be ascending, so that
    /// neighbouring rows are read together.
    pub fn each(&self, slots: impl Iterator<Item = u32>, mut f: impl FnMut(u32, &[f32])) {
        self.try_each(slots, |s, row| match row {
            Ok(row) => f(s, row),
            Err(e) => panic!("{e}"),
        });
    }

    /// The same, but goes on after vectors that cannot be read.
    pub fn try_each(&self, slots: impl Iterator<Item = u32>, mut f: impl FnMut(u32, Result<&[f32], Broken>)) {
        let mut slots = slots.peekable();
        let (mut raw, one) = (Vec::new(), self.params.size + 1);
        // Rows that are read together. Their number divides a chunk.
        let many = (MANY / self.width()).clamp(1, CHUNK).next_power_of_two().min(CHUNK);
        let mut held = None;
        while let Some(first) = slots.next() {
            let part = first as usize / many;
            let mut group = vec![first];
            while let Some(s) = slots.next_if(|s| *s as usize / many == part) {
                group.push(s);
            }
            if !self.is_cached(first) || group.len() < many.min(32) {
                for s in group {
                    match self.try_at(s) {
                        Ok(row) => f(s, Ok(&row)),
                        Err(e) => f(s, Err(e)),
                    }
                }
                continue;
            }
            held = held.or_else(|| borrow(many * self.width()));
            let done = self.read(part * many, many, &mut raw);
            for s in group {
                let row = done.clone();
                let row = row.and_then(|()| self.row_of(s, &raw[s as usize % many * one..][..one]));
                f(s, row);
            }
        }
    }

    /// The first step to leave out slots: a new file without them. `moved` has the new number
    /// of every slot. Nothing has changed yet, so this may fail. Where the cache cannot be
    /// written, vectors stay in memory, if there is enough. A damaged one stays damaged.
    pub fn tidy(&self, moved: &[u32]) -> Result<Tidied, String> {
        let new = |old: &u32| Some(moved[*old as usize]).filter(|new| *new != u32::MAX);
        let mut damaged: HashSet<u32> = self.damaged.iter().filter_map(new).collect();
        let mut found = Vec::new();
        if self.coder.is_none() {
            return Ok(Tidied { left: Left::Here, damaged, found, aside: None });
        }
        let left = moved.iter().filter(|new| **new != u32::MAX).count();
        let (to, now, cache) = (Vec::new(), Vec::new(), None);
        let mut p = Packer { from: self, left, to, now, cache, full: false, here: false };
        let mut done = Ok(());
        // Nothing more has to be read after a failure.
        let end = std::cell::Cell::new(false);
        let some = (0..moved.len() as u32).filter(|old| self.present[*old as usize] && new(old).is_some());
        let some = some.take_while(|_| !end.get());
        self.try_each(some, |old, row| {
            if done.is_err() || p.here {
                return;
            }
            let slot = moved[old as usize];
            let row = match row {
                Ok(row) => Some(row),
                Err(Broken::Row) => {
                    if damaged.insert(slot) {
                        found.push(old);
                    }
                    None
                }
                Err(e) => {
                    end.set(true);
                    return done = Err(e.into());
                }
            };
            done = p.add(slot as usize, row);
            end.set(done.is_err() || p.here);
        });
        done?;
        while p.to.len() < left.div_ceil(CHUNK) && !p.here {
            p.close()?;
        }
        let left = if p.here { Left::Here } else { Left::New(p.to, p.cache, p.full) };
        Ok(Tidied { left, damaged, found, aside: None })
    }

    /// Bytes that `aside` needs for so many points.
    pub fn aside_cost(&self, points: usize) -> usize {
        let row = match self.params.kind {
            _ if self.in_file() => 0,
            Type::Full => 4,
            Type::Half => 2,
            Type::Bytes => 1,
        } * self.params.size;
        let code = self.coder.as_ref().map_or(0, Coder::row);
        let graph = if self.graph.len() == 0 { 0 } else { Hnsw::estimate(self.params.m, points) };
        points * (row + code) + graph
    }

    /// Makes codes, graph and originals without the deleted points as well, so that `renumber`
    /// only has to put them in place. For a moment they are there twice.
    pub fn aside(&self, moved: &[u32], tidied: &mut Tidied) {
        let codes =
            self.coder.as_ref().map_or(Vec::new(), |c| self.codes_without(c, moved, self.codes.iter()));
        let rows = match &tidied.left {
            Left::New(..) => None,
            Left::Here => Some(self.rows_without(self.rows.iter(), moved)),
        };
        let (graph, weak) = self.graph.renumbered(moved);
        tidied.aside = Some(Aside { rows, codes, graph, weak });
    }

    fn codes_without<C>(&self, coder: &Coder, moved: &[u32], old: impl Iterator<Item = C>) -> Vec<Pages>
    where
        C: std::borrow::Borrow<Pages>,
    {
        let (row, mut codes) = (coder.row(), Vec::new());
        let all = moved.chunks(self.per).zip(self.present.chunks(self.per));
        for (chunk, (moved, present)) in old.zip(all) {
            let chunk: &[u8] = chunk.borrow();
            for (i, new) in moved.iter().enumerate().filter(|(_, new)| **new != u32::MAX) {
                let code = present[i].then(|| &chunk[i * row..][..row]);
                add_code(&mut codes, self.per, *new as usize, row, code);
            }
        }
        codes
    }

    /// Originals in memory without those of deleted points. Chunks that are given away are freed
    /// one after the other.
    fn rows_without<R: Chunk>(&self, old: impl Iterator<Item = R>, moved: &[u32]) -> Vec<Rows> {
        macro_rules! squeezed {
            ($kind:ident, $take:ident, $zero:expr) => {{
                let all = squeeze(old.map(R::$take), self.params.size, moved, &self.present, $zero);
                all.into_iter().map(|r| if r.is_empty() { Rows::Absent } else { Rows::$kind(r) }).collect()
            }};
        }
        match self.params.kind {
            Type::Half if self.coder.is_none() => squeezed!(Half, halves, half::f16::ZERO),
            Type::Bytes if self.coder.is_none() => squeezed!(Bytes, bytes, 0),
            _ => squeezed!(Memory, floats, 0.0),
        }
    }

    /// The second step, which cannot fail. Returns what is not needed any more.
    pub fn renumber(&mut self, moved: &[u32], tidied: Tidied) -> Gone {
        let Tidied { left, damaged, aside, .. } = tidied;
        self.damaged = damaged;
        let mut gone = Gone::default();
        let (rows, weak) = match aside {
            Some(new) => {
                gone.codes = std::mem::replace(&mut self.codes, new.codes);
                gone.graph = Some(std::mem::replace(&mut self.graph, new.graph));
                (new.rows, new.weak)
            }
            None => {
                let old = std::mem::take(&mut self.codes).into_iter();
                self.codes = self.coder.as_ref().map_or(Vec::new(), |c| self.codes_without(c, moved, old));
                (None, self.graph.renumber(moved))
            }
        };
        if let Left::New(rows, cache, full) = left {
            gone.rows = std::mem::replace(&mut self.rows, rows);
            gone.cache = std::mem::replace(&mut self.cache, cache);
            self.cache_failed = full;
        } else {
            self.cache_failed = self.coder.is_some();
            let old = std::mem::take(&mut self.rows);
            self.rows = match rows {
                Some(new) => {
                    gone.rows = old;
                    new
                }
                None => self.rows_without(old.into_iter(), moved),
            };
        }
        keep(&mut self.present, moved);
        let new = |s: u32| Some(moved[s as usize]).filter(|n| *n != u32::MAX);
        self.indexed = moved[..self.indexed].iter().filter(|n| **n != u32::MAX).count();
        // The file has links to points that are gone, and would lose them at the next start.
        self.stored = 0;
        let open = std::mem::take(&mut self.open);
        self.open = open.into_iter().filter_map(|(s, missing)| Some((new(s)?, missing))).collect();
        let known: HashSet<u32> = self.open.iter().map(|o| o.0).collect();
        // Only vectors that should be in the graph count. Other slots have no links either.
        let inside = |s: &u32| (*s as usize) < self.indexed && self.present[*s as usize];
        let weak: Vec<u32> = weak.into_iter().filter(|s| inside(s) && !known.contains(s)).collect();
        self.open.extend(weak.into_iter().map(|s| (s, false)));
        let missing = self.open.iter().filter(|o| o.1 && inside(&o.0)).count();
        let nodes = (0..self.indexed as u32).filter(inside).count() - missing;
        let weak = self.open.iter().filter(|o| !o.1).map(|o| o.0).collect();
        if !self.graph.restored(&weak, nodes) && self.indexed > 0 {
            // Searches could miss too much until all of these are inserted again.
            self.forget_graph();
        }
        gone
    }

    fn code<'a>(&'a self, c: &Coder, slot: u32) -> Code<'a> {
        let (slot, row) = (slot as usize, c.row());
        c.read(&self.codes[slot / self.per][slot % self.per * row..][..row])
    }

    /// Similarity of a vector with an original in memory, without a copy where
    /// possible.
    fn plain(&self, q: &[f32], slot: u32) -> f32 {
        thread_local! {
            static ROW: std::cell::RefCell<Vec<f32>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        let (at, size, metric) = (slot as usize, self.params.size, self.params.distance);
        let range = at % CHUNK * size..(at % CHUNK + 1) * size;
        match &self.rows[at / CHUNK] {
            Rows::Memory(rows) => metric.sim(q, &rows[range]),
            Rows::Half(rows) => ROW.with_borrow_mut(|row| {
                row.resize(size, 0.0);
                half::slice::HalfFloatSliceExt::convert_to_f32_slice(&rows[range], row);
                metric.sim(q, row)
            }),
            Rows::Bytes(rows) => ROW.with_borrow_mut(|row| {
                row.clear();
                row.extend(rows[range].iter().map(|x| *x as f32));
                metric.sim(q, row)
            }),
            _ => metric.sim(q, &self.at(slot)),
        }
    }

    /// Compares a vector with stored ones: with their codes if there are any.
    pub fn compare<'a>(&'a self, q: &'a [f32]) -> impl Fn(u32) -> f32 + 'a {
        let code: Option<(&Coder, Query)> = self.coder.as_ref().map(|c| (c, c.query(q)));
        move |s| match &code {
            Some((c, q)) => c.near(self.params.distance, q, self.code(c, s)),
            None => self.plain(q, s),
        }
    }

    /// Puts a vector into the index.
    pub fn insert(&self, slot: u32) {
        let sim = |a: u32, b: u32| self.sim(a, b);
        match self.try_at(slot) {
            Ok(own) => self.graph.insert(slot, &self.compare(&own), &sim),
            // Its code is less exact, but always there.
            Err(_) => self.graph.insert(slot, &|other| self.sim(slot, other), &sim),
        }
    }

    /// Gives a node of the index new links in the place of those to points that are `gone`.
    pub fn mend(&self, slot: u32, gone: &impl Fn(u32) -> bool) {
        let sim = |a: u32, b: u32| self.sim(a, b);
        match self.try_at(slot) {
            Ok(own) => self.graph.mend(slot, gone, &self.compare(&own), &sim),
            Err(_) => self.graph.mend(slot, gone, &|other| self.sim(slot, other), &sim),
        }
    }

    /// Similarity of two stored vectors as the index sees it.
    pub fn sim(&self, a: u32, b: u32) -> f32 {
        match &self.coder {
            Some(c) => c.sim(self.params.distance, self.code(c, a), self.code(c, b)),
            None => self.plain(&self.at(a), b),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(bits: u8, kind: Type, cache: PathBuf) -> Params {
        let (size, distance) = (12, Distance::Dot);
        Params {
            size,
            distance,
            m: 4,
            ef_construct: 20,
            full_scan: 0,
            multi: false,
            bits,
            small: false,
            kind,
            cache,
        }
    }

    fn row(i: u32) -> Vec<f32> {
        (0..12).map(|d| (i * 7 + d) as f32 % 251.0).collect()
    }

    fn check(c: &Column, right: &[Option<u32>]) {
        assert_eq!(c.present.len(), right.len());
        let right = |s: u32| right[s as usize].map_or(vec![0.0; 12], row);
        for s in (0..c.present.len() as u32).step_by(7) {
            assert_eq!(*c.at(s), right(s), "{s}");
        }
        let (mut seen, some) = (0, [5000, 3, 1025, 1024, 2, 1023, 900, 4]);
        c.few(&some, |s, row| {
            assert_eq!(row, right(s));
            seen += 1;
        });
        assert_eq!(seen, some.len());
        c.each((0..c.present.len() as u32).filter(|s| s % 5 > 0), |s, row| assert_eq!(row, right(s)));
        if c.params.bits == 8 {
            for s in (0..c.present.len() as u32).step_by(111).filter(|s| c.present[*s as usize]) {
                let (near, real) = (c.compare(&row(9))(s), Distance::Dot.sim(&row(9), &right(s)));
                assert!((near - real).abs() <= 0.02 * real.abs(), "{near} {real}");
            }
        }
    }

    #[test]
    fn vectors_stay_the_same_through_every_change() {
        let dir = tempfile::tempdir().unwrap();
        // Without deleted points, everything is made beside the old column or in place.
        let ways = [Type::Full, Type::Half, Type::Bytes].into_iter().flat_map(|k| [(k, true), (k, false)]);
        for (kind, beside) in ways {
            for bits in [0, 1, 8] {
                let new = |bits| params(bits, kind, dir.path().to_path_buf());
                // At first, no point had this vector.
                let mut c = Column::absent(new(bits), 3000);
                let mut right: Vec<Option<u32>> = vec![None; 3000];
                for i in 0..6000 {
                    let one = (i % 10 > 0).then_some(i);
                    c.push(one.map(row).as_deref());
                    right.push(one);
                }
                check(&c, &right);
                c.graph.grow(9000);
                (0..9000).filter(|s| c.present[*s as usize]).for_each(|s| c.insert(s));
                (c.indexed, c.stored, c.open) = (9000, 9000, vec![(8, false), (3001, false), (4500, true)]);
                let mut next = 0;
                let moved: Vec<u32> = (0..9000)
                    .map(|s| {
                        if s % 3 == 0 {
                            return u32::MAX;
                        }
                        next += 1;
                        next - 1
                    })
                    .collect();
                let mut tidied = c.tidy(&moved).unwrap();
                if beside {
                    c.aside(&moved, &mut tidied);
                }
                c.renumber(&moved, tidied);
                right = right.into_iter().enumerate().filter(|(s, _)| s % 3 > 0).map(|(_, r)| r).collect();
                check(&c, &right);
                assert_eq!((c.indexed, c.stored, c.graph.len()), (6000, 0, 6000));
                assert_eq!(c.open[..2], [(5, false), (2000, false)]);
                for i in 0..2000 {
                    c.push(Some(&row(i)));
                    right.push(Some(i));
                }
                check(&c, &right);
                for bits in [8, 4, 0, 2] {
                    if c.in_file() {
                        c = c.changed(new(bits), |_| true).unwrap();
                    } else {
                        c.change(new(bits));
                    }
                    check(&c, &right);
                    assert_eq!((c.indexed, c.graph.len()), (0, 0));
                }
            }
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "no file is left behind");
    }

    #[test]
    fn deleted_vectors_go_even_if_the_cache_cannot_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let (path, away) = (dir.path().join("cache"), dir.path().join("away"));
        // The originals are in the file, or already in memory for the same reason.
        for blocked in [false, true] {
            if blocked {
                std::fs::write(&path, "").unwrap();
            }
            let mut c = Column::new(params(8, Type::Full, path.clone()));
            (0..12_000).for_each(|i| c.push(Some(&row(i))));
            if !blocked {
                std::fs::rename(&path, &away).unwrap();
                std::fs::write(&path, "").unwrap();
            }
            let moved: Vec<u32> = (0..12_000).map(|s| if s % 2 == 0 { s / 2 } else { u32::MAX }).collect();
            let tidied = c.tidy(&moved).expect("they stay in memory");
            c.renumber(&moved, tidied);
            let mut right: Vec<Option<u32>> = (0..6000).map(|s| Some(s * 2)).collect();
            check(&c, &right);
            assert!(c.cache_failed);
            for i in 0..4000 {
                c.push(Some(&row(i)));
                right.push(Some(i));
            }
            check(&c, &right);
            std::fs::remove_file(&path).unwrap();
        }
    }

    /// Many points can be without a vector that was added later.
    #[test]
    fn slots_without_a_vector_take_no_room() {
        let dir = tempfile::tempdir().unwrap();
        let none = |c: &Column| c.rows.iter().filter(|r| matches!(r, Rows::Absent)).count();
        for kind in [Type::Full, Type::Half, Type::Bytes] {
            for bits in [0, 8] {
                let new = |bits| params(bits, kind, dir.path().to_path_buf());
                let mut c = Column::absent(new(bits), 3000);
                (0..6000).for_each(|_| c.push(None));
                let mut right: Vec<Option<u32>> = vec![None; 9000];
                // Chunks 8 and 9 have some, the first one not from its start.
                for i in 0..1100 {
                    c.push(Some(&row(i)));
                    right.push(Some(i));
                }
                (0..4000).for_each(|_| c.push(None));
                right.resize(14_100, None);
                assert_eq!((c.rows.len(), none(&c)), (14, 12), "{kind:?} {bits}");
                check(&c, &right);
                let moved: Vec<u32> =
                    (0..14_100).map(|s| if s % 2 == 0 { s / 2 } else { u32::MAX }).collect();
                let tidied = c.tidy(&moved).unwrap();
                c.renumber(&moved, tidied);
                right = right.into_iter().step_by(2).collect();
                assert_eq!((c.rows.len(), none(&c)), (7, 6), "{kind:?} {bits}");
                check(&c, &right);
                let next = new(if bits == 0 { 8 } else { 0 });
                if c.in_file() {
                    c = c.changed(next, |_| true).unwrap();
                } else {
                    c.change(next);
                }
                assert_eq!((c.rows.len(), none(&c)), (7, 6), "{kind:?} {bits}");
                check(&c, &right);
                (0..700).for_each(|i| {
                    c.push(Some(&row(i)));
                    right.push(Some(i));
                });
                check(&c, &right);
            }
        }
    }

    /// Nobody checked whether there is memory for all originals.
    #[test]
    fn other_codes_need_a_cache_that_can_be_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache");
        let mut c = Column::new(params(8, Type::Full, path.clone()));
        (0..5000).for_each(|i| c.push(Some(&row(i))));
        std::fs::rename(&path, dir.path().join("away")).unwrap();
        std::fs::write(&path, "").unwrap();
        assert!(c.changed(params(4, Type::Full, path.clone()), |_| true).is_err());
        assert!(c.changed(params(0, Type::Full, path), |_| true).is_ok(), "without codes, there is no file");
    }

    /// With wide vectors, a few hundred of them need more memory than a request may have.
    #[test]
    fn reading_many_vectors_counts_as_memory() {
        use crate::limits::{borrow, run, ALONE};
        let _alone = ALONE.lock();
        let dir = tempfile::tempdir().unwrap();
        let wide = Params { size: 4096, ..params(1, Type::Full, dir.path().to_path_buf()) };
        let mut c = Column::new(wide);
        (0..1030).for_each(|i| c.push(Some(&vec![i as f32; 4096])));
        let read = || {
            run(true, || {
                let mut n = 0;
                c.each(0..1030, |s, row| n += u32::from(row[9] == s as f32));
                Ok(n)
            })
            .0
        };
        assert_eq!(read().unwrap(), 1030);
        let (busy, _held) = run(true, || {
            let _kept = (borrow(200 << 20), borrow(100 << 20));
            Ok(std::thread::scope(|s| s.spawn(read).join().unwrap()))
        });
        assert!(busy.unwrap().is_err(), "all the memory for readers is in use");
    }

    #[test]
    fn a_damaged_file_is_noticed() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = Column::new(params(8, Type::Full, dir.path().to_path_buf()));
        (0..3000).for_each(|i| c.push(Some(&row(i))));
        let path = std::fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap().path();
        let mut raw = std::fs::read(&path).unwrap();
        raw[52 * 77 + 5] ^= 1;
        std::fs::write(&path, raw).unwrap();
        assert!(c.try_at(76).is_ok() && c.try_at(77).is_err() && c.try_at(78).is_ok());
        let mut bad = Vec::new();
        c.try_each(0..3000, |s, row| bad.extend(row.is_err().then_some(s)));
        assert_eq!(bad, [77]);
        // It moves as a damaged one, and the index gets the vector from its code.
        let moved: Vec<u32> = (0..3000).collect();
        assert_eq!(c.tidy(&moved).unwrap().found, [77]);
        c.graph.grow(3000);
        (0..3000).for_each(|s| c.insert(s));
        assert!(!c.graph.node(77).1[0].is_empty());
        let other = |bits| params(bits, Type::Full, dir.path().to_path_buf());
        assert!(c.changed(other(1), |_| true).is_err() && c.changed(other(0), |_| true).is_err());
        assert!(c.changed(other(1), |s| s != 77).is_ok(), "a deleted point does not matter");
        assert!(c.present.len() == 3000 && *c.at(76) == row(76));
    }
}
