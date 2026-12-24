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
pub struct Tidied(Left);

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
fn checked(row: &[f32]) -> Result<&[f32], String> {
    match row.split_last() {
        Some((sum, v)) if crc32fast::hash(bytes_of(v)) == sum.to_bits() => Ok(v),
        _ => Err("the vector cache is damaged; a restart fills it again".into()),
    }
}

/// Leaves out rows that are gone. One chunk at a time is copied, so that this needs hardly
/// any memory.
fn squeeze<T: Copy + Default>(chunks: Vec<Vec<T>>, width: usize, moved: &[u32], none: &[T]) -> Vec<Vec<T>> {
    let mut out: Vec<Vec<T>> = Vec::new();
    for (chunk, moved) in chunks.into_iter().zip(moved.chunks(CHUNK)) {
        for (i, new) in moved.iter().enumerate().filter(|(_, new)| **new != u32::MAX) {
            if (*new as usize).is_multiple_of(CHUNK) {
                out.push(Vec::with_capacity(CHUNK * width));
            }
            let row = if chunk.is_empty() { none } else { &chunk[i * width..][..width] };
            out.last_mut().expect("the first one opens a chunk").extend_from_slice(row);
        }
    }
    out
}

/// Appends the code of a slot.
fn add_code(codes: &mut Vec<Pages>, per: usize, slot: usize, code: &[u8]) {
    if slot.is_multiple_of(per) {
        codes.push(Pages::new(per * code.len()));
    }
    let last = codes.last_mut().expect("the first one opens a chunk");
    last.push(code);
    if (slot + 1).is_multiple_of(per) {
        last.join();
    }
}

impl Column {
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

    /// Bytes that the search index will need for vectors that are not in it.
    pub fn expected(&self) -> usize {
        match self.params.m {
            0 => 0,
            m => Hnsw::estimate(m, self.present.len().saturating_sub(self.graph.len())),
        }
    }

    pub fn push(&mut self, v: Option<&[f32]>) {
        let size = self.params.size;
        if self.present.len().is_multiple_of(CHUNK) {
            self.move_to_cache();
            self.rows.push(match self.params.kind {
                Type::Half if self.coder.is_none() => Rows::Half(Vec::with_capacity(CHUNK * size)),
                Type::Bytes if self.coder.is_none() => Rows::Bytes(Vec::with_capacity(CHUNK * size)),
                _ => Rows::Memory(Vec::with_capacity(CHUNK * size)),
            });
        }
        let zeros;
        let row = match v {
            Some(v) => v,
            None => {
                zeros = vec![0.0; size];
                &zeros
            }
        };
        match self.rows.last_mut() {
            Some(Rows::Memory(last)) => last.extend_from_slice(row),
            Some(Rows::Half(last)) => last.extend(row.iter().map(|x| half::f16::from_f32(*x))),
            Some(Rows::Bytes(last)) => last.extend(row.iter().map(|x| *x as u8)),
            _ => {}
        }
        if let Some(c) = &self.coder {
            self.row.clear();
            c.store(row, &mut self.row);
            add_code(&mut self.codes, self.per, self.present.len(), &self.row);
        }
        self.present.push(v.is_some());
    }

    /// A column for points that have no such vector so far.
    pub fn absent(params: Params, slots: usize) -> Column {
        let mut c = Column::new(params);
        let whole = slots / CHUNK * CHUNK;
        c.rows.resize_with(slots / CHUNK, || Rows::Absent);
        if let Some(coder) = &c.coder {
            let row = coder.row();
            let chunk = |from: usize| Pages::zeros(c.per * row, c.per.min(whole - from) * row);
            c.codes = (0..whole).step_by(c.per).map(chunk).collect();
        }
        c.present.resize(whole, false);
        (0..slots % CHUNK).for_each(|_| c.push(None));
        c
    }

    /// The same vectors under other settings. Fails if one of them cannot be read.
    pub fn changed(&self, params: Params) -> Result<Column, String> {
        let mut c = Column::new(params);
        for slot in 0..self.present.len() {
            let row = self.present[slot].then(|| self.try_at(slot as u32)).transpose()?;
            c.push(row.as_deref());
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
    fn read(&self, slot: usize, rows: usize, out: &mut Vec<f32>) -> Result<(), String> {
        let start = Instant::now();
        out.resize(rows * (self.params.size + 1), 0.0);
        let cache = self.cache.as_ref().ok_or("the vector cache has no file")?;
        let done = cache.file.read_exact_at(bytes_of_mut(out), (slot * self.width()) as u64);
        tick(1 + start.elapsed().as_nanos() as usize / 100);
        done.map_err(|e| format!("the vector cache cannot be read: {e}"))
    }

    fn is_cached(&self, slot: u32) -> bool {
        matches!(self.rows[slot as usize / CHUNK], Rows::Cached)
    }

    /// The original vector, or why it cannot be read.
    pub fn try_at(&self, slot: u32) -> Result<Cow<'_, [f32]>, String> {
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
                let row = checked(&raw[(*s - g[0]) as usize * one..][..one]);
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
    pub fn try_each(&self, slots: impl Iterator<Item = u32>, mut f: impl FnMut(u32, Result<&[f32], String>)) {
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
                let row = done.clone().and_then(|()| checked(&raw[s as usize % many * one..][..one]));
                f(s, row);
            }
        }
    }

    /// The first step to leave out slots: a new file without them. `moved` has the new number
    /// of every slot. Nothing has changed yet, so this may fail. Where the cache cannot be
    /// written, vectors stay in memory, if there is enough.
    pub fn tidy(&self, moved: &[u32]) -> Result<Tidied, String> {
        if self.coder.is_none() {
            return Ok(Tidied(Left::Here));
        }
        let size = self.params.size;
        let (mut to, mut cache, mut full) = (Vec::new(), None, false);
        let mut now: Vec<f32> = Vec::with_capacity(CHUNK * size);
        let (mut failed, mut here) = (None, false);
        let left = moved.iter().filter(|new| **new != u32::MAX).count();
        let live = moved.iter().enumerate().filter(|(_, new)| **new != u32::MAX);
        self.try_each(live.map(|(old, _)| old as u32), |_, row| {
            if failed.is_some() || here {
                return;
            }
            if now.len() == CHUNK * size {
                let written =
                    if full { Ok(()) } else { Cache::write(&mut cache, &self.params, to.len(), &now) };
                if let Err(e) = written {
                    full = true;
                    if !self.in_file() {
                        // Nothing has to be copied.
                        here = true;
                        return;
                    }
                    let need = (left - to.len() * CHUNK) * size * 4;
                    if memory::short(need).is_some() {
                        failed =
                            Some(format!("the vector cache cannot be written, and memory is short: {e}"));
                        return;
                    }
                    eprintln!("vector cache: {e}; keeping original vectors in memory");
                }
                if full {
                    to.push(Rows::Memory(std::mem::replace(&mut now, Vec::with_capacity(CHUNK * size))));
                } else {
                    to.push(Rows::Cached);
                    now.clear();
                }
            }
            match row {
                Ok(row) => now.extend_from_slice(row),
                Err(e) => failed = Some(e),
            }
        });
        if let Some(e) = failed {
            return Err(e);
        }
        if here {
            return Ok(Tidied(Left::Here));
        }
        if !now.is_empty() {
            to.push(Rows::Memory(now));
        }
        Ok(Tidied(Left::New(to, cache, full)))
    }

    /// The second step, which cannot fail.
    pub fn renumber(&mut self, moved: &[u32], tidied: Tidied) {
        let size = self.params.size;
        if let Some(c) = &self.coder {
            let row = c.row();
            for (chunk, moved) in std::mem::take(&mut self.codes).into_iter().zip(moved.chunks(self.per)) {
                for (i, new) in moved.iter().enumerate().filter(|(_, new)| **new != u32::MAX) {
                    add_code(&mut self.codes, self.per, *new as usize, &chunk[i * row..][..row]);
                }
            }
        }
        if let Tidied(Left::New(rows, cache, full)) = tidied {
            (self.rows, self.cache, self.cache_failed) = (rows, cache, full);
        } else {
            self.cache_failed = self.coder.is_some();
            macro_rules! squeezed {
                ($kind:ident, $zero:expr) => {{
                    let all = std::mem::take(&mut self.rows).into_iter();
                    let all = all.map(|r| if let Rows::$kind(r) = r { r } else { Vec::new() }).collect();
                    squeeze(all, size, moved, &vec![$zero; size]).into_iter().map(Rows::$kind).collect()
                }};
            }
            self.rows = match self.params.kind {
                Type::Half if self.coder.is_none() => squeezed!(Half, half::f16::ZERO),
                Type::Bytes if self.coder.is_none() => squeezed!(Bytes, 0),
                _ => squeezed!(Memory, 0.0),
            };
        }
        keep(&mut self.present, moved);
        let new = |s: u32| Some(moved[s as usize]).filter(|n| *n != u32::MAX);
        self.indexed = moved[..self.indexed].iter().filter(|n| **n != u32::MAX).count();
        self.stored = self.stored.min(self.indexed);
        let open = std::mem::take(&mut self.open);
        self.open = open.into_iter().filter_map(|(s, missing)| Some((new(s)?, missing))).collect();
        let known: HashSet<u32> = self.open.iter().map(|o| o.0).collect();
        // Only vectors that should be in the graph count. Other slots have no links either.
        let inside = |s: &u32| (*s as usize) < self.indexed && self.present[*s as usize];
        let weak = self.graph.renumber(moved);
        let weak: Vec<u32> = weak.into_iter().filter(|s| inside(s) && !known.contains(s)).collect();
        self.open.extend(weak.into_iter().map(|s| (s, false)));
        let missing = self.open.iter().filter(|o| o.1 && inside(&o.0)).count();
        let nodes = (0..self.indexed as u32).filter(inside).count() - missing;
        let weak = self.open.iter().filter(|o| !o.1).map(|o| o.0).collect();
        if !self.graph.restored(&weak, nodes) && self.indexed > 0 {
            // Searches could miss too much until all of these are inserted again.
            self.forget_graph();
        }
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
        for kind in [Type::Full, Type::Half, Type::Bytes] {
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
                let tidied = c.tidy(&moved).unwrap();
                c.renumber(&moved, tidied);
                right = right.into_iter().enumerate().filter(|(s, _)| s % 3 > 0).map(|(_, r)| r).collect();
                check(&c, &right);
                assert_eq!((c.indexed, c.stored, c.graph.len()), (6000, 6000, 6000));
                assert_eq!(c.open[..2], [(5, false), (2000, false)]);
                for i in 0..2000 {
                    c.push(Some(&row(i)));
                    right.push(Some(i));
                }
                check(&c, &right);
                for bits in [8, 4, 0, 2] {
                    if c.in_file() {
                        c = c.changed(new(bits)).unwrap();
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
        // Nothing is moved from there, and the index gets the vector from its code.
        let moved: Vec<u32> = (0..3000).collect();
        assert!(c.tidy(&moved).is_err());
        c.graph.grow(3000);
        (0..3000).for_each(|s| c.insert(s));
        assert!(!c.graph.node(77).1[0].is_empty());
        let other = |bits| params(bits, Type::Full, dir.path().to_path_buf());
        assert!(c.changed(other(1)).is_err() && c.changed(other(0)).is_err());
        assert!(c.present.len() == 3000 && *c.at(76) == row(76));
    }
}
