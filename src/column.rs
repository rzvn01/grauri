//! Vectors of one name, stored by slot. Quantized columns keep short codes in
//! memory and move the originals to a cache file. That file is
//! rebuilt at every start, so it needs no syncing and no recovery.
use crate::codes::{Code, Coder, Query};
use crate::collection::{Params, Type};
use crate::hnsw::Hnsw;
use std::borrow::Cow;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

const CHUNK: usize = 1024;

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
    bytes: Vec<Vec<u8>>,
    scales: Vec<(f32, f32, f32)>,
    pub present: Vec<bool>,
    pub graph: Hnsw,
    pub indexed: usize,
    /// Slots below `indexed` that wait to be inserted: true if they are not in the
    /// graph at all, false if they only have few links.
    pub open: Vec<(u32, bool)>,
    /// `indexed` when the graph was stored last.
    pub stored: usize,
    cache: Option<(File, PathBuf)>,
    /// The cache could not be written; originals stay in memory from then on.
    cache_failed: bool,
}

impl Drop for Column {
    fn drop(&mut self) {
        if let Some((_, path)) = &self.cache {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn floats(raw: &[u8]) -> Vec<f32> {
    raw.as_chunks::<4>().0.iter().map(|b| f32::from_le_bytes(*b)).collect()
}

impl Column {
    pub fn new(params: Params) -> Column {
        let graph = Hnsw::new(params.m, params.ef_construct);
        Column {
            coder: (params.bits > 0).then(|| {
                Coder::new(params.size, params.bits, if params.kind == Type::Bytes { 127.5 } else { 0.0 })
            }),
            params,
            rows: Vec::new(),
            bytes: Vec::new(),
            scales: Vec::new(),
            present: Vec::new(),
            graph,
            indexed: 0,
            open: Vec::new(),
            stored: 0,
            cache: None,
            cache_failed: false,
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
            if let Some(c) = &self.coder {
                self.bytes.push(Vec::with_capacity(CHUNK * c.width()));
            }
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
        if let (Some(c), Some(last)) = (&self.coder, self.bytes.last_mut()) {
            self.scales.push(c.encode(row, last));
        }
        self.present.push(v.is_some());
    }

    /// A column for points that have no such vector so far.
    pub fn absent(params: Params, slots: usize) -> Column {
        let mut c = Column::new(params);
        for _ in 0..slots / CHUNK {
            c.rows.push(Rows::Absent);
            if c.coder.is_some() {
                c.bytes.push(Vec::new());
                c.scales.resize(c.scales.len() + CHUNK, (0.0, 0.0, 0.0));
            }
        }
        c.present.resize(slots / CHUNK * CHUNK, false);
        (0..slots % CHUNK).for_each(|_| c.push(None));
        c
    }

    /// The same vectors under other settings.
    pub fn rebuilt(&self, params: Params) -> Column {
        let mut c = Column::new(params);
        for slot in 0..self.present.len() {
            let row = self.present[slot].then(|| self.at(slot as u32));
            c.push(row.as_deref());
        }
        c
    }

    /// Writes the newest full chunk to the cache file.
    fn move_to_cache(&mut self) {
        if self.coder.is_none() || self.cache_failed {
            return;
        }
        let at = self.rows.len().wrapping_sub(1);
        let Some(Rows::Memory(rows)) = self.rows.last() else { return };
        let write = |cache: &mut Option<(File, PathBuf)>| -> std::io::Result<()> {
            if cache.is_none() {
                std::fs::create_dir_all(&self.params.cache)?;
                let path = self.params.cache.join(uuid::Uuid::new_v4().to_string());
                let file = File::options().read(true).write(true).create_new(true).open(&path)?;
                *cache = Some((file, path));
            }
            let raw: Vec<u8> = rows.iter().flat_map(|x| x.to_le_bytes()).collect();
            let (file, _) = cache.as_ref().expect("cache was just opened");
            file.write_all_at(&raw, (at * CHUNK * self.params.size * 4) as u64)
        };
        match write(&mut self.cache) {
            Ok(()) => self.rows[at] = Rows::Cached,
            Err(e) => {
                eprintln!("vector cache: {e}; keeping original vectors in memory");
                self.cache_failed = true;
            }
        }
    }

    fn read(&self, slot: usize, rows: usize) -> Vec<f32> {
        let width = self.params.size * 4;
        let mut raw = vec![0; rows * width];
        let (file, _) = self.cache.as_ref().expect("cached rows have a file");
        file.read_exact_at(&mut raw, (slot * width) as u64).expect("vector cache is readable");
        floats(&raw)
    }

    pub fn at(&self, slot: u32) -> Cow<'_, [f32]> {
        let (slot, size) = (slot as usize, self.params.size);
        match &self.rows[slot / CHUNK] {
            Rows::Memory(rows) => Cow::Borrowed(&rows[slot % CHUNK * size..][..size]),
            Rows::Half(rows) => {
                Cow::Owned(rows[slot % CHUNK * size..][..size].iter().map(|x| x.to_f32()).collect())
            }
            Rows::Bytes(rows) => {
                Cow::Owned(rows[slot % CHUNK * size..][..size].iter().map(|x| *x as f32).collect())
            }
            Rows::Cached => Cow::Owned(self.read(slot, 1)),
            Rows::Absent => Cow::Owned(vec![0.0; size]),
        }
    }

    /// Original vectors of a few slots. If the first one shows that the storage is
    /// slow, the others are read side by side.
    pub fn few(&self, slots: &[u32]) -> Vec<Cow<'_, [f32]>> {
        let start = std::time::Instant::now();
        let mut out: Vec<_> = slots.iter().take(2).map(|s| self.at(*s)).collect();
        let rest = &slots[out.len()..];
        if rest.len() < 8 || start.elapsed() < std::time::Duration::from_micros(400) {
            out.extend(rest.iter().map(|s| self.at(*s)));
            return out;
        }
        std::thread::scope(|scope| {
            let read = |part: &'_ [u32]| part.iter().map(|s| self.at(*s)).collect::<Vec<_>>();
            let parts = rest.chunks(rest.len().div_ceil(16));
            let all: Vec<_> = parts.map(|p| scope.spawn(move || read(p))).collect();
            all.into_iter().for_each(|t| out.extend(t.join().expect("vector cache is readable")));
        });
        out
    }

    /// Calls `f` with the original vectors. `slots` must be ascending, so that
    /// neighbouring rows are read together.
    pub fn each(&self, slots: impl Iterator<Item = u32>, mut f: impl FnMut(u32, &[f32])) {
        let mut slots = slots.peekable();
        let size = self.params.size;
        while let Some(first) = slots.next() {
            let chunk = first as usize / CHUNK;
            let mut group = vec![first];
            while let Some(s) = slots.next_if(|s| *s as usize / CHUNK == chunk) {
                group.push(s);
            }
            if !matches!(self.rows[chunk], Rows::Cached) || group.len() < 32 {
                group.iter().for_each(|s| f(*s, &self.at(*s)));
            } else {
                let rows = self.read(chunk * CHUNK, CHUNK);
                group.iter().for_each(|s| f(*s, &rows[*s as usize % CHUNK * size..][..size]));
            }
        }
    }

    fn code(&self, slot: u32) -> Code<'_> {
        let (slot, width) = (slot as usize, self.coder.as_ref().map_or(0, Coder::width));
        let (scale, norm, sum) = self.scales[slot];
        Code { bytes: &self.bytes[slot / CHUNK][slot % CHUNK * width..][..width], scale, norm, sum }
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
            Some((c, q)) => c.near(self.params.distance, q, self.code(s)),
            None => self.plain(q, s),
        }
    }

    /// Similarity of two stored vectors as the index sees it.
    pub fn sim(&self, a: u32, b: u32) -> f32 {
        match &self.coder {
            Some(c) => c.sim(self.params.distance, self.code(a), self.code(b)),
            None => self.plain(&self.at(a), b),
        }
    }
}
