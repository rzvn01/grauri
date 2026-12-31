//! In-memory view of one collection. All durable state lives in the engine.
mod change;
mod cleanup;
mod filtered;
mod graph;
mod params;
mod search;

pub use change::Change;
pub use cleanup::{Old, Plan};
pub use filtered::{prepare, Allowed, Later, Listed, Test};
pub use params::{as_stored, ignored_settings, parse_params, AsStored, Params, Type};
pub use search::{average, SearchParams, Total};

use crate::column::{Column, Gone, Tidied};
use crate::distance::Distance;
use crate::filter::{Ctx, Doc, Filter, Indexes, Known, Payload, Plan as Said, Prepared};
use crate::hnsw::{Among, Hit, Hnsw};
use crate::ids::{keep, Ids};
use crate::index::{Field, FieldIndex, Found, Mask};
use crate::limits::tick;
use crate::memory;
use crate::packed::{pack, View};
use crate::parts::Counts;
use crate::payloads::{Job, Moved, Payloads, Place, Raw as Packed, Read};
use crate::rights;
use crate::stored::Sum;
use crate::text::{Scores, Use};
use crate::types::{ApiError, ApiResult, Fault, Point, PointId, Vector};
use parking_lot::RwLock;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Up to this many candidates are checked and compared one by one.
const FEW: usize = 10_000;
/// From this many on, payloads in files are read together for a complete comparison.
const TOGETHER: usize = 1000;
/// Work that a search may spend on masks for its conditions, see `Filter::plan`. They take one
/// or two milliseconds and 2 MB at most.
const MASKS: usize = 1_000_000;
/// After a failure, deleted points are left out again after this time.
const AGAIN: Duration = Duration::from_secs(60);
/// Vectors waiting for the index are compared one by one, so a few are fine.
const INDEX_FROM: usize = 2000;
pub const FULL_SCAN_KB: u64 = 64 << 10;
const SEARCH_EF: usize = 200;
/// Candidates are left out if they would have to be this many times as far off as others.
const UNSURE: f32 = 2.5;

thread_local! {
    static STORED: Cell<bool> = const { Cell::new(false) };
}

#[derive(Default)]
struct Sparse {
    idf: bool,
    lists: Lists,
    /// Live points per term; the lists may still name deleted ones.
    counts: HashMap<u32, usize>,
    vectors: Vec<Option<(Vec<u32>, Vec<f32>)>>,
    /// Live points with at least one term.
    live: usize,
}

impl Sparse {
    fn lists_without(&self, moved: &[u32]) -> Lists {
        let new = |(slot, x): &(u32, f32)| Some((moved[*slot as usize], *x)).filter(|n| n.0 != u32::MAX);
        let all = self.lists.iter().map(|(term, list)| {
            let mut list: Vec<_> = list.iter().filter_map(new).collect();
            list.shrink_to_fit();
            (*term, list)
        });
        all.filter(|(_, list)| !list.is_empty()).collect()
    }
}

struct Multi {
    params: Params,
    vectors: Vec<Option<Rows>>,
}

/// The vectors of one point, in the data type that was asked for.
#[derive(Clone)]
enum Rows {
    Full(Box<[f32]>),
    Half(Box<[half::f16]>),
    Bytes(Box<[u8]>),
}

impl Rows {
    /// The numbers were rounded to the type before.
    fn new(v: &[f32], kind: Type) -> Rows {
        match kind {
            Type::Full => Rows::Full(v.into()),
            Type::Half => Rows::Half(v.iter().map(|x| half::f16::from_f32(*x)).collect()),
            Type::Bytes => Rows::Bytes(v.iter().map(|x| *x as u8).collect()),
        }
    }

    fn floats(&self) -> Cow<'_, [f32]> {
        match self {
            Rows::Full(v) => Cow::Borrowed(v),
            Rows::Half(v) => {
                let mut out = vec![0.0; v.len()];
                half::slice::HalfFloatSliceExt::convert_to_f32_slice(&v[..], &mut out);
                Cow::Owned(out)
            }
            Rows::Bytes(v) => Cow::Owned(v.iter().map(|x| *x as f32).collect()),
        }
    }
}

/// The points of a collection, or one part of them.
pub struct Inner {
    /// Changes when slots get new numbers.
    pub generation: u64,
    /// So many parts the collection has.
    share: usize,
    ids: Ids,
    /// Where the payload of each slot is, or `Place::NONE` if the point is deleted.
    slots: Vec<Place>,
    payloads: Payloads,
    dense: BTreeMap<String, Column>,
    sparse: BTreeMap<String, Sparse>,
    multi: BTreeMap<String, Multi>,
    indexes: Indexes,
    /// Slots whose payload was replaced. The indexes still have the old values too.
    replaced: Mask,
    /// How many times a payload was replaced like that since the indexes were built.
    stale: usize,
    /// When something in the cache could not be read or written, so that deleted points keep
    /// their room.
    stuck: Option<Instant>,
    /// Before deleted points leave, the search indexes get links around them: up to this slot,
    /// and how many points were deleted when the last slot was reached.
    mending: AtomicUsize,
    /// Where that ends: as many slots as there were when it began.
    mend_to: AtomicUsize,
    mended: AtomicUsize,
}

/// The points that have a term, with its weight.
type Lists = HashMap<u32, Vec<(u32, f32)>>;

impl Inner {
    /// Without points, with these names for vectors.
    pub fn new(dense: &BTreeMap<String, Params>, sparse: &BTreeMap<String, bool>) -> Inner {
        Inner {
            generation: 0,
            share: 1,
            ids: Ids::default(),
            slots: Vec::new(),
            payloads: Payloads::default(),
            dense: dense
                .iter()
                .filter(|(_, p)| !p.multi)
                .map(|(n, p)| (n.clone(), Column::new(p.clone())))
                .collect(),
            multi: dense
                .iter()
                .filter(|(_, p)| p.multi)
                .map(|(n, p)| (n.clone(), Multi { params: p.clone(), vectors: Vec::new() }))
                .collect(),
            sparse: sparse
                .iter()
                .map(|(n, idf)| (n.clone(), Sparse { idf: *idf, ..Sparse::default() }))
                .collect(),
            indexes: Indexes(HashMap::new(), HashMap::new()),
            replaced: Mask::default(),
            stale: 0,
            stuck: None,
            mending: AtomicUsize::new(0),
            mend_to: AtomicUsize::new(0),
            mended: AtomicUsize::new(0),
        }
    }

    /// This is one of so many parts of a collection.
    pub fn part(self, share: usize) -> Inner {
        Inner { share, ..self }
    }

    /// How many points there are.
    pub fn len(&self) -> usize {
        if rights::active() {
            return self.scan(None, None).count();
        }
        self.ids.len()
    }

    /// Whether there are no points.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Vectors in the search index. 0 for keys that do not see all points.
    pub fn indexed(&self) -> usize {
        if rights::active() {
            // It would tell about the number of all points.
            return 0;
        }
        self.dense.values().map(|d| d.indexed).sum()
    }

    /// Checks names and sizes, and normalises vectors where the metric needs it.
    pub fn prepare(&self, vectors: &mut [(String, Vector)]) -> ApiResult<()> {
        for (name, v) in vectors {
            if let (true, Vector::Dense(row)) = (self.multi.contains_key(name), &*v) {
                *v = Vector::Multi(row.len(), row.clone());
            }
            match v {
                Vector::Dense(v) => self.prepare_dense(name, v)?,
                Vector::Multi(size, v) => {
                    let p = &self.multi.get(name).ok_or_else(|| unknown(name))?.params;
                    check(p.size, *size)?;
                    v.chunks_mut(p.size).try_for_each(|row| p.prepare(row))?;
                }
                Vector::Sparse(..) if self.sparse.contains_key(name) => {}
                Vector::Sparse(..) => return Err(unknown(name)),
            }
        }
        Ok(())
    }

    /// Whether a vector has as many dimensions as the vectors under this name.
    pub fn check_size(&self, name: &str, v: &[f32]) -> ApiResult<()> {
        check(self.dense.get(name).ok_or_else(|| unknown(name))?.params.size, v.len())
    }

    /// How vectors under this name are compared.
    pub fn distance(&self, name: &str) -> Option<Distance> {
        let dense = self.dense.get(name).map(|d| &d.params);
        dense.or(self.multi.get(name).map(|x| &x.params)).map(|p| p.distance)
    }

    /// Whether vectors can be stored under this name.
    pub fn has_vector_name(&self, name: &str) -> bool {
        self.dense.contains_key(name) || self.sparse.contains_key(name) || self.multi.contains_key(name)
    }

    fn live(&self, slot: u32) -> bool {
        self.slots.get(slot as usize).is_some_and(|p| *p != Place::NONE)
    }

    /// The payload fields that have an index.
    pub fn schema(&self) -> &HashMap<String, Arc<Field>> {
        &self.indexes.1
    }

    /// The payloads of all points.
    fn places(&self) -> impl Iterator<Item = (u32, Place)> + '_ {
        let all = self.slots.iter().enumerate().filter(|(_, p)| **p != Place::NONE);
        all.map(|(slot, p)| (slot as u32, *p))
    }

    /// Bytes that will be needed for what is not done yet: search indexes, and payloads that
    /// move from files to memory.
    pub fn expected(&self) -> usize {
        let indexes = self.dense.values().filter(|_| self.slots.len() >= INDEX_FROM);
        indexes.map(Column::expected).sum::<usize>() + self.payloads.expected()
    }

    /// None for a hidden point, as for one that does not exist.
    pub fn slot(&self, id: PointId) -> Option<u32> {
        self.ids.get(id).filter(|s| rights::shows(self, *s))
    }

    /// The id of the point in a slot.
    pub fn id(&self, slot: u32) -> PointId {
        self.ids.of(slot)
    }

    fn place(&self, slot: u32) -> Place {
        debug_assert!(self.live(slot));
        self.slots[slot as usize]
    }

    /// The payload of a point as it is stored.
    pub fn raw(&self, slot: u32) -> Packed<'_> {
        readable(self.payloads.get(self.place(slot)))
    }

    /// The payload of a point.
    pub fn payload(&self, slot: u32) -> Payload {
        self.raw(slot).view().map()
    }

    /// Calls `f` with every payload, in any order.
    pub fn each_payload(&self, slots: impl Iterator<Item = u32>, mut f: impl FnMut(u32, View)) {
        let all = slots.map(|s| (self.place(s), s));
        self.payloads.each(all, &mut |s, raw| f(*s, readable(raw).view()));
    }

    /// The payloads of these slots are read soon.
    pub fn expect(&self, slots: impl Iterator<Item = u32>) {
        self.payloads.expect(slots.map(|s| self.place(s)));
    }

    /// Whether payloads or vectors are read from files.
    pub fn in_files(&self) -> bool {
        self.payloads.any_in_files() || self.dense.values().any(Column::in_file)
    }

    /// One vector of a point.
    pub fn vector(&self, slot: u32, name: &str) -> Option<Vector> {
        if let Some(d) = self.dense.get(name) {
            return d.present[slot as usize].then(|| Vector::Dense(d.at(slot).to_vec()));
        }
        if let Some(x) = self.multi.get(name) {
            return Some(Vector::Multi(
                x.params.size,
                x.vectors[slot as usize].as_ref()?.floats().into_owned(),
            ));
        }
        let (i, v) = self.sparse.get(name)?.vectors[slot as usize].clone()?;
        Some(Vector::Sparse(i, v))
    }

    /// All vectors of a point with their names.
    pub fn vectors(&self, slot: u32) -> Vec<(String, Vector)> {
        let names = self.dense.keys().chain(self.sparse.keys()).chain(self.multi.keys());
        names.filter_map(|n| Some((n.clone(), self.vector(slot, n)?))).collect()
    }

    /// A point with everything that is stored of it.
    pub fn point(&self, slot: u32) -> Point {
        Point { id: self.id(slot), payload: self.payload(slot), vectors: self.vectors(slot) }
    }

    /// Takes over a graph from a file, unless something changed meanwhile.
    pub(crate) fn graph_restore(&mut self, name: &str, g: crate::stored::Graph, generation: u64) -> bool {
        let same = self.generation == generation;
        let Some(d) = self.dense.get_mut(name).filter(|d| same && d.indexed == 0) else { return false };
        d.graph = g.graph;
        d.indexed = g.slots;
        d.stored = g.slots;
        d.open = g.open;
        true
    }
}

enum Raw<'a> {
    Rows(Cow<'a, [f32]>),
    Sparse(&'a [u32], &'a [f32]),
}

fn readable<'a>(raw: Read<'a>) -> Packed<'a> {
    // As for vectors: the request fails, and the log says why.
    raw.unwrap_or_else(|e| panic!("{e}"))
}

fn check(expected: usize, got: usize) -> ApiResult<()> {
    if expected == got {
        return Ok(());
    }
    let msg = format!("Wrong input: Vector dimension error: expected dim: {expected}, got {got}");
    Err(ApiError::BadRequest(msg))
}

fn unknown(name: &str) -> ApiError {
    ApiError::BadRequest(format!("Wrong input: Not existing vector name error: {name}"))
}

#[cfg(test)]
mod tests;
