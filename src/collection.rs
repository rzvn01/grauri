//! In-memory view of one collection. All durable state lives in the engine.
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

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Type {
    Full,
    Half,
    Bytes,
}

thread_local! {
    static STORED: Cell<bool> = const { Cell::new(false) };
}

/// Ends what `as_stored` has begun.
pub struct AsStored(());

impl Drop for AsStored {
    fn drop(&mut self) {
        STORED.set(false);
    }
}

/// From now on, the vectors that this thread prepares were stored before. Whoever normalises them
/// again changes their last digits.
pub fn as_stored() -> AsStored {
    STORED.set(true);
    AsStored(())
}

impl Params {
    /// Brings a vector into the form in which it is stored and compared.
    fn prepare(&self, v: &mut [f32]) -> ApiResult<()> {
        if !STORED.get() {
            self.distance.prepare(v);
        }
        match self.kind {
            Type::Full => {}
            Type::Half => v.iter_mut().for_each(|x| *x = half::f16::from_f32(*x).to_f32()),
            // Cuts off fractions; values outside of 0 to 255 become the nearest limit.
            Type::Bytes => v.iter_mut().for_each(|x| *x = *x as u8 as f32),
        }
        // Stored like this, a point could not be read from a backup or snapshot again.
        if v.iter().any(|x| !x.is_finite()) {
            return Err(ApiError::BadRequest("a number in the vector is too large for its data type".into()));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Params {
    pub size: usize,
    pub distance: Distance,
    pub m: usize,
    pub ef_construct: usize,
    /// Vector data up to this many bytes is compared completely.
    pub full_scan: usize,
    /// Points hold several vectors, compared by the sum of best matches.
    pub multi: bool,
    /// Search on codes with 8, 4, 2 or 1 bits per dimension, originals in a cache
    /// file. Zero searches the originals.
    pub bits: u8,
    /// The codes were chosen for `on_disk`, not by the client.
    pub small: bool,
    /// How numbers are rounded and kept in memory.
    pub kind: Type,
    pub cache: PathBuf,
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
    mended: AtomicUsize,
}

/// How to leave out deleted points: the new number of every slot, and what depends on them.
pub struct Plan {
    /// None if the slots keep their numbers and only the payload indexes are built again.
    moved: Option<Vec<u32>>,
    vectors: Vec<Tidied>,
    /// The lists of sparse vectors, if there was room to make them beside the old ones.
    lists: Vec<Lists>,
    indexes: HashMap<String, FieldIndex>,
}

/// The points that have a term, with its weight.
type Lists = HashMap<u32, Vec<(u32, f32)>>;

/// What a collection had before deleted points left. Freeing it takes a while.
pub type Old = (HashMap<String, FieldIndex>, Vec<Gone>, Vec<Lists>);

pub enum Change {
    Put(Point),
    /// The vectors are the ones already stored.
    Payload(Point),
    /// Vectors are compared even where that means reading them from the cache.
    Follow(Point),
    Delete(PointId),
}

#[derive(Default, Clone, Copy)]
pub struct SearchParams {
    /// The request names a source for the IDF statistics.
    pub idf: bool,
    /// Slots in all parts of the collection, if there are more than one.
    pub slots: usize,
    pub exact: bool,
    /// Look at every point instead of using the index, but still on codes.
    pub complete: bool,
    pub ef: Option<usize>,
    /// Skip re-scoring with the original vectors.
    pub raw_codes: bool,
    pub oversampling: Option<f64>,
}

/// Points a search may return.
pub enum Allowed<'a> {
    /// Exactly these slots, ascending.
    Few(Vec<u32>),
    /// Slots are checked when a search reaches them.
    Check(Option<Test<'a>>, &'a HashSet<u32>, Option<Listed>),
}

/// Filters that all have to match.
pub struct Test<'a> {
    filters: &'a [&'a Filter],
    /// What the indexes say without the payload, for each filter. Asked first.
    plans: Vec<Said<'a>>,
    /// Every condition is a range that an index answers.
    only: bool,
    /// Whether any condition looks at the payload.
    reads: bool,
    /// The work of asking the plans about one slot, see `tick`.
    steps: usize,
}

/// What the payload indexes say about a filter. Slots outside of the mask cannot pass.
pub struct Listed {
    mask: Arc<Mask>,
    /// The others pass, unless their payload was replaced.
    exact: bool,
    /// So few pass that a search should not compare the others on its way.
    rare: bool,
    /// How many slots of the mask there are for each that the indexes do not reject, estimated.
    wide: f64,
}

impl Inner {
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
            mended: AtomicUsize::new(0),
        }
    }

    /// This is one of so many parts of a collection.
    pub fn part(self, share: usize) -> Inner {
        Inner { share, ..self }
    }

    /// Adds and removes vector names. Existing points have no vector under a new name.
    pub fn change_names(&mut self, dense: &BTreeMap<String, Params>, sparse: &BTreeMap<String, bool>) {
        let slots = self.slots.len();
        self.dense.retain(|n, _| dense.get(n).is_some_and(|p| !p.multi));
        self.multi.retain(|n, _| dense.get(n).is_some_and(|p| p.multi));
        self.sparse.retain(|n, _| sparse.contains_key(n));
        for (n, p) in dense {
            let (n, params) = (n.clone(), p.clone());
            if p.multi {
                self.multi.entry(n).or_insert_with(|| Multi { params, vectors: vec![None; slots] });
            } else {
                self.dense.entry(n).or_insert_with(|| Column::absent(params, slots));
            }
        }
        for (n, idf) in sparse {
            let new = || Sparse { idf: *idf, vectors: vec![None; slots], ..Sparse::default() };
            self.sparse.entry(n.clone()).or_insert_with(new);
        }
    }

    pub fn len(&self) -> usize {
        if rights::active() {
            return self.scan(None, None).count();
        }
        self.ids.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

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

    /// Checks a point that comes from a file. Vectors of unknown names are ignored.
    pub fn check_point(&self, p: &Point) -> ApiResult<()> {
        for (name, v) in &p.vectors {
            let fits = match (v, self.dense.get(name), self.multi.get(name), self.sparse.get(name)) {
                (Vector::Dense(v), Some(d), ..) => v.len() == d.params.size,
                (Vector::Multi(n, v), _, Some(x), _) => *n == x.params.size && v.len().is_multiple_of(*n),
                (Vector::Sparse(i, v), .., Some(_)) => {
                    i.len() == v.len() && i.windows(2).all(|w| w[0] < w[1])
                }
                (_, None, None, None) => true,
                _ => false,
            };
            let numbers = match v {
                Vector::Dense(v) | Vector::Multi(_, v) | Vector::Sparse(_, v) => v,
            };
            if !fits || numbers.iter().any(|x| !x.is_finite()) {
                let m = format!("the vector `{name}` of the point {} does not fit the settings", p.id.json());
                return Err(ApiError::BadRequest(m));
            }
        }
        Ok(())
    }

    pub fn check_size(&self, name: &str, v: &[f32]) -> ApiResult<()> {
        check(self.dense.get(name).ok_or_else(|| unknown(name))?.params.size, v.len())
    }

    fn prepare_dense(&self, name: &str, v: &mut [f32]) -> ApiResult<()> {
        self.check_size(name, v)?;
        self.dense[name].params.prepare(v)
    }

    pub fn distance(&self, name: &str) -> Option<Distance> {
        let dense = self.dense.get(name).map(|d| &d.params);
        dense.or(self.multi.get(name).map(|x| &x.params)).map(|p| p.distance)
    }

    pub fn has_vector_name(&self, name: &str) -> bool {
        self.dense.contains_key(name) || self.sparse.contains_key(name) || self.multi.contains_key(name)
    }

    pub fn apply(&mut self, change: Change) {
        match change {
            Change::Delete(id) => {
                if let Some(slot) = self.ids.remove(id) {
                    self.kill(slot);
                }
            }
            Change::Payload(p) => {
                if let Some(slot) = self.ids.get(p.id) {
                    self.replace_payload(slot, p);
                }
            }
            Change::Follow(p) => match self.ids.get(p.id) {
                Some(slot) if self.has_vectors(slot, &p.vectors) => self.replace_payload(slot, p),
                _ => self.apply(Change::Put(p)),
            },
            Change::Put(p) => {
                if let Some(slot) = self.ids.get(p.id) {
                    let cheap = !self.dense.values().any(|d| d.params.bits > 0);
                    if cheap && self.vectors(slot) == p.vectors {
                        return self.replace_payload(slot, p);
                    }
                    self.kill(slot);
                }
                self.append(p);
            }
        }
    }

    fn replace_payload(&mut self, slot: u32, p: Point) {
        let raw = pack(&p.payload);
        if self.reindex(slot, &raw) {
            let new = self.payloads.put(&raw);
            self.payloads.free(std::mem::replace(&mut self.slots[slot as usize], new));
        }
    }

    /// Brings the payload indexes from the stored payload of a slot to a new one. False if
    /// both are the same, so that nothing has to change.
    fn reindex(&mut self, slot: u32, raw: &[u8]) -> bool {
        let Indexes(indexes, fields) = &mut self.indexes;
        let (place, new) = (self.slots[slot as usize], View::new(raw));
        // Searches wait while a payload is read from a file. So that is only done for words that
        // are counted, and to be sure that a payload is the same if it looks like that.
        let counted = || indexes.values().any(|i| i.scores.is_some());
        let read = self.payloads.in_memory(place).is_some() || counted() || place.resembles(raw);
        // The change is stored already, so it cannot fail any more.
        let old = read.then(|| self.payloads.get(place).map_err(|e| eprintln!("{e}")).ok()).flatten();
        let old = old.as_ref().map(Packed::view);
        if old.is_some_and(|old| old.same(new)) {
            return false;
        }
        let mut stale = false;
        for (path, i) in indexes.iter_mut() {
            let same = |old: View| {
                let (old, new) = (old.at(path), new.at(path));
                old.len() == new.len() && old.iter().zip(&new).all(|(a, b)| a.same(*b))
            };
            // Values that stay are in the index already. Others leave their entries behind.
            if old.is_some_and(same) {
                continue;
            }
            i.remove(slot, old, path, &fields[path]);
            i.add_again(slot, new, path, &fields[path]);
            stale = true;
        }
        if stale {
            self.replaced.add(slot);
            self.stale += 1;
        }
        true
    }

    fn live(&self, slot: u32) -> bool {
        self.slots.get(slot as usize).is_some_and(|p| *p != Place::NONE)
    }

    /// Whether these are the vectors of a point. A vector that cannot be read counts as
    /// another one: whoever asks has the right one and stores it again.
    fn has_vectors(&self, slot: u32, vectors: &[(String, Vector)]) -> bool {
        let mut left = vectors.len();
        let dense = self.dense.iter().filter(|(_, d)| d.present[slot as usize]).all(|(name, d)| {
            left = left.wrapping_sub(1);
            let given = vectors.iter().find(|(n, _)| n == name);
            matches!((given, d.try_at(slot)), (Some((_, Vector::Dense(v))), Ok(own)) if v[..] == own[..])
        });
        let others = self.sparse.keys().chain(self.multi.keys());
        dense
            && others.filter_map(|n| Some((n, self.vector(slot, n)?))).all(|(name, own)| {
                left = left.wrapping_sub(1);
                vectors.iter().any(|(n, v)| n == name && *v == own)
            })
            && left == 0
    }

    fn index(&mut self, slot: u32, payload: View) {
        let Indexes(indexes, fields) = &mut self.indexes;
        indexes.iter_mut().for_each(|(path, i)| i.add(slot, payload, path, &fields[path]));
    }

    fn unindex(&mut self, slot: u32) {
        let Indexes(indexes, fields) = &mut self.indexes;
        if !indexes.values().any(|i| i.scores.is_some()) {
            return;
        }
        let place = self.slots[slot as usize];
        if place != Place::NONE {
            // The change is stored already, so it cannot fail any more.
            let old = self.payloads.get(place).map_err(|e| eprintln!("{e}")).ok();
            let old = old.as_ref().map(Packed::view);
            indexes.iter_mut().for_each(|(path, i)| i.remove(slot, old, path, &fields[path]));
        }
    }

    pub fn schema(&self) -> &HashMap<String, Arc<Field>> {
        &self.indexes.1
    }

    /// An index over all payloads, for `put_schema`. Nothing may change in between.
    pub fn build_index(&self, path: &str, field: Field) -> Result<(Arc<Field>, FieldIndex), String> {
        self.index_of(path, field, self.places().map(|(slot, p)| (p, slot)))
    }

    /// The payloads of all points.
    fn places(&self) -> impl Iterator<Item = (u32, Place)> + '_ {
        let all = self.slots.iter().enumerate().filter(|(_, p)| **p != Place::NONE);
        all.map(|(slot, p)| (slot as u32, *p))
    }

    fn index_of(
        &self,
        path: &str,
        field: Field,
        all: impl Iterator<Item = (Place, u32)>,
    ) -> Result<(Arc<Field>, FieldIndex), String> {
        let (mut index, mut failed) = (FieldIndex::new(&field), None);
        self.payloads.each(all, &mut |slot, raw| match raw {
            Ok(raw) => index.add(*slot, raw.view(), path, &field),
            Err(e) => failed = Some(e),
        });
        failed.map_or(Ok((Arc::new(field), index)), Err)
    }

    /// Returns what was replaced.
    pub fn put_schema(
        &mut self,
        path: &str,
        new: Option<(Arc<Field>, FieldIndex)>,
    ) -> Option<(Arc<Field>, FieldIndex)> {
        let old = self.indexes.1.remove(path).zip(self.indexes.0.remove(path));
        if let Some((field, index)) = new {
            self.indexes.0.insert(path.to_string(), index);
            self.indexes.1.insert(path.to_string(), field);
        }
        old
    }

    pub fn set_schema(&mut self, path: &str, field: Option<Field>) {
        let new = field.map(|f| self.build_index(path, f)).transpose();
        // Without the index, filters read the payloads.
        let new = new.unwrap_or_else(|e| {
            eprintln!("no index for `{path}`: {e}");
            None
        });
        self.put_schema(path, new);
    }

    /// The index of a text field, and the words of a query for it, each once.
    fn words(&self, path: &str, q: &str) -> ApiResult<(&Scores, Vec<String>)> {
        let index = self.indexes.0.get(path).and_then(|i| i.scores.as_ref());
        let analyzer = self.indexes.1.get(path).and_then(|f| f.analyzer.as_ref());
        let (Some(scores), Some(a)) = (index, analyzer) else {
            let msg = format!("a `text` query needs a text index with `scoring` on `{path}`");
            return Err(Fault::unfit(msg));
        };
        let mut words = a.terms(q, Use::Ranking);
        words.sort_unstable();
        words.dedup();
        Ok((scores, words))
    }

    /// Statistics for the words of a query, from all points or only some.
    pub fn word_counts(&self, path: &str, q: &str, corpus: Option<&HashSet<u32>>) -> ApiResult<Counts> {
        let (scores, words) = self.words(path, q)?;
        let visible = rights::corpus(self);
        Ok(scores.counts_of(&words, corpus.or(visible.as_deref())))
    }

    /// Best `k` points by BM25 over a text field.
    pub fn text_scores(
        &self,
        path: &str,
        q: &str,
        (k, b): (f32, f32),
        take: usize,
        counts: &Counts,
        allowed: &Allowed,
    ) -> ApiResult<Vec<(u32, f32)>> {
        let (scores, words) = self.words(path, q)?;
        let mut top = self.top(take);
        let found = scores.search(&words, k, b, counts, &|s| self.is_allowed(s, allowed));
        found.into_iter().for_each(|(s, x)| top.add(Hit(x, s)));
        Ok(self.shown(top.finish().into_iter().map(|h| (h.1, h.0)).collect()))
    }

    /// Statistics for the terms of a query in sparse vectors.
    pub fn term_counts(&self, name: &str, terms: &[u32], corpus: Option<&HashSet<u32>>) -> Counts {
        let Some(s) = self.sparse.get(name) else { return Counts::default() };
        let visible = rights::corpus(self);
        let corpus = corpus.or(visible.as_deref());
        let has_terms = |x: &&u32| s.vectors[**x as usize].as_ref().is_some_and(|v| !v.0.is_empty());
        let having = |t: &u32| match corpus {
            None => s.counts.get(t).copied().unwrap_or(0),
            Some(c) => s.lists.get(t).map_or(0, |list| {
                tick(1 + list.len() / 4);
                list.iter().filter(|x| c.contains(&x.0)).count()
            }),
        };
        tick(corpus.map_or(0, |c| c.len() / 4));
        Counts {
            points: corpus.map_or(s.live, |c| c.iter().filter(has_terms).count()) as u64,
            length: 0,
            having: terms.iter().map(|t| having(t) as u64).collect(),
        }
    }

    /// Whether a search in these vectors weights terms by how common they are.
    pub fn weighs(&self, name: &str) -> bool {
        self.sparse.get(name).is_some_and(|s| s.idf)
    }

    fn kill(&mut self, slot: u32) {
        self.unindex(slot);
        let old = std::mem::replace(&mut self.slots[slot as usize], Place::NONE);
        if old != Place::NONE {
            self.payloads.free(old);
        }
        self.multi.values_mut().for_each(|x| x.vectors[slot as usize] = None);
        for s in self.sparse.values_mut() {
            if let Some((terms, _)) = s.vectors[slot as usize].take() {
                s.live -= !terms.is_empty() as usize;
                for t in terms {
                    *s.counts.get_mut(&t).unwrap() -= 1;
                }
            }
        }
    }

    fn append(&mut self, p: Point) {
        let raw = pack(&p.payload);
        self.index(self.slots.len() as u32, View::new(&raw));
        let payload = self.payloads.put(&raw);
        let vectors = &p.vectors;
        let slot = self.slots.len() as u32;
        let find = |name: &str| vectors.iter().find(|(n, _)| n == name).map(|(_, v)| v);
        for (name, d) in &mut self.dense {
            d.push(match find(name) {
                Some(Vector::Dense(v)) => Some(v),
                _ => None,
            });
        }
        for (name, s) in &mut self.sparse {
            let v = match find(name) {
                Some(Vector::Sparse(i, v)) => Some((i.clone(), v.clone())),
                _ => None,
            };
            if let Some((terms, values)) = &v {
                s.live += !terms.is_empty() as usize;
                for (t, x) in terms.iter().zip(values) {
                    s.lists.entry(*t).or_default().push((slot, *x));
                    *s.counts.entry(*t).or_default() += 1;
                }
            }
            s.vectors.push(v);
        }
        for (name, x) in &mut self.multi {
            x.vectors.push(match find(name) {
                Some(Vector::Multi(_, v)) => Some(Rows::new(v, x.params.kind)),
                _ => None,
            });
        }
        self.ids.push(p.id);
        self.slots.push(payload);
    }

    /// Begins to drop the room of deleted points once they are the majority, or already if
    /// they are some and memory is short. Before that, the payload indexes alone are built
    /// again if they are `outdated`.
    /// Nothing changes yet, so searches go on. No point may change until `leave_out`.
    pub fn plan(&self, short: bool) -> Option<Result<Plan, String>> {
        let (dead, live) = (self.slots.len() - self.ids.len(), self.ids.len());
        // The parts of a collection together keep as many as an undivided one.
        let least = if short { 1000 } else { 5000 } / self.share;
        let few = dead < least || dead < if short { live / 10 } else { live };
        if self.stuck.is_some_and(|at| at.elapsed() < AGAIN) {
            return None;
        }
        if few {
            return self.outdated().then(|| self.plan_for(None));
        }
        let mut next = 0;
        let number = |p: &Place| {
            next += u32::from(*p != Place::NONE);
            if *p == Place::NONE {
                u32::MAX
            } else {
                next - 1
            }
        };
        Some(self.plan_for(Some(self.slots.iter().map(number).collect())))
    }

    /// Whether deleted points are the majority, so that their room is worth something.
    fn crowded(&self) -> bool {
        let (dead, live) = (self.slots.len() - self.ids.len(), self.ids.len());
        dead >= 5000 / self.share && dead >= live && self.stuck.is_none_or(|at| at.elapsed() >= AGAIN)
    }

    fn has_graph(&self) -> bool {
        self.dense.values().any(|d| d.indexed > 0)
    }

    /// Whether `leave_out` is for the background: it takes long, or the search indexes need new
    /// links before.
    pub fn leaves_later(&self) -> bool {
        self.crowded() && (self.has_graph() || self.slots.len() >= 20_000)
    }

    /// Whether the search indexes need new links before deleted points leave. A few that were
    /// deleted since then do no harm.
    pub fn needs_mending(&self) -> bool {
        let (dead, then) = (self.slots.len() - self.ids.len(), self.mended.load(Relaxed));
        self.crowded() && self.has_graph() && (then == 0 || dead > then + then / 4)
    }

    /// Whether deleted points can leave now.
    pub fn can_leave(&self) -> bool {
        self.crowded() && !self.needs_mending()
    }

    /// Gives the next points links around deleted ones, with several threads. Runs beside
    /// searches. No point may change meanwhile.
    pub fn mend(&self, threads: usize) {
        let (from, all) = (self.mending.load(Relaxed), self.slots.len());
        let end = (from + 256 * threads).min(all);
        let (next, gone) = (AtomicUsize::new(from), |slot: u32| !self.live(slot));
        let work = || loop {
            let i = next.fetch_add(1, Relaxed);
            if i >= end {
                break;
            }
            for d in self.dense.values().filter(|d| self.live(i as u32) && i < d.indexed && d.present[i]) {
                d.mend(i as u32, &gone);
            }
        };
        std::thread::scope(|s| (0..threads).for_each(|_| drop(s.spawn(work))));
        if end == all {
            self.mended.store(all - self.ids.len(), Relaxed);
        }
        self.mending.store(if end == all { 0 } else { end }, Relaxed);
    }

    /// Whether the payload indexes are worth building again: a quarter as many payloads as
    /// there are points left old values in them, or one of them grew by a quarter.
    pub fn outdated(&self) -> bool {
        let live = self.ids.len();
        let old = self.stale > 0 && self.stale >= live / 4;
        (old || self.indexes.0.values().any(|i| i.outgrown(live)))
            && self.stuck.is_none_or(|at| at.elapsed() >= AGAIN)
    }

    /// Without new numbers, the vectors stay as they are.
    fn plan_for(&self, moved: Option<Vec<u32>>) -> Result<Plan, String> {
        let mut vectors = Vec::new();
        if let Some(moved) = &moved {
            for (name, d) in &self.dense {
                let tidied = d.tidy(moved)?;
                for slot in &tidied.found {
                    let id = self.id(*slot).json();
                    eprintln!("the vector `{name}` of point {id} is damaged in the cache; write the point again or restart the server");
                }
                vectors.push(tidied);
            }
        }
        let number = |old: u32| moved.as_ref().map_or(old, |moved| moved[old as usize]);
        let mut all: Vec<_> = self.indexes.1.iter().map(|(p, f)| (p, f, FieldIndex::new(f))).collect();
        if !all.is_empty() {
            // Payloads may be in files, so each of them is read once for all fields.
            let (places, mut failed) = (self.places().map(|(old, p)| (p, number(old))), None);
            self.payloads.each(places, &mut |slot, raw| match raw {
                Ok(raw) => all.iter_mut().for_each(|(path, f, i)| i.add(*slot, raw.view(), path, f)),
                Err(e) => failed = Some(e),
            });
            failed.map_or(Ok(()), Err)?;
        }
        let indexes = all.into_iter().map(|(path, _, i)| (path.clone(), i)).collect();
        let mut lists = Vec::new();
        if let Some(moved) = &moved {
            // All of it may be there twice for a moment. Without the room for that, searches wait.
            let points = self.ids.len();
            let terms = self.sparse.values().flat_map(|x| x.counts.values()).sum::<usize>();
            let cost = self.dense.values().map(|d| d.aside_cost(points)).sum::<usize>() + terms * 8;
            if memory::short(cost).is_none() {
                self.dense.values().zip(&mut vectors).for_each(|(d, v)| d.aside(moved, v));
                lists = self.sparse.values().map(|x| x.lists_without(moved)).collect();
            }
        }
        Ok(Plan { moved, vectors, lists, indexes })
    }

    /// Takes the deleted points out. What is left moves together, and the search index stays.
    /// The payload indexes are new, without values of payloads that were replaced. Returns what
    /// was there before: it takes a while until it is gone, and searches need not wait for that.
    pub fn leave_out(&mut self, plan: Result<Plan, String>) -> Old {
        let Plan { moved, vectors, lists, indexes } = match plan {
            Ok(p) => p,
            Err(e) => {
                eprintln!("deleted points and old values in payload indexes keep their room: {e}");
                self.stuck = Some(Instant::now());
                return Old::default();
            }
        };
        self.stuck = None;
        let mut old = (std::mem::replace(&mut self.indexes.0, indexes), Vec::new(), Vec::new());
        (self.replaced, self.stale) = (Mask::default(), 0);
        let Some(moved) = moved else { return old };
        for (d, v) in self.dense.values_mut().zip(vectors) {
            old.1.push(d.renumber(&moved, v));
        }
        (self.mending, self.mended) = Default::default();
        for x in self.multi.values_mut() {
            keep(&mut x.vectors, &moved);
        }
        let mut lists = lists.into_iter();
        for x in self.sparse.values_mut() {
            keep(&mut x.vectors, &moved);
            x.counts.retain(|_, n| *n > 0);
            if let Some(new) = lists.next() {
                old.2.push(std::mem::replace(&mut x.lists, new));
                continue;
            }
            x.lists.retain(|_, list| {
                list.retain_mut(|(slot, _)| {
                    *slot = moved[*slot as usize];
                    *slot != u32::MAX
                });
                list.shrink_to_fit();
                !list.is_empty()
            });
        }
        self.ids.renumber(&moved);
        keep(&mut self.slots, &moved);
        self.generation += 1;
        old
    }

    /// Bytes that will be needed for what is not done yet: search indexes, and payloads that
    /// move from files to memory.
    pub fn expected(&self) -> usize {
        let indexes = self.dense.values().filter(|_| self.slots.len() >= INDEX_FROM);
        indexes.map(Column::expected).sum::<usize>() + self.payloads.expected()
    }

    /// Bytes for names that existing points have no vector under. Each slot needs a little.
    pub fn names_cost(&self, dense: &BTreeMap<String, Params>, sparse: &BTreeMap<String, bool>) -> usize {
        let new = dense.iter().filter(|(n, _)| !self.dense.contains_key(*n) && !self.multi.contains_key(*n));
        let each = |p: &Params| if p.multi { std::mem::size_of::<Option<Rows>>() } else { 8 };
        let sparse = sparse.keys().filter(|n| !self.sparse.contains_key(*n)).count();
        let each_slot = new.map(|(_, p)| each(p)).sum::<usize>() + sparse * 48;
        self.slots.len() * each_slot
    }

    /// None for a hidden point, as for one that does not exist.
    pub fn slot(&self, id: PointId) -> Option<u32> {
        self.ids.get(id).filter(|s| rights::shows(self, *s))
    }

    pub fn id(&self, slot: u32) -> PointId {
        self.ids.of(slot)
    }

    fn place(&self, slot: u32) -> Place {
        debug_assert!(self.live(slot));
        self.slots[slot as usize]
    }

    pub fn raw(&self, slot: u32) -> Packed<'_> {
        readable(self.payloads.get(self.place(slot)))
    }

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

    /// These whole points are read soon. What is in files is asked for at once, so that slow
    /// storage is waited for only once.
    pub fn expect_points(&self, slots: &[u32]) {
        self.expect(slots.iter().copied());
        for d in self.dense.values().filter(|d| d.in_file()) {
            let there: Vec<u32> = slots.iter().copied().filter(|s| d.present[*s as usize]).collect();
            d.few(&there, |_, _| {});
        }
    }

    /// Payloads go to files in this directory, or stay in memory.
    pub fn keep_payloads(&mut self, cache: Option<PathBuf>) {
        self.payloads.keep_in(cache);
    }

    /// Payloads should be in files, but these cannot be written.
    pub fn payloads_failed(&self) -> bool {
        self.payloads.failed()
    }

    pub fn payload_job(&self) -> Option<Job> {
        self.payloads.job(self.places())
    }

    /// Takes over the result of a job that began in the same generation.
    pub fn payloads_moved(&mut self, moved: Option<Moved>) {
        let slots = &mut self.slots;
        self.payloads.finish(moved, |slot, change| {
            if let Some(p) = slots.get_mut(slot as usize).filter(|p| **p != Place::NONE) {
                change(p);
            }
        });
        memory::freed();
    }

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

    pub fn vectors(&self, slot: u32) -> Vec<(String, Vector)> {
        let names = self.dense.keys().chain(self.sparse.keys()).chain(self.multi.keys());
        names.filter_map(|n| Some((n.clone(), self.vector(slot, n)?))).collect()
    }

    pub fn point(&self, slot: u32) -> Point {
        Point { id: self.id(slot), payload: self.payload(slot), vectors: self.vectors(slot) }
    }

    /// Hidden points match nothing. Their rule comes first, so that the time a filter takes
    /// does not tell what is in them.
    pub fn matches(&self, slot: u32, f: Option<&[&Filter]>) -> bool {
        rights::shows(self, slot) && self.fits(slot, f.unwrap_or(&[]))
    }

    /// The same without the rule for the key.
    pub fn fits(&self, slot: u32, all: &[&Filter]) -> bool {
        if !self.live(slot) {
            return false;
        }
        if let Some(yes) = self.answered(slot, all) {
            return yes;
        }
        match self.payloads.in_memory(self.place(slot)) {
            Some(v) => self.holds(slot, &Doc::Here(v), all),
            None => self.holds(slot, &Doc::Later(&|| self.raw(slot), Default::default()), all),
        }
    }

    /// What was found out before the request got hold of the collection.
    fn answered(&self, slot: u32, all: &[&Filter]) -> Option<bool> {
        let mut open = false;
        for f in all {
            let known = f.known.iter().find(|k| {
                k.generation == self.generation && self.payloads.known_at(self.place(slot), &k.moment)
            });
            match known.map(|k| k.passed.has(slot)) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => open = true,
            }
        }
        (!open).then_some(true)
    }

    fn holds(&self, slot: u32, doc: &Doc, all: &[&Filter]) -> bool {
        self.about(slot, |c| all.iter().all(|f| f.matches(doc, c)))
    }

    /// Calls `f` with what filters need besides the payload.
    fn about(&self, slot: u32, f: impl Fn(&Ctx) -> bool) -> bool {
        let has = |name: &str| match self.dense.get(name) {
            Some(d) => d.present[slot as usize],
            None => {
                self.sparse.get(name).is_some_and(|x| x.vectors[slot as usize].is_some())
                    || self.multi.get(name).is_some_and(|x| x.vectors[slot as usize].is_some())
            }
        };
        f(&Ctx { id: self.id(slot), has_vector: &has, schema: &self.indexes.1 })
    }

    /// Lists that contain every slot that passes the filters, and maybe others.
    fn lists(&self, f: &[&Filter], limit: usize) -> Option<Vec<&[u32]>> {
        let find = |f: &[&Filter]| {
            f.iter().fold(Found::Unknown, |found, f| {
                let most = found.limit(limit);
                found.both(f.find(&self.indexes, most))
            })
        };
        match rights::also(self, f, find) {
            Found::Lists(_, lists) => Some(lists),
            _ => None,
        }
    }

    /// Slots that pass the filters, ascending, if the indexes narrow them down.
    fn narrow(&self, f: &[&Filter], limit: usize) -> Option<Vec<u32>> {
        let mut slots = self.lists(f, limit)?.concat();
        slots.sort_unstable();
        slots.dedup();
        let (exact, test) = (self.exact(f).is_some(), self.test(f));
        let shown = slots.into_iter().filter(|s| rights::shows(self, *s));
        Some(self.passing(shown, &test, exact))
    }

    /// The slots of a rule by its index, unless that is not exact.
    pub fn mask(&self, rule: &Filter) -> Option<Mask> {
        rule.exact(&self.indexes)?;
        match rule.find(&self.indexes, self.slots.len()) {
            Found::Lists(_, lists) => Some(Mask::new(self.slots.len(), &lists)),
            _ => None,
        }
    }

    /// What such a mask says about a slot. None if its payload has to be read.
    pub fn listed(&self, slot: u32, mask: &Mask) -> Option<bool> {
        if !self.live(slot) || !mask.has(slot) {
            return Some(false);
        }
        (!self.replaced.has(slot)).then_some(true)
    }

    /// The points that a key with a rule may see, for statistics.
    pub fn visible(&self) -> impl Iterator<Item = u32> + '_ {
        let live = (0..self.slots.len() as u32).filter(|s| self.live(*s));
        live.inspect(|_| tick(1)).filter(|s| rights::may_show(self, *s))
    }

    /// Candidates may come from the index, the answer may not.
    fn shown(&self, mut hits: Vec<(u32, f32)>) -> Vec<(u32, f32)> {
        hits.retain(|h| rights::shows(self, h.0));
        hits
    }

    fn exact(&self, f: &[&Filter]) -> Option<usize> {
        // The lists may come from the rule of the key instead.
        let ([one], false) = (f, rights::active()) else { return None };
        one.exact(&self.indexes)
    }

    /// For slots from `lists`. Reading the payload is slow and not needed if the lists are
    /// exact.
    fn passes(&self, s: u32, f: &Test, exact: bool) -> bool {
        if exact && !self.replaced.has(s) {
            return self.live(s);
        }
        self.check(s, f)
    }

    fn test<'a>(&'a self, filters: &'a [&'a Filter]) -> Test<'a> {
        self.planned(filters, 0)
    }

    /// The same, with as many masks as this much work allows, see `Filter::plan`.
    fn planned<'a>(&'a self, filters: &'a [&'a Filter], mut work: usize) -> Test<'a> {
        let plan = |f: &&'a Filter| f.plan(&self.indexes, self.slots.len(), &mut work);
        let plans: Vec<_> = filters.iter().map(plan).collect();
        let only = plans.iter().all(Said::only);
        let steps = 1 + plans.iter().map(Said::leaves).sum::<usize>() / 64;
        Test { filters, plans, only, reads: filters.iter().any(|f| f.reads() && !self.knows(f)), steps }
    }

    /// Whether points of this part were looked at for the filter before the request.
    fn knows(&self, f: &Filter) -> bool {
        f.known.iter().any(|k| k.generation == self.generation && self.payloads.has_any_of(&k.moment))
    }

    /// Those of the slots that pass, ascending. Payloads in files are read together. As with
    /// `check`, these are candidates: what is returned must pass `rights::shows`.
    fn passing(&self, slots: impl Iterator<Item = u32>, f: &Test, exact: bool) -> Vec<u32> {
        if !f.reads || !self.payloads.any_in_files() {
            return slots.filter(|s| self.passes(*s, f, exact)).collect();
        }
        let (mut out, mut read) = (Vec::new(), Vec::new());
        // The rule for the key comes first. For hidden points, nothing is read for the filter.
        let unknown = slots.filter(|s| rights::may_show(self, *s)).filter(|s| {
            let known = if exact && !self.replaced.has(*s) { Some(self.live(*s)) } else { self.known(*s, f) };
            out.extend(known.filter(|yes| *yes).map(|_| *s));
            let more = known.is_none();
            more && !self.about(*s, |c| f.filters.iter().any(|f| f.rejects(c)))
        });
        self.each_payload(unknown, |s, v| read.extend(self.holds(s, &Doc::Here(v), f.filters).then_some(s)));
        out.extend(read);
        out.sort_unstable();
        out
    }

    /// The same as `matches`, but reads the payload only if it has to.
    fn check(&self, s: u32, f: &Test) -> bool {
        rights::may_show(self, s) && self.known(s, f).unwrap_or_else(|| self.fits(s, f.filters))
    }

    /// None if the payload has to be read. Says nothing about the rule for the key.
    fn known(&self, s: u32, f: &Test) -> Option<bool> {
        tick(f.steps);
        let mut sure = true;
        for p in &f.plans {
            match p.check(s, &self.replaced) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => sure = false,
            }
        }
        let live = self.live(s);
        if sure || !live {
            return Some(live);
        }
        self.answered(s, f.filters)
    }

    /// Some points from everywhere.
    fn sample(&self) -> Vec<u32> {
        // Pseudo-random slots: a fixed step would hit the same group every time in
        // regular data.
        let total = self.slots.len() as u64;
        let sample = (0..1000u64).map(|i| {
            let x = (i + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            ((x ^ (x >> 29)).wrapping_mul(0xbf58_476d_1ce4_e5b9) >> 20) % total.max(1)
        });
        sample.map(|s| s as u32).filter(|s| self.live(*s)).collect()
    }

    /// Share of points that pass, estimated from a sample.
    fn share(&self, f: &Test) -> f64 {
        let sample = self.sample();
        self.passing(sample.iter().copied(), f, false).len() as f64 / sample.len().max(1) as f64
    }

    /// Matching points in id order.
    pub fn scan<'a>(
        &'a self,
        from: Option<PointId>,
        f: Option<&'a [&'a Filter]>,
    ) -> Box<dyn Iterator<Item = u32> + 'a> {
        let narrowed = match f {
            None if !rights::active() => None,
            f => self.narrow(f.unwrap_or(&[]), self.slots.len() / 4),
        };
        if let Some(slots) = narrowed {
            let mut ids: Vec<(PointId, u32)> = slots.into_iter().map(|s| (self.id(s), s)).collect();
            ids.retain(|(id, _)| from.is_none_or(|f| *id >= f));
            ids.sort_unstable();
            return Box::new(ids.into_iter().map(|(_, s)| s));
        }
        let all = self.ids.from(from);
        let filters = match f {
            Some(f) => f,
            None if rights::active() => &[],
            None => return Box::new(all),
        };
        if !self.payloads.any_in_files() {
            return Box::new(all.filter(move |s| self.matches(*s, f)));
        }
        // Payloads in files are read together, more and more of them as nobody knows how many
        // the caller needs.
        let (mut all, total, test) = (all, self.slots.len(), self.test(filters));
        let (mut size, mut ready) = (64, Vec::new().into_iter());
        Box::new(std::iter::from_fn(move || loop {
            if let Some(s) = ready.next() {
                return Some(s);
            }
            let next: Vec<u32> = all.by_ref().take(if size > total / 8 { total } else { size }).collect();
            if next.is_empty() {
                return None;
            }
            size *= 8;
            let shown = next.iter().copied().filter(|s| rights::shows(self, *s));
            let found = Mask::new(total, &[&self.passing(shown, &test, false)]);
            ready = next.into_iter().filter(|s| found.has(*s)).collect::<Vec<_>>().into_iter();
        }))
    }

    /// Whether searches in some vectors go without the index. `total` is for all parts.
    fn compares_all(&self, total: usize) -> bool {
        let slots = self.slots.len();
        let all =
            |d: &Column| total * d.params.size * 4 <= d.params.full_scan || d.indexed + INDEX_FROM < slots;
        self.dense.values().any(all)
    }

    /// Whether a request reads so many payloads from files for this filter that it should not
    /// keep the collection meanwhile.
    fn wants(&self, f: &Filter, complete: bool) -> bool {
        if !self.payloads.many_in_files(self.share) || !f.reads() || f.names_vectors() {
            return false;
        }
        let (one, total) = ([f], self.slots.len());
        let test = self.test(&one);
        if test.only || self.exact(&one).is_some() {
            return false;
        }
        let lists = self.lists(&one, FEW).or_else(|| self.lists(&one, total / 2));
        let may = lists.map_or(total, |l| l.iter().map(|l| l.len()).sum());
        may > TOGETHER && (complete || may <= FEW || self.share(&test) < 0.02)
    }

    pub fn allowed<'a>(
        &'a self,
        f: Option<&'a [&'a Filter]>,
        without: &'a HashSet<u32>,
        among: Option<&[u32]>,
    ) -> Allowed<'a> {
        rights::prepare(self);
        let keep = |s: &u32| !without.contains(s);
        if let Some(set) = among {
            let live = |s: &u32| keep(s) && self.live(*s) && rights::shows(self, *s);
            let mut slots: Vec<u32> = set.iter().copied().filter(live).collect();
            if let Some(f) = f {
                slots = self.passing(slots.into_iter(), &self.test(f), false);
            }
            slots.sort_unstable();
            return Allowed::Few(slots);
        }
        let f = match f {
            Some(f) => f,
            None if rights::active() => &[],
            None => return Allowed::Check(None, without, None),
        };
        if let Some(mut slots) = self.narrow(f, FEW) {
            slots.retain(keep);
            return Allowed::Few(slots);
        }
        let (total, exact) = (self.slots.len(), self.exact(f));
        // Collecting very many short lists, as with times, takes longer than it can save if
        // many points pass.
        let lists = if exact.is_some_and(|n| n < total / 16) { self.lists(f, total) } else { None };
        // Exact lists answer for every slot themselves.
        let test = self.planned(f, if lists.is_some() { 0 } else { MASKS });
        let share = match &lists {
            Some(l) => l.iter().map(|l| l.len()).sum::<usize>() as f64 / total as f64,
            None => self.share(&test),
        };
        // Walking the graph works well unless hardly any point passes.
        if share < 0.02 {
            let all = 0..total as u32;
            return Allowed::Few(self.passing(all.filter(keep), &test, false));
        }
        // Reading the payload of every point on the way is slow, so the indexes reject
        // most of them first. If many pass, only exact lists save enough.
        let rare = share < 0.3;
        let lists = if rare && lists.is_none() { self.lists(f, total / 2) } else { lists };
        let listed = lists.map(|l| {
            let size = l.iter().map(|l| l.len()).sum();
            // The test may have made the same mask.
            let ready = test.plans.iter().find_map(|p| p.mask(size)).cloned();
            let mask = ready.unwrap_or_else(|| Arc::new(Mask::new(total, &l)));
            let mut wide = 1.0;
            if rare && exact.is_none() && !rights::active() {
                let some: Vec<u32> = self.sample().into_iter().filter(|s| mask.has(*s)).collect();
                let left = some.iter().filter(|s| self.known(**s, &test) != Some(false)).count();
                wide = some.len().max(1) as f64 / left.max(1) as f64;
            }
            Listed { mask, exact: exact.is_some(), rare, wide }
        });
        Allowed::Check(Some(test), without, listed)
    }

    fn is_allowed(&self, s: u32, allowed: &Allowed) -> bool {
        match allowed {
            Allowed::Few(slots) => slots.binary_search(&s).is_ok(),
            Allowed::Check(Some(f), without, Some(l)) => {
                l.mask.has(s) && !without.contains(&s) && self.passes(s, f, l.exact)
            }
            Allowed::Check(Some(f), without, None) => !without.contains(&s) && self.check(s, f),
            Allowed::Check(None, without, _) => !without.contains(&s) && self.matches(s, None),
        }
    }

    fn candidates<'a>(&'a self, allowed: &'a Allowed, from: usize) -> Box<dyn Iterator<Item = u32> + 'a> {
        match allowed {
            Allowed::Few(slots) => Box::new(slots.iter().copied()),
            // Many payloads in files are read together.
            Allowed::Check(Some(f), without, l)
                if f.reads
                    && !f.only
                    && self.slots.len() - from > TOGETHER
                    && self.payloads.any_in_files() =>
            {
                let (all, exact) =
                    (from as u32..self.slots.len() as u32, l.as_ref().is_some_and(|l| l.exact));
                let may = all.filter(|s| l.as_ref().is_none_or(|l| l.mask.has(*s)) && !without.contains(s));
                Box::new(self.passing(may, f, exact).into_iter())
            }
            Allowed::Check(..) => {
                Box::new((from as u32..self.slots.len() as u32).filter(|s| self.is_allowed(*s, allowed)))
            }
        }
    }

    /// Closest `k` points with their scores.
    pub fn search(
        &self,
        name: &str,
        q: &Vector,
        k: usize,
        allowed: &Allowed,
        p: SearchParams,
    ) -> ApiResult<Vec<(u32, f32)>> {
        let mut hits = self.nearest(name, q, k, allowed, p, None)?;
        if let Some(metric) = self.distance(name) {
            hits.iter_mut().for_each(|h| h.1 = metric.score(h.1));
        }
        Ok(hits)
    }

    /// Closest `k` points. The hits carry similarities, see `Distance::score`. `counts` has the
    /// statistics of all parts, by default those of this one are used.
    pub fn nearest(
        &self,
        name: &str,
        q: &Vector,
        k: usize,
        allowed: &Allowed,
        p: SearchParams,
        counts: Option<&Counts>,
    ) -> ApiResult<Vec<(u32, f32)>> {
        if p.idf && !self.sparse.get(name).is_some_and(|s| s.idf) {
            return Err(ApiError::BadRequest(format!(
                "Wrong input: the search parameter `idf` needs a sparse vector with the modifier `idf`, which `{name}` is not"
            )));
        }
        let mut top = self.top(k);
        match q {
            Vector::Multi(..) => {
                let mut q = [(name.to_string(), q.clone())];
                self.prepare(&mut q)?;
                self.rank(name, std::slice::from_ref(&q[0].1), k, allowed, |s| s[0])
            }
            Vector::Sparse(terms, weights) => {
                let s = self.sparse.get(name).ok_or_else(|| unknown(name))?;
                let mut scores: HashMap<u32, f32> = HashMap::new();
                let own = (s.idf && counts.is_none()).then(|| self.term_counts(name, terms, None));
                let counts = counts.or(own.as_ref()).filter(|_| s.idf);
                for (i, (t, w)) in terms.iter().zip(weights).enumerate() {
                    let Some(list) = s.lists.get(t) else { continue };
                    let w = w * counts.map_or(1.0, |c| c.rarity(i));
                    tick(1 + list.len() / 4);
                    for (slot, x) in list {
                        if self.is_allowed(*slot, allowed) {
                            *scores.entry(*slot).or_default() += w * x;
                        }
                    }
                }
                scores.into_iter().for_each(|(s, x)| top.add(Hit(x, s)));
                Ok(self.shown(top.finish().into_iter().map(|h| (h.1, h.0)).collect()))
            }
            Vector::Dense(q) => {
                let mut q = q.clone();
                self.prepare_dense(name, &mut q)?;
                let d = &self.dense[name];
                let metric = d.params.distance;
                let quick = d.params.bits > 0 && !p.exact;
                // The scale of the codes comes from all vectors, hidden ones too.
                let rescore = quick && (!p.raw_codes || rights::active());
                let pool = if rescore {
                    // The coarser the codes, the more candidates are compared again.
                    let (more, least) = match d.params.bits {
                        2 if d.params.small => (5.0, 300),
                        8 => (2.0, 20),
                        4 => (2.0, 20),
                        2 => (3.0, 40),
                        _ => (6.0, 100),
                    };
                    let more = p.oversampling.unwrap_or(more).clamp(1.0, 100.0);
                    ((k as f64 * more) as usize).max(k + least)
                } else {
                    k
                };
                let mut top = self.top(pool);
                if quick {
                    self.walk(d, pool, allowed, p, &d.compare(&q), &mut top);
                } else if d.params.bits > 0 {
                    let slots = self.candidates(allowed, 0).filter(|s| d.present[*s as usize]);
                    d.each(slots, |s, row| top.add(Hit(metric.sim(&q, row), s)));
                } else {
                    self.walk(d, pool, allowed, p, &d.compare(&q), &mut top);
                }
                let mut hits = top.finish();
                if rescore {
                    let mut best = self.top(k);
                    // The first ones show how far the codes are off, so that only those of the
                    // others are read that can still be among the best.
                    let first =
                        if d.params.small && p.oversampling.is_none() { (2 * k).max(k + 30) } else { pool };
                    let (first, others) = hits.split_at(first.min(hits.len()));
                    let mut off = 0.0;
                    self.compare_again(d, &q, first, &mut best, &mut off);
                    let off = (off / first.len().max(1) as f64).sqrt() as f32;
                    let least = best.least();
                    // Numbers near the largest possible ones say nothing about the others.
                    let near = if off.is_finite() && least.is_finite() {
                        others.partition_point(|h| h.0 + UNSURE * off >= least)
                    } else {
                        others.len()
                    };
                    self.compare_again(d, &q, &others[..near], &mut best, &mut 0.0);
                    hits = best.finish();
                }
                Ok(self.shown(hits.into_iter().map(|h| (h.1, h.0)).collect()))
            }
        }
    }

    /// Compares candidates by their original vectors. Adds up the squares of what the codes
    /// were off.
    fn compare_again(&self, d: &Column, q: &[f32], all: &[Hit], best: &mut Top, off: &mut f64) {
        // In parts: these vectors may not fit in memory together.
        for part in all.chunks(1024) {
            tick(part.len());
            let mut part = part.to_vec();
            part.sort_unstable_by_key(|h| h.1);
            let slots: Vec<u32> = part.iter().map(|h| h.1).collect();
            d.few(&slots, |s, row| {
                let sim = d.params.distance.sim(q, row);
                if let Ok(at) = part.binary_search_by_key(&s, |h| h.1) {
                    *off += f64::from(sim - part[at].0).powi(2);
                }
                best.add(Hit(sim, s));
            });
        }
    }

    /// Whether a search for `k` points compares all of them.
    fn scans(&self, d: &Column, k: usize, p: SearchParams) -> bool {
        let small = self.slots.len().max(p.slots) * d.params.size * 4 <= d.params.full_scan;
        p.exact || small || k >= d.indexed / 4
    }

    /// Numbers in a row of a vector, and whether points can have several rows. None for sparse ones.
    pub fn row(&self, name: &str) -> Option<(usize, bool)> {
        let dense = self.dense.get(name).map(|d| (d.params.size, false));
        dense.or(self.multi.get(name).map(|x| (x.params.size, true)))
    }

    /// Whether searches compare short codes first.
    pub fn compressed(&self, name: &str) -> bool {
        self.dense.get(name).is_some_and(|d| d.params.bits > 0)
    }

    /// Whether a search in these vectors may miss some of the nearest points.
    pub fn approximate(&self, name: &str, k: usize, p: SearchParams) -> bool {
        let Some(d) = self.dense.get(name) else { return false };
        !p.exact && (d.params.bits > 0 || !self.scans(d, k, p))
    }

    /// Collects the nearest points from the graph and from vectors outside it.
    fn walk(
        &self,
        d: &Column,
        k: usize,
        allowed: &Allowed,
        p: SearchParams,
        near: &impl Fn(u32) -> f32,
        top: &mut Top,
    ) {
        let few = matches!(allowed, Allowed::Few(_));
        let start = if few || p.complete || self.scans(d, k, p) { 0 } else { d.indexed };
        if start > 0 {
            // Several parts find more together, so each may look less far. Measured with 2 to 16
            // parts, this finds more than an undivided index, for less than twice the work.
            let mut usual = d.params.ef_construct.max(SEARCH_EF) as f64 / (self.share as f64).sqrt();
            // The lists are those of one condition. Which of their slots fail the others, the
            // indexes of those know.
            let fails = |s: u32| match allowed {
                Allowed::Check(Some(f), ..) => self.known(s, f) == Some(false),
                _ => false,
            };
            let among = match allowed {
                Allowed::Check(_, _, Some(l)) if l.rare => {
                    // The time must not depend on what is in points that a rule hides.
                    let skip = !l.exact && !rights::active();
                    if skip {
                        // Nodes that fail are no steps on the way, so the search looks further.
                        usual *= l.wide.sqrt();
                    }
                    Some(Among { mask: &l.mask, fails: if skip { Some(&fails) } else { None } })
                }
                _ => None,
            };
            let ef = p.ef.unwrap_or(usual.ceil() as usize).max(k);
            // Nodes that are being inserted right now are compared one by one below.
            let ok =
                |s: u32| (s as usize) < d.indexed && d.present[s as usize] && self.is_allowed(s, allowed);
            let found = d.graph.search(ef, near, &ok, among);
            let seen: HashSet<u32> =
                if d.open.is_empty() { HashSet::new() } else { found.iter().map(|h| h.1).collect() };
            found.into_iter().for_each(|h| top.add(h));
            let open = d.open.iter().filter(|(s, missing)| *missing && !seen.contains(s) && ok(*s));
            open.for_each(|(s, _)| top.add(Hit(near(*s), *s)));
        }
        for s in self.candidates(allowed, start).filter(|s| d.present[*s as usize]) {
            top.add(Hit(near(s), s));
        }
    }

    /// Best `k` points by any score computed from similarities to example vectors.
    pub fn rank(
        &self,
        name: &str,
        examples: &[Vector],
        k: usize,
        allowed: &Allowed,
        score: impl Fn(&[f32]) -> f32,
    ) -> ApiResult<Vec<(u32, f32)>> {
        let mut top = self.top(k);
        let mut sims = vec![0.0; examples.len()];
        if let Some(d) = self.dense.get(name) {
            let slots = self.candidates(allowed, 0).filter(|s| d.present[*s as usize]);
            d.each(slots, |s, row| {
                tick(1 + examples.len());
                for (sim, e) in sims.iter_mut().zip(examples) {
                    *sim = self.similarity(name, e, &Raw::Rows(Cow::Borrowed(row)));
                }
                top.add(Hit(score(&sims), s));
            });
            return Ok(self.shown(top.finish().into_iter().map(|h| (h.1, h.0)).collect()));
        }
        let rows = examples.iter().map(Vector::rows).sum::<usize>();
        for s in self.candidates(allowed, 0) {
            let Some(own) = self.vector_ref(name, s)? else { continue };
            // Every row is compared with every row of the examples.
            let size = match &own {
                Raw::Rows(rows) => rows.len(),
                Raw::Sparse(ids, _) => ids.len(),
            };
            tick(1 + size / 64 * rows);
            for (sim, e) in sims.iter_mut().zip(examples) {
                *sim = self.similarity(name, e, &own);
            }
            top.add(Hit(score(&sims), s));
        }
        Ok(self.shown(top.finish().into_iter().map(|h| (h.1, h.0)).collect()))
    }

    fn vector_ref(&self, name: &str, slot: u32) -> ApiResult<Option<Raw<'_>>> {
        let i = slot as usize;
        if let Some(d) = self.dense.get(name) {
            return Ok(d.present[i].then(|| Raw::Rows(d.at(slot))));
        }
        if let Some(x) = self.multi.get(name) {
            return Ok(x.vectors[i].as_ref().map(|v| Raw::Rows(v.floats())));
        }
        let s = self.sparse.get(name).ok_or_else(|| unknown(name))?;
        Ok(s.vectors[i].as_ref().map(|(t, v)| Raw::Sparse(t, v)))
    }

    /// `a` must have been prepared for the vector `name`.
    fn similarity(&self, name: &str, a: &Vector, b: &Raw) -> f32 {
        match (a, b) {
            (Vector::Sparse(t, v), Raw::Sparse(u, w)) => sparse_dot(t, v, u, w),
            (Vector::Dense(a), Raw::Rows(b)) => self.dense[name].params.distance.sim(a, b),
            (Vector::Multi(n, a), Raw::Rows(b)) => max_sim(self.multi[name].params.distance, *n, a, b),
            _ => f32::NEG_INFINITY,
        }
    }

    /// Similarity of two stored points.
    pub fn between(&self, name: &str, a: u32, b: u32) -> f32 {
        match (self.vector(a, name), self.vector_ref(name, b)) {
            (Some(a), Ok(Some(b))) => self.similarity(name, &a, &b),
            _ => f32::NEG_INFINITY,
        }
    }

    /// The same for vectors that come from another part.
    pub fn alike(&self, name: &str, a: &Vector, b: &Vector) -> f32 {
        let b = match b {
            Vector::Dense(v) | Vector::Multi(_, v) => Raw::Rows(Cow::Borrowed(v)),
            Vector::Sparse(t, v) => Raw::Sparse(t, v),
        };
        self.similarity(name, a, &b)
    }

    fn top(&self, k: usize) -> Top<'_> {
        let heap = match self.share {
            1 => Heap::Slots(BinaryHeap::new()),
            _ => Heap::Ids(&self.ids, BinaryHeap::new()),
        };
        Top { k, heap }
    }

    /// The first step to other settings of vectors: those whose originals are in a file get
    /// their new form. That takes a while and can fail, but nothing changes yet. No point may
    /// change until `change_index`.
    pub fn prepare_index(&self, new: &BTreeMap<String, Params>) -> Result<Vec<(String, Column)>, String> {
        let all = self.dense.iter().filter(|(_, d)| d.is_unsure());
        let all = all.filter_map(|(n, d)| Some((n, d, new.get(n).filter(|p| p.bits != d.params.bits)?)));
        all.map(|(n, d, p)| {
            let next = Params { cache: d.params.cache.clone(), ..p.clone() };
            Ok((n.clone(), d.changed(next, |slot| self.slots[slot as usize] != Place::NONE)?))
        })
        .collect()
    }

    /// Memory for these settings of vectors and payloads: how much more it is in the end, and
    /// how much on the way.
    pub fn index_cost(&self, new: &BTreeMap<String, Params>, payloads_here: bool) -> (usize, usize) {
        // Those that are on their way are expected already.
        let moves = if payloads_here { self.payloads.in_files() - self.payloads.expected() } else { 0 };
        let (mut more, mut meanwhile) = (moves, moves);
        for (name, d) in &self.dense {
            let Some(p) = new.get(name) else { continue };
            let slots = d.used_slots(0);
            let small = self.slots.len() < INDEX_FROM;
            let graph = |m: usize| if m == 0 || small { 0 } else { Hnsw::estimate(m, slots) };
            more += graph(p.m).saturating_sub(graph(d.params.m));
            if p.bits != d.params.bits {
                let (old, new) = (Column::cost(&d.params) * slots, Column::cost(p) * slots);
                more += new.saturating_sub(old);
                meanwhile += if d.is_unsure() { new } else { new.saturating_sub(old) };
            }
        }
        (more, meanwhile.max(more))
    }

    /// The second step. Builds the index again where its settings changed.
    pub fn change_index(&mut self, new: &BTreeMap<String, Params>, ready: Vec<(String, Column)>) {
        let mut ready: HashMap<String, Column> = ready.into_iter().collect();
        for (name, d) in &mut self.dense {
            let Some(p) = new.get(name) else { continue };
            (d.params.full_scan, d.params.small) = (p.full_scan, p.small);
            if let Some(column) = ready.remove(name) {
                *d = column;
            } else if p.bits != d.params.bits {
                d.change(Params { cache: d.params.cache.clone(), ..p.clone() });
            } else if (p.m, p.ef_construct) != (d.params.m, d.params.ef_construct) {
                (d.params.m, d.params.ef_construct) = (p.m, p.ef_construct);
                d.graph = Hnsw::new(p.m, p.ef_construct);
                d.indexed = 0;
                d.open.clear();
                d.stored = 0;
            }
        }
    }

    pub fn graph_empty(&self, name: &str) -> Option<Hnsw> {
        let p = &self.dense.get(name)?.params;
        Some(Hnsw::new(p.m, p.ef_construct))
    }

    pub fn slots(&self) -> usize {
        self.slots.len()
    }

    /// Names of vectors whose graph is not begun, so that one from a file helps.
    pub fn graphs_wanted(&self) -> Vec<String> {
        let wanted = |d: &Column| d.params.m > 0 && d.indexed == 0 && self.slots.len() >= INDEX_FROM;
        self.dense.iter().filter(|(_, d)| wanted(d)).map(|(n, _)| n.clone()).collect()
    }

    /// Names of vectors whose graph has grown since it was stored.
    pub fn graphs_grown(&self) -> Vec<String> {
        let grown = |d: &Column| {
            d.open.is_empty()
                && d.indexed >= 10_000 / self.share
                && d.indexed - d.stored.min(d.indexed) > d.indexed / 20
        };
        self.dense.iter().filter(|(_, d)| grown(d)).map(|(n, _)| n.clone()).collect()
    }

    pub fn graph_is_stored(&mut self, name: &str) {
        self.graph_is_left(name);
        // The new file took the place of an outdated one.
        if let Some(d) = self.dense.get_mut(name).filter(|d| d.indexed > 0) {
            d.outdated = false;
        }
    }

    /// It could not be stored. That is tried again when it has grown further.
    pub fn graph_is_left(&mut self, name: &str) {
        if let Some(d) = self.dense.get_mut(name) {
            d.stored = d.indexed;
        }
    }

    pub fn graph_settings(&self, name: &str) -> Option<Value> {
        let p = &self.dense.get(name)?.params;
        Some(crate::stored::settings(p.size, p.m, p.ef_construct, &format!("{:?}", p.distance)))
    }

    /// Settings, and up to which slot the graph is complete.
    pub fn graph_head(&self, name: &str) -> Option<(Value, usize)> {
        let d = self.dense.get(name)?;
        Some((self.graph_settings(name)?, d.indexed))
    }

    pub fn graph_nodes(&self, name: &str, slots: std::ops::Range<usize>) -> Vec<crate::stored::Node> {
        let Some(d) = self.dense.get(name) else { return Vec::new() };
        let mut out = Vec::with_capacity(slots.len());
        let live = slots.filter(|s| d.present[*s] && self.live(*s as u32));
        d.try_each(live.map(|s| s as u32), |slot, v| {
            // Without its checksum, a node is of no use.
            let Ok(v) = v else { return };
            let (level, links) = d.graph.node(slot as usize);
            out.push(crate::stored::Node {
                slot,
                id: self.id(slot),
                sum: crate::stored::checksum(v),
                level,
                links,
            });
        });
        out
    }

    /// Appends the checksums of vectors.
    pub fn graph_sums(&self, name: &str, slots: std::ops::Range<usize>, out: &mut Vec<Sum>) {
        let start = slots.start;
        out.resize(slots.end, Sum::Absent);
        let Some(d) = self.dense.get(name) else { return };
        let live = slots.filter(|s| d.present[*s] && self.live(*s as u32));
        d.try_each(live.map(|s| s as u32), |slot, v| {
            out[slot as usize] = v.map_or(Sum::Unknown, |v| Sum::Of(crate::stored::checksum(v)))
        });
        debug_assert!(out.len() >= start);
    }

    pub fn any_outdated(&self) -> bool {
        self.dense.values().any(|d| d.outdated)
    }

    /// Names of vectors whose graph was given up. The files are of no use any more.
    pub fn graphs_outdated(&mut self) -> Vec<String> {
        let all =
            self.dense.iter_mut().filter_map(|(n, d)| std::mem::take(&mut d.outdated).then(|| n.clone()));
        all.collect()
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

    /// Whether `index_step` has work for graph nodes that are reserved.
    pub fn index_begun(&self) -> bool {
        let begun = |d: &Column| d.params.m > 0 && (d.indexed < d.graph.len() || !d.open.is_empty());
        self.dense.values().any(begun)
    }

    /// Whether `index_reserve` has graph nodes to reserve.
    pub fn index_due(&self) -> bool {
        let (total, share) = (self.slots.len(), self.share);
        let lacks = |d: &Column| d.params.m > 0 && d.graph.len() < total && due(d, total, share);
        self.dense.values().any(lacks)
    }

    /// Reserves graph nodes for vectors that are not indexed yet.
    pub fn index_reserve(&mut self) -> bool {
        let (total, share) = (self.slots.len(), self.share);
        let mut any = false;
        for d in self.dense.values_mut().filter(|d| d.params.m > 0) {
            if due(d, total, share) {
                d.graph.grow(total);
                any = true;
            }
            any |= !d.open.is_empty();
        }
        any
    }

    /// Inserts the next vectors with several threads. Runs beside searches.
    pub fn index_step(&self, threads: usize) -> Vec<(String, usize)> {
        let mut done = Vec::new();
        for (name, d) in &self.dense {
            if !d.open.is_empty() {
                let part = &d.open[d.open.len().saturating_sub(64 * threads)..];
                std::thread::scope(|s| {
                    for slots in part.chunks(part.len().div_ceil(threads)) {
                        s.spawn(move || {
                            for (i, _) in slots.iter().filter(|(i, _)| self.live(*i)) {
                                d.insert(*i);
                            }
                        });
                    }
                });
                done.push((name.clone(), d.indexed));
                continue;
            }
            let end = (d.indexed + 64 * threads).min(d.graph.len());
            if end <= d.indexed {
                continue;
            }
            let next = std::sync::atomic::AtomicUsize::new(d.indexed);
            let work = || loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= end {
                    break;
                }
                if d.present[i] && self.live(i as u32) {
                    d.insert(i as u32);
                }
            };
            // The first nodes would not see each other when added in parallel.
            if threads == 1 || d.indexed < 64 * threads {
                work();
            } else {
                std::thread::scope(|s| (0..threads).for_each(|_| drop(s.spawn(work))));
            }
            done.push((name.clone(), end));
        }
        done
    }

    pub fn index_commit(&mut self, done: Vec<(String, usize)>, threads: usize) {
        for (name, end) in done {
            let d = self.dense.get_mut(&name).expect("vector names do not change while indexing");
            if d.open.is_empty() {
                d.indexed = end;
            } else {
                d.open.truncate(d.open.len().saturating_sub(64 * threads));
            }
        }
    }

    /// Turns a query into the kind of vector stored under `name`.
    pub fn fit(&self, name: &str, q: Vector) -> ApiResult<Vector> {
        if !self.has_vector_name(name) {
            return Err(unknown(name));
        }
        match q {
            Vector::Dense(v) if self.multi.contains_key(name) => Ok(Vector::Multi(v.len(), v)),
            Vector::Dense(_) if self.dense.contains_key(name) => Ok(q),
            Vector::Sparse(..) if self.sparse.contains_key(name) => Ok(q),
            Vector::Multi(..) if self.multi.contains_key(name) => Ok(q),
            _ => Err(ApiError::BadRequest(format!(
                "Wrong input: vector `{name}` is of another kind than the query"
            ))),
        }
    }
}

/// Looks for the filters in a request and finds out which points pass, where that means
/// reading many payloads from files. Changes and other requests go on meanwhile. To be kept
/// until the request is answered. `complete` is for requests that look at all points.
pub fn prepare(parts: &[RwLock<Inner>], body: &Value, complete: bool) -> ApiResult<Prepared> {
    fn filters<'a>(body: &'a Value, complete: bool, out: &mut Vec<(&'a Value, bool)>) {
        let q = &body["query"];
        let nearest = q.is_array() || q.is_u64() || q.is_string() || !q["nearest"].is_null();
        let complete = complete || !nearest || body["params"]["exact"] == json!(true);
        if body["filter"].is_object() && !out.iter().any(|f| f.0 == &body["filter"] && (f.1 || !complete)) {
            out.push((&body["filter"], complete));
        }
        match &body["prefetch"] {
            Value::Array(parts) => parts.iter().for_each(|p| filters(p, false, out)),
            one @ Value::Object(_) => filters(one, false, out),
            _ => {}
        }
    }
    let mut all = Vec::new();
    let many = |lock: &RwLock<Inner>| {
        let inner = lock.read();
        inner.payloads.many_in_files(inner.share)
    };
    if parts.iter().any(many) {
        filters(body, complete, &mut all);
    }
    let total = if all.is_empty() { 0 } else { parts.iter().map(|p| p.read().slots()).sum() };
    let mut known = Vec::new();
    for (v, complete) in all {
        let Some(f) = Filter::parse(Some(v))? else { continue };
        let mut found = Vec::new();
        for lock in parts {
            let (complete, payloads, sample) = {
                let inner = lock.read();
                let places: Vec<Place> = inner.sample().into_iter().map(|s| inner.place(s)).collect();
                (complete || inner.compares_all(total), inner.payloads.clone(), places)
            };
            if !complete && f.reads() && !rights::active() {
                // The system keeps what was read, so the next step takes no time.
                payloads.each(sample.into_iter().map(|p| (p, ())), &mut |_, _| {});
            }
            let wanted = lock.read().wants(&f, complete);
            if wanted {
                found.extend(look_through(lock, &f).map(Arc::new));
            }
        }
        if !found.is_empty() {
            known.push((v.clone(), found));
        }
    }
    // Points may change before the request reads them.
    rights::forget();
    Ok(Prepared::new(known))
}

/// None if the slots get new numbers meanwhile.
fn look_through(lock: &RwLock<Inner>, f: &Filter) -> Option<Known> {
    let one = [f];
    let (generation, moment, may, total) = {
        let inner = lock.read();
        rights::prepare(&inner);
        let total = inner.slots.len();
        let may = inner.lists(&one, total / 2).map(|l| Mask::new(total, &l));
        (inner.generation, inner.payloads.moment(), may, total as u32)
    };
    let mut passed = Mask::default();
    for from in (0..total).step_by(1 << 16) {
        let mut read = Vec::new();
        let (payloads, schema) = {
            let inner = lock.read();
            if inner.generation != generation {
                return None;
            }
            let test = inner.test(&one);
            let part = (from..total.min(from + (1 << 16))).filter(|s| may.as_ref().is_none_or(|m| m.has(*s)));
            for s in part.filter(|s| rights::may_show(&inner, *s)) {
                match inner.known(s, &test) {
                    Some(true) => passed.add(s),
                    None if !inner.about(s, |c| f.rejects(c)) => {
                        read.push((inner.place(s), (s, inner.id(s))))
                    }
                    _ => {}
                }
            }
            (inner.payloads.clone(), inner.schema().clone())
        };
        payloads.each(read.into_iter(), &mut |(s, id), raw| {
            let ctx = Ctx { id: *id, has_vector: &|_| false, schema: &schema };
            if f.matches(&Doc::Here(readable(raw).view()), &ctx) {
                passed.add(*s);
            }
        });
    }
    Some(Known { generation, moment, passed })
}

/// Payloads that are read once nobody waits for the collection any more.
pub struct Later {
    payloads: Payloads,
    places: Vec<Place>,
}

impl Later {
    pub fn each(self, mut f: impl FnMut(View)) {
        let all = self.places.into_iter().map(|p| (p, ()));
        self.payloads.each(all, &mut |_, raw| f(readable(raw).view()));
    }
}

impl Inner {
    /// Calls `f` with the payloads of all points that pass, unless many are in files.
    pub fn each_passing(&self, filter: Option<&Filter>, mut f: impl FnMut(View)) -> Option<Later> {
        let one = filter.map(|f| vec![f]);
        let slots = self.scan(None, one.as_deref());
        if !self.payloads.many_in_files(self.share) {
            self.each_payload(slots, |_, v| f(v));
            return None;
        }
        let places = slots.map(|s| self.place(s)).collect();
        Some(Later { payloads: self.payloads.clone(), places })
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

/// Whether so many vectors wait for the graph that it should take them in. What waits is
/// compared one by one, so it counts for all parts together.
fn due(d: &Column, total: usize, share: usize) -> bool {
    let waiting = total - d.indexed;
    waiting >= INDEX_FROM || (d.indexed > 0 && waiting >= INDEX_FROM / 4 / share)
}

fn max_sim(metric: Distance, size: usize, a: &[f32], b: &[f32]) -> f32 {
    let best = |row: &[f32]| b.chunks(size).map(|x| metric.sim(row, x)).fold(f32::NEG_INFINITY, f32::max);
    a.chunks(size).map(best).sum()
}

fn sparse_dot(t: &[u32], v: &[f32], u: &[u32], w: &[f32]) -> f32 {
    let (mut i, mut j, mut sum) = (0, 0, 0.0);
    while i < t.len() && j < u.len() {
        match t[i].cmp(&u[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                sum += v[i] * w[j];
                i += 1;
                j += 1;
            }
        }
    }
    sum
}

/// The best `k` hits.
struct Top<'a> {
    k: usize,
    heap: Heap<'a>,
}

/// Points with the same score come in the order of their slots. Those of several parts cannot
/// be compared, so there the ids decide, also about which ones are left out.
enum Heap<'a> {
    Slots(BinaryHeap<Reverse<Hit>>),
    Ids(&'a Ids, BinaryHeap<Reverse<Named>>),
}

#[derive(PartialEq)]
struct Named(f32, PointId, u32);

impl Eq for Named {}
impl PartialOrd for Named {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Named {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0).then(other.1.cmp(&self.1))
    }
}

fn put<T: Ord>(heap: &mut BinaryHeap<Reverse<T>>, k: usize, h: T) {
    if heap.len() < k {
        heap.push(Reverse(h));
    } else if heap.peek().is_some_and(|w| h > w.0) {
        heap.pop();
        heap.push(Reverse(h));
    }
}

impl Top<'_> {
    fn add(&mut self, h: Hit) {
        match &mut self.heap {
            Heap::Slots(heap) => put(heap, self.k, h),
            Heap::Ids(ids, heap) => {
                let far = heap.peek().is_some_and(|w| h.0.total_cmp(&w.0 .0) == Ordering::Less);
                if !far || heap.len() < self.k {
                    put(heap, self.k, Named(h.0, ids.of(h.1), h.1));
                }
            }
        }
    }

    /// The lowest score so far.
    fn least(&self) -> f32 {
        let least = match &self.heap {
            Heap::Slots(heap) => heap.peek().map(|h| h.0 .0),
            Heap::Ids(_, heap) => heap.peek().map(|h| h.0 .0),
        };
        least.unwrap_or(f32::NEG_INFINITY)
    }

    fn finish(self) -> Vec<Hit> {
        match self.heap {
            Heap::Slots(heap) => heap.into_sorted_vec().into_iter().map(|r| r.0).collect(),
            Heap::Ids(_, heap) => heap.into_sorted_vec().into_iter().map(|r| Hit(r.0 .0, r.0 .2)).collect(),
        }
    }
}

fn unknown(name: &str) -> ApiError {
    ApiError::BadRequest(format!("Wrong input: Not existing vector name error: {name}"))
}

/// The sum of some vectors, and how many there are.
#[derive(Default)]
pub struct Total(Vec<f32>, usize);

impl Total {
    pub fn add(&mut self, v: &[f32]) {
        // The neutral value, also for a negative zero.
        self.0.resize(v.len(), -0.0);
        self.0.iter_mut().zip(v).for_each(|(sum, x)| *sum += x);
        self.1 += 1;
    }

    pub fn is_empty(&self) -> bool {
        self.1 == 0
    }

    fn mean(self) -> Vec<f32> {
        self.0.into_iter().map(|x| x / self.1 as f32).collect()
    }
}

/// Combined query for the `average_vector` recommendation strategy.
pub fn average(positive: Total, negative: Total) -> Vec<f32> {
    let p = positive.mean();
    if negative.is_empty() {
        return p;
    }
    p.iter().zip(negative.mean()).map(|(p, n)| p + p - n).collect()
}

/// Vectors with fewer dimensions keep more bits for `on_disk`: a code needs a certain length
/// to tell neighbours apart.
fn bits_on_disk(size: u64) -> u8 {
    match size {
        128.. => 2,
        64.. => 4,
        _ => 8,
    }
}

/// Bits per dimension for searches. All methods use the same kind of codes, in the
/// size that was asked for. `small` is about vectors with `on_disk`, see `parse_params`.
fn bits_of(v: &Value, whole: &Value, small: bool) -> ApiResult<u8> {
    let bad = |m: String| ApiError::BadRequest(m);
    let own = [v, whole].into_iter().map(|v| &v["quantization_config"]).find(|q| q.is_object());
    let turbo = |t: &Value| match t.as_str() {
        Some("turbo4") => 4,
        Some("turbo8" | "turbo16") => 8,
        _ => 0,
    };
    let Some(q) = own else {
        let on_disk = if small { bits_on_disk(v["size"].as_u64().unwrap_or(0)) } else { 8 };
        return Ok(if v["on_disk"] == json!(true) { on_disk } else { turbo(&v["datatype"]) });
    };
    let (kind, given) = q
        .as_object()
        .and_then(|o| o.iter().find(|(_, v)| !v.is_null()))
        .ok_or_else(|| bad("`quantization_config` needs `scalar`, `product`, `binary` or `turbo`".into()))?;
    let pick = |key: &str, default: &str, all: &[(&str, u8)]| {
        let name = given[key].as_str().unwrap_or(default);
        let found = all.iter().find(|x| x.0 == name).map(|x| x.1);
        found.ok_or_else(|| bad(format!("unknown `{key}` `{name}` for the quantization `{kind}`")))
    };
    match kind.as_str() {
        "scalar" => pick("type", "", &[("int8", 8)]),
        "product" => pick("compression", "", &[("x4", 8), ("x8", 4), ("x16", 2), ("x32", 1), ("x64", 1)]),
        "binary" => pick("encoding", "one_bit", &[("one_bit", 1), ("one_and_half_bits", 2), ("two_bits", 2)]),
        "turbo" => {
            pick("bits", "bits4", &[("bits1", 1), ("bits1_5", 2), ("bits2", 2), ("bits4", 4), ("bits8", 8)])
        }
        _ => Err(bad(format!("quantization `{kind}` is not supported"))),
    }
}

/// With `small`, `on_disk` means codes of 2 bits instead of 8. Collections from the time
/// before that keep the 8 bits, because their results could change.
pub fn parse_params(v: &Value, whole: &Value, small: bool) -> ApiResult<Params> {
    let bad = |m: String| ApiError::BadRequest(m);
    let size = v["size"].as_u64().filter(|s| (1..=65536).contains(s));
    let name = v["distance"].as_str().unwrap_or_default();
    let hnsw = &whole["hnsw_config"];
    let multi = v.get("multivector_config").is_some_and(|x| !x.is_null());
    let own =
        |k: &str, default: u64| v["hnsw_config"][k].as_u64().or(hnsw[k].as_u64()).unwrap_or(default) as usize;
    Ok(Params {
        size: size.ok_or_else(|| bad("vector size must be between 1 and 65536".into()))? as usize,
        distance: match Distance::parse(name) {
            Some(Distance::Cosine) if v["datatype"] == json!("uint8") => Distance::CosineRaw,
            Some(d) => d,
            None => return Err(bad(format!("unknown distance `{name}`"))),
        },
        // Zero turns the index off, or leaves it to `payload_m`. One index serves both here.
        m: match own("m", 16) {
            0 => own("payload_m", 0).min(128),
            m => m.min(128),
        },
        ef_construct: own("ef_construct", 100).clamp(4, 4096),
        full_scan: own("full_scan_threshold", FULL_SCAN_KB).saturating_mul(1024),
        multi,
        small: small && !v["quantization_config"].is_object() && !whole["quantization_config"].is_object(),
        bits: match bits_of(v, whole, small)? {
            _ if multi => 0,
            // These take one byte already.
            8 if v["datatype"] == json!("uint8") && v["on_disk"] != json!(true) => 0,
            // Sums of differences do not survive a rotation.
            1..8 if name == "Manhattan" => 8,
            bits => bits,
        },
        kind: match v["datatype"].as_str() {
            None | Some("float32" | "turbo4" | "turbo8" | "turbo16") => Type::Full,
            Some("float16") => Type::Half,
            Some("uint8") => Type::Bytes,
            Some(t) => return Err(bad(format!("unknown datatype `{t}`"))),
        },
        cache: PathBuf::new(),
    })
}

/// Settings that change resource use but not results are accepted and reported.
pub fn ignored_settings(config: &Value, small: bool) -> Vec<String> {
    let mut out = Vec::new();
    let named = config["vectors"].as_object().into_iter().flat_map(|o| o.values());
    if config["quantization_config"].is_object()
        && named.chain([&config["vectors"]]).any(|v| v["multivector_config"].is_object())
    {
        out.push("quantization_config: multi-vectors are not compressed".to_string());
    }
    let mut check = |at: &str, v: &Value| {
        let q = &v["quantization_config"];
        if q["product"].is_object() {
            out.push(format!(
                "{at}quantization_config: codes of the size that product quantization would have"
            ));
        }
        if q["product"]["compression"] == json!("x64") {
            out.push(format!("{at}quantization_config: x32 is the strongest compression"));
        }
        if q["binary"]["encoding"] == json!("one_and_half_bits") || q["turbo"]["bits"] == json!("bits1_5") {
            out.push(format!("{at}quantization_config: 2 bits are used instead of 1.5"));
        }
        if v["on_disk"] == json!(true) {
            let bits = parse_params(v, config, small).map_or(8, |p| p.bits);
            let more = if small || bits != 8 || q.is_object() || config["quantization_config"].is_object() {
                ""
            } else {
                "; set `on_disk` again for codes that need less memory"
            };
            out.push(format!(
                "{at}on_disk: originals are on disk, codes of {bits} bits per dimension stay in memory{more}"
            ));
        }
        if v["datatype"].as_str().is_some_and(|t| t.starts_with("turbo")) {
            out.push(format!("{at}datatype: originals are kept as float32, searches use codes of that size"));
        }
    };
    check("", config);
    check("vectors.", &config["vectors"]);
    if let Some(named) = config["vectors"].as_object() {
        named.iter().filter(|(_, v)| v.is_object()).for_each(|(n, v)| check(&format!("vectors.{n}."), v));
    }
    for k in ["shard_number", "replication_factor", "write_consistency_factor"] {
        let used = k == "shard_number" && crate::parts::number(config).is_ok_and(|n| n > 1);
        if !used && config[k].as_u64().is_some_and(|n| n > 1) {
            out.push(format!("{k} has no effect: the server runs as a single node"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn random(x: &mut u64) -> f32 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        (*x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    }

    /// Groups of similar vectors, as real data has them.
    fn vector(seed: u64, size: usize) -> Vec<f32> {
        let (mut a, mut b) = ((seed % 500 + 1) * 0x9e37_79b9_7f4a_7c15, (seed + 1) * 0xbf58_476d_1ce4_e5b9);
        (0..size).map(|_| random(&mut a) + random(&mut b)).collect()
    }

    fn filled(points: u64, size: usize, vector: impl Fn(u64, usize) -> Vec<f32>) -> Inner {
        let mut c = put_some(plain(size), points, 0..points, |i| Some(vector(i, size)));
        build(&mut c);
        c
    }

    fn plain(size: usize) -> Params {
        Params {
            size,
            distance: Distance::Cosine,
            m: 16,
            ef_construct: 100,
            full_scan: 0,
            multi: false,
            bits: 0,
            small: false,
            kind: Type::Full,
            cache: PathBuf::new(),
        }
    }

    /// The index is not begun.
    fn put_all(
        params: Params,
        ids: impl Iterator<Item = u64>,
        vector: impl Fn(u64) -> Option<Vec<f32>>,
    ) -> Inner {
        put_some(params, 6000, ids, vector)
    }

    fn put_some(
        params: Params,
        points: u64,
        ids: impl Iterator<Item = u64>,
        vector: impl Fn(u64) -> Option<Vec<f32>>,
    ) -> Inner {
        let distance = params.distance;
        let mut c = Inner::new(&[(String::new(), params)].into(), &BTreeMap::new());
        for (f, kind) in [("tenth", "integer"), ("area", "integer"), ("time", "float")] {
            c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
        }
        for i in ids {
            let v = vector(i).map(|mut v| {
                distance.prepare(&mut v);
                (String::new(), Vector::Dense(v))
            });
            let payload = json!({ "tenth": i.wrapping_mul(7919) / 7 % 10, "area": i % 500 / 50, "time": i.wrapping_mul(7919) % points, "text": "some words" });
            let vectors = v.into_iter().collect();
            let payload = serde_json::from_value(payload).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors }));
        }
        c
    }

    fn build(c: &mut Inner) {
        while c.dense[""].indexed < c.slots.len() || !c.dense[""].open.is_empty() {
            c.index_reserve();
            let done = c.index_step(4);
            c.index_commit(done, 4);
        }
    }

    /// Prints time and accuracy for each way through a filtered search.
    fn compare(points: u64, size: usize, queries: u64) {
        let c = filled(points, size, vector);
        // The values of `area` belong to similar vectors, those of `tenth` to any.
        for (key, tenths) in
            [("tenth", 1), ("tenth", 2), ("tenth", 5), ("area", 1), ("area", 2), ("time", 2), ("time", 5)]
        {
            let any: Vec<u64> = (0..tenths).collect();
            let test = if key == "time" {
                json!({"key": key, "range": {"lt": points * tenths / 10}})
            } else {
                json!({"key": key, "match": {"any": any}})
            };
            let f = Filter::parse(Some(&json!({ "must": [test] }))).unwrap().unwrap();
            let (f, none, no) = ([&f], HashSet::new(), Indexes(HashMap::new(), HashMap::new()));
            let run = |way: &str| {
                let (mut found, start) = (Vec::new(), Instant::now());
                for q in 0..queries {
                    let q = Vector::Dense(vector(points + q * 7, size));
                    let total = c.slots.len();
                    let allowed = match way {
                        "payload" => {
                            let plans = vec![f[0].plan(&no, 0, &mut 0)];
                            let test = Test { filters: &f, plans, only: false, reads: true, steps: 1 };
                            Allowed::Check(Some(test), &none, None)
                        }
                        "now" => c.allowed(Some(&f), &none, None),
                        _ => Allowed::Few(c.narrow(&f, total).unwrap()),
                    };
                    let p = SearchParams::default();
                    let hits = c.search("", &q, 10, &allowed, p).unwrap();
                    found.push(hits.into_iter().map(|h| h.0).collect::<HashSet<_>>());
                }
                (found, start.elapsed().as_secs_f64() * 1000.0 / queries as f64)
            };
            let (right, all) = run("all");
            for way in ["payload", "now"] {
                let (found, ms) = run(way);
                let same: usize = found.iter().zip(&right).map(|(a, b)| a.intersection(b).count()).sum();
                let recall = same as f64 / (queries * 10) as f64;
                println!(
                    "{key} {tenths} of 10 {way:8} {ms:7.2} ms, recall {recall:.3}, complete {all:.2} ms"
                );
                assert!(recall > 0.9);
            }
        }
    }

    #[test]
    fn filtered_searches_find_the_nearest() {
        compare(6000, 32, 50);
    }

    /// Whatever the indexes answer on the way, a search finds the points whose payload passes.
    #[test]
    fn searches_find_what_the_payloads_say() {
        use crate::filter::tests::{filter, payload, pick};
        let (s, size) = (&mut 5u64, 8);
        let mut c = Inner::new(&[(String::new(), plain(size))].into(), &BTreeMap::new());
        for (f, kind) in [("n", "integer"), ("x", "float"), ("k", "keyword"), ("b", "bool")] {
            c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
        }
        for step in 0..60_000 {
            if step == 57_000 {
                // The points that come now are not in the graph.
                build(&mut c);
            }
            let id = if step < 45_000 { step } else { pick(s, 45_000) as u64 };
            if step % 5 == 0 && step > 45_000 {
                c.apply(Change::Delete(PointId::Num(id)));
                continue;
            }
            // Every third change only replaces the payload.
            let mut v = vector(if step % 3 == 0 { id } else { step }, size);
            Distance::Cosine.prepare(&mut v);
            let vectors = vec![(String::new(), Vector::Dense(v))];
            c.apply(Change::Put(Point { id: PointId::Num(id), payload: payload(s), vectors }));
        }
        let (none, total) = (HashSet::new(), c.slots.len());
        assert!(c.ids.len() < total - 8000 && c.dense[""].indexed < total - 1000);
        let (mut ways, mut found, mut of) = ([0; 4], 0, 0);
        for round in 0..400 {
            let sent = filter(s, 2);
            let parsed = Filter::parse(Some(&sent)).unwrap().unwrap();
            let f = [&parsed];
            let right: HashSet<u32> = (0..total as u32).filter(|s| c.matches(*s, Some(&f))).collect();
            let allowed = c.allowed(Some(&f), &none, None);
            ways[match &allowed {
                Allowed::Few(_) => 0,
                Allowed::Check(_, _, None) => 1,
                Allowed::Check(_, _, Some(l)) if l.exact => 2,
                Allowed::Check(..) => 3,
            }] += 1;
            let q = Vector::Dense(vector(100_000 + round, size));
            let search = |k, exact| {
                let p = SearchParams { exact, ..SearchParams::default() };
                c.search("", &q, k, &allowed, p).unwrap().into_iter().map(|h| h.0).collect::<Vec<_>>()
            };
            let all = search(total, true);
            assert!(all.len() == right.len() && all.iter().all(|s| right.contains(s)), "{sent}");
            let near = search(10, false);
            assert!(near.len() == right.len().min(10) && near.iter().all(|s| right.contains(s)), "{sent}");
            found += near.iter().filter(|s| all[..near.len()].contains(s)).count();
            of += near.len();
        }
        assert!(ways.iter().all(|n| *n >= 10), "{ways:?}");
        assert!(found * 100 >= of * 98, "{found} of {of}");
    }

    /// What the indexes say has to be the same as reading every payload.
    #[test]
    fn indexes_agree_with_payloads() {
        agree(None);
        let dir = tempfile::tempdir().unwrap();
        agree(Some(dir.path().to_path_buf()));
    }

    fn agree(cache: Option<PathBuf>) {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        c.keep_payloads(cache.clone());
        for (f, kind) in
            [("n", "integer"), ("x", "float"), ("k", "keyword"), ("b", "bool"), ("t", "datetime")]
        {
            c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
        }
        let mut seed = 7u64;
        let mut pick = |n: usize| ((random(&mut seed) + 0.5) * n as f32) as usize % n;
        let numbers =
            [json!(-2), json!(-1), json!(-0.0), json!(0), json!(0.0), json!(1), json!(1.5), json!(2)];
        let others =
            [json!(null), json!("1"), json!([]), json!([0, 2]), json!([-1, "a", 1.5]), json!({"a": 1})];
        let words = [json!("a"), json!("b"), json!(["a", "b"]), json!(1), json!(null)];
        let day = |d: usize| json!(format!("2026-01-0{}T00:00:00Z", d + 1));
        for step in 0..6000 {
            // Many of these replace the payload of a point or bring back a deleted one.
            let id = PointId::Num(pick(1500) as u64);
            if step % 7 == 0 {
                c.apply(Change::Delete(id));
                continue;
            }
            let mut number = || if pick(4) > 0 { numbers[pick(8)].clone() } else { others[pick(6)].clone() };
            let (n, x) = (number(), number());
            let payload = json!({"n": n, "x": x, "k": words[pick(5)], "b": pick(2) == 0, "t": day(pick(5))});
            let point = Point { id, payload: serde_json::from_value(payload).unwrap(), vectors: vec![] };
            c.apply(if step % 3 == 0 { Change::Payload(point) } else { Change::Put(point) });
        }
        assert!(c.slots.len() > c.ids.len());
        assert_eq!(c.payloads.any_in_files(), cache.is_some());
        let parse = |f: Value| Filter::parse(Some(&f)).unwrap().unwrap();
        let ids = json!({"must": [{"has_id": [1, 2, 3, 700]}, {"key": "b", "match": {"value": true}}]});
        for f in [
            ids,
            json!({"must": [{"key": "missing", "match": {"value": 1}}]}),
            json!({"must_not": [{"is_empty": {"key": "x"}}]}),
        ] {
            let f = parse(f);
            let right: HashSet<u32> = c.ids.from(None).filter(|s| c.matches(*s, Some(&[&f]))).collect();
            assert_eq!(c.scan(None, Some(&[&f])).collect::<HashSet<_>>(), right);
            let found = c.passing(0..c.slots.len() as u32, &c.test(&[&f]), false);
            assert_eq!(found.into_iter().collect::<HashSet<_>>(), right);
        }
        let (mut some, mut trusted) = (0, 0);
        for _ in 0..4000 {
            let mut one = || match pick(5) {
                0 => json!({"key": "k", "match": {"any": [words[pick(2)]]}}),
                1 => json!({"key": "b", "match": {"value": pick(2) == 0}}),
                2 => json!({"key": "n", "match": {"any": [pick(4) as i64 - 2, 0]}}),
                time => {
                    let mut range = serde_json::Map::new();
                    for side in ["gt", "gte", "lt", "lte"] {
                        if pick(3) == 0 {
                            range.insert(
                                side.into(),
                                if time == 3 { day(pick(5)) } else { numbers[pick(8)].clone() },
                            );
                        }
                    }
                    json!({"key": if time == 3 { "t" } else { ["n", "x"][pick(2)] }, "range": range})
                }
            };
            let (a, b, d) = (one(), one(), one());
            let f = match pick(5) {
                0 => json!({"must": [a, b]}),
                1 => json!({"should": [a, b]}),
                2 => json!({"must": [a], "must_not": [b]}),
                3 => json!({"must": [{"should": [a, b]}], "should": [d]}),
                _ => json!({"must": [a]}),
            };
            let parsed = Filter::parse(Some(&f)).unwrap().unwrap();
            let all = [&parsed];
            let right: Vec<u32> = (0..c.slots.len() as u32).filter(|s| c.matches(*s, Some(&all))).collect();
            let test = c.test(&all);
            let checked: Vec<u32> = (0..c.slots.len() as u32).filter(|s| c.check(*s, &test)).collect();
            assert_eq!(checked, right, "{f}");
            let found = c.narrow(&all, usize::MAX);
            assert!(found.is_some() || c.exact(&all).is_none(), "{f}");
            assert!(found.is_none_or(|x| x == right), "{f}");
            some += !right.is_empty() as usize;
            trusted += c.exact(&all).is_some() as usize;
        }
        assert!(some > 2000 && trusted > 1000, "{some} {trusted}");
        // What was found out before a change counts only for points that are still the same.
        let lock = RwLock::new(c);
        let mut used = 0;
        for round in 0..300 {
            let one = json!({"key": "x", "match": {"any": [pick(3), 1.5]}});
            let other = json!({"key": "k", "match": {"any": ["a", 1]}});
            let f = [
                json!({"must": [one.clone()]}),
                json!({"should": [one.clone(), other.clone()]}),
                json!({"must": [other], "must_not": [one]}),
            ];
            let body = json!({"query": [1], "filter": f[round % 3], "prefetch": {"filter": f[1]}});
            let prepared = prepare(std::slice::from_ref(&lock), &body, round % 2 == 0).unwrap();
            let (known, again) = (parse(body["filter"].clone()), parse(json!({"must": [body["filter"]]})));
            used += known.known.len();
            let mut c = lock.write();
            for _ in 0..40 {
                let id = PointId::Num(pick(1700) as u64);
                let payload = json!({"x": pick(3), "k": words[pick(5)]});
                let point = Point { id, payload: serde_json::from_value(payload).unwrap(), vectors: vec![] };
                c.apply(if pick(5) == 0 { Change::Delete(id) } else { Change::Put(point) });
            }
            if round % 3 == 0 {
                while let Some(job) = c.payload_job() {
                    c.payloads_moved(job.run());
                }
            }
            let c = &*c;
            let right: Vec<u32> =
                (0..c.slots.len() as u32).filter(|s| c.matches(*s, Some(&[&again]))).collect();
            assert_eq!(c.passing(0..c.slots.len() as u32, &c.test(&[&known]), false), right);
            let found: HashSet<u32> = c.scan(None, Some(&[&known])).collect();
            assert_eq!(found, right.into_iter().collect());
            drop(prepared);
            assert!(parse(body["filter"].clone()).known.is_empty());
        }
        assert_eq!(used > 50, cache.is_some(), "{used}");
    }

    /// How many entries each payload index has.
    fn entries(c: &Inner) -> BTreeMap<String, usize> {
        c.indexes.0.iter().map(|(path, i)| (path.clone(), i.entries())).collect()
    }

    /// Payloads in memory or in files, and whether the text index counts words. Without that,
    /// payloads in files are not read for a change.
    fn ways(dir: &std::path::Path) -> [(Option<PathBuf>, bool); 4] {
        [(None, true), (None, false), (Some(dir.join("a")), true), (Some(dir.join("b")), false)]
    }

    /// Writing the same points again adds nothing to the payload indexes.
    #[test]
    fn equal_payloads_leave_the_indexes_alone() {
        let dir = tempfile::tempdir().unwrap();
        for (cache, scoring) in ways(dir.path()) {
            let mut c = Inner::new(&[(String::new(), plain(4))].into(), &BTreeMap::new());
            let files = cache.is_some();
            c.keep_payloads(cache);
            let words = json!({"type": "text", "scoring": scoring});
            for (f, kind) in
                [("n", json!("integer")), ("x", json!("float")), ("k", json!("keyword")), ("words", words)]
            {
                c.set_schema(f, Some(Field::new(&kind).unwrap()));
            }
            let point = |i: u64| {
                let (k, words) =
                    (["red", "green", "blue"][i as usize % 3], format!("point {i} of group {}", i % 5));
                let payload = json!({"n": i % 7, "x": i as f64 / 4.0, "k": k, "words": words});
                let vectors = vec![(String::new(), Vector::Dense(vec![i as f32, 1.0, 0.0, 0.0]))];
                Point { id: PointId::Num(i), payload: serde_json::from_value(payload).unwrap(), vectors }
            };
            (0..300).for_each(|i| c.apply(Change::Put(point(i))));
            let (first, places) = (entries(&c), c.slots.clone());
            assert!(first.values().all(|n| *n >= 300), "{first:?}");
            assert_eq!(c.payloads.any_in_files(), files);
            for round in 0..20 {
                for i in 0..300 {
                    // An upsert, `set_payload`, and a change that a standby takes over.
                    c.apply(match round % 3 {
                        0 => Change::Put(point(i)),
                        1 => Change::Payload(point(i)),
                        _ => Change::Follow(point(i)),
                    });
                }
            }
            assert_eq!(entries(&c), first, "payloads in files: {files}, words are counted: {scoring}");
            assert!(c.slots == places, "the payloads were stored again");
        }
    }

    /// Old values of changed payloads stay in the indexes, but only until a quarter as many
    /// payloads were replaced as there are points. Filters find what the payloads say.
    #[test]
    fn changed_payloads_keep_the_indexes_small_and_right() {
        let dir = tempfile::tempdir().unwrap();
        for (cache, scoring) in ways(dir.path()) {
            let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
            c.keep_payloads(cache);
            let words = json!({"type": "text", "scoring": scoring});
            let keyword = json!("keyword");
            let fields = [
                ("n", json!("integer")),
                ("x", json!("float")),
                ("k", keyword.clone()),
                ("tags", keyword),
                ("words", words),
            ];
            for (f, kind) in &fields {
                c.set_schema(f, Some(Field::new(kind).unwrap()));
            }
            let mut seed = 11u64;
            let mut pick = |n: usize| ((random(&mut seed) + 0.5) * n as f32) as usize % n;
            let colours = ["red", "green", "blue", "black", "white"];
            let things = ["bolt", "nut", "gear", "belt", "pump", "valve"];
            let (mut narrowed, mut most) = (0, 0.0f64);
            // The first round makes the points, each of the others changes all of them.
            for round in 0..=20 {
                for i in 0..400 {
                    // Every point has as many entries in an index as any other.
                    let (k, tag) = (pick(5), pick(5));
                    let payload = json!({
                        "n": pick(40), "x": pick(1000) as f64 / 8.0, "k": colours[k], "round": round,
                        "tags": [colours[tag], colours[(tag + 1 + pick(4)) % 5]],
                        "words": format!("{} {}", things[pick(6)], colours[pick(5)]),
                    });
                    let payload = serde_json::from_value(payload).unwrap();
                    let p = Point { id: PointId::Num(i), payload, vectors: vec![] };
                    c.apply(if round > 0 && pick(2) == 0 { Change::Payload(p) } else { Change::Put(p) });
                    if i % 30 != 29 {
                        continue;
                    }
                    // What follows every change of a collection.
                    if let Some(plan) = c.plan(false) {
                        c.leave_out(plan);
                    }
                    for (path, kind) in &fields {
                        let new = c.build_index(path, Field::new(kind).unwrap()).unwrap().1.entries();
                        let now = c.indexes.0[*path].entries();
                        assert!(
                            now * 4 <= new * 5,
                            "`{path}` in round {round}: {now} entries, a new index has {new}"
                        );
                        most = most.max(now as f64 / new as f64);
                    }
                }
                assert_eq!((c.slots.len(), c.ids.len(), c.generation), (400, 400, 0));
                for _ in 0..40 {
                    let mut one = || match pick(6) {
                        0 => json!({"key": "k", "match": {"any": [colours[pick(5)], colours[pick(5)]]}}),
                        1 => json!({"key": "tags", "match": {"value": colours[pick(5)]}}),
                        2 => json!({"key": "n", "match": {"value": pick(40)}}),
                        3 => json!({"key": "n", "range": {"gte": pick(20), "lt": 20 + pick(20)}}),
                        4 => json!({"key": "x", "range": {"gt": pick(60), "lte": 60 + pick(65)}}),
                        _ => {
                            let text = format!("{} {}", things[pick(6)], colours[pick(5)]);
                            json!({"key": "words", "match": {"text": text}})
                        }
                    };
                    let (a, b) = (one(), one());
                    let f = match pick(4) {
                        0 => json!({"must": [a, b]}),
                        1 => json!({"should": [a, b]}),
                        2 => json!({"must": [a], "must_not": [b]}),
                        _ => json!({"must": [a]}),
                    };
                    let parsed = Filter::parse(Some(&f)).unwrap().unwrap();
                    let all = [&parsed];
                    let right: Vec<u32> = (0..400).filter(|s| c.matches(*s, Some(&all))).collect();
                    let found = c.narrow(&all, usize::MAX);
                    narrowed += found.is_some() as usize;
                    assert!(found.is_none_or(|x| x == right), "{f}");
                    let scanned: HashSet<u32> = c.scan(None, Some(&all)).collect();
                    assert_eq!(scanned, right.into_iter().collect(), "{f}");
                }
                if scoring {
                    // Scores count every point once, with the words it has now.
                    let word = things[pick(6)];
                    let has = |s: &u32| c.payload(*s)["words"].as_str().unwrap().starts_with(word);
                    let counts = c.word_counts("words", word, None).unwrap();
                    let having = (0..400).filter(has).count() as u64;
                    assert_eq!((counts.points, counts.having), (400, vec![having]));
                }
            }
            assert!(narrowed > 400, "{narrowed}");
            println!("an index had at most {most:.3} times the entries of a new one");
        }
    }

    /// Two long texts that are changed often, among many short ones, do not fill the indexes.
    #[test]
    fn long_texts_that_change_keep_the_indexes_small() {
        for scoring in [true, false] {
            let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
            let words = json!({"type": "text", "scoring": scoring});
            c.set_schema("words", Some(Field::new(&words).unwrap()));
            c.set_schema("rare", Some(Field::new(&json!("keyword")).unwrap()));
            let point = |i: u64, payload: Value| {
                let payload = serde_json::from_value(payload).unwrap();
                Point { id: PointId::Num(i), payload, vectors: vec![] }
            };
            (0..2000).for_each(|i| c.apply(Change::Put(point(i, json!({"words": format!("point {i}")})))));
            let (first, mut built, mut most) = (entries(&c)["words"], 0, 0);
            for n in 0..600u64 {
                let long: Vec<String> = (0..200).map(|w| format!("w{}", w + n / 2 % 2 * 100)).collect();
                let payload = json!({"words": long.join(" "), "rare": n.to_string()});
                c.apply(Change::Payload(point(7 + n % 2, payload)));
                if let Some(plan) = c.plan(false) {
                    built += 1;
                    c.leave_out(plan);
                }
                most = most.max(entries(&c)["words"]);
                assert!(entries(&c)["rare"] <= 2 + 2000 / 4);
            }
            let live = c.build_index("words", Field::new(&words).unwrap()).unwrap().1.entries();
            println!("{first} entries at first, at most {most}, {live} in a new index, built {built} times");
            assert!(most * 4 <= live * 5, "{most} entries, a new index has {live}");
            // Each of them adds less than a twentieth, so that the work is worth it.
            assert!((50..=120).contains(&built), "built {built} times");
            for (word, there) in [("w150", true), ("w10", false), ("w250", true)] {
                let f = Filter::parse(Some(&json!({"must": [{"key": "words", "match": {"text": word}}]})));
                let found: Vec<u32> = c.scan(None, Some(&[&f.unwrap().unwrap()])).collect();
                assert_eq!(found, if there { vec![7, 8] } else { vec![] }, "{word}");
            }
        }
    }

    /// The numbers of the slots change, the payloads and what the indexes say do not.
    #[test]
    fn deleted_points_give_their_room_back() {
        let dir = tempfile::tempdir().unwrap();
        for cache in [None, Some(dir.path().to_path_buf())] {
            let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
            c.keep_payloads(cache);
            c.set_schema("k", Some(Field::new(&json!("integer")).unwrap()));
            let put = |c: &mut Inner, i: u64| {
                let payload = serde_json::from_value(json!({"k": i % 7, "i": i})).unwrap();
                c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: vec![] }));
            };
            (0..12_000).for_each(|i| put(&mut c, i));
            (0..12_000).filter(|i| i % 5 > 0).for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
            let plan = c.plan(false).unwrap();
            c.leave_out(plan);
            assert_eq!((c.slots.len(), c.generation), (2400, 1));
            (12_000..12_100).for_each(|i| put(&mut c, i));
            for slot in c.ids.from(None) {
                let PointId::Num(i) = c.id(slot) else { panic!() };
                assert_eq!(Value::Object(c.payload(slot)), json!({"k": i % 7, "i": i}));
            }
            let f = Filter::parse(Some(&json!({"must": [{"key": "k", "match": {"value": 3}}]})))
                .unwrap()
                .unwrap();
            let right: Vec<u32> = c.ids.from(None).filter(|s| c.matches(*s, Some(&[&f]))).collect();
            assert_eq!(c.narrow(&[&f], usize::MAX).unwrap(), right);
        }
    }

    /// Searches find as much as before at once. The index stays if most of it is left.
    #[test]
    fn searches_find_the_same_when_deleted_points_are_left_out() {
        for (bits, left) in [(0, 8), (8, 8), (0, 3), (8, 3)] {
            let dir = tempfile::tempdir().unwrap();
            let mut c = filled(12_000, 32, vector);
            let p = c.dense[""].params.clone();
            let new = [(String::new(), Params { bits, cache: dir.path().into(), ..p })].into();
            c.change_index(&new, Vec::new());
            build(&mut c);
            let none = HashSet::new();
            let recall = |c: &Inner| {
                let mut found = 0;
                for q in 0..100 {
                    let q = Vector::Dense(vector(20_000 + q * 7, 32));
                    let ids = |p: SearchParams| -> HashSet<PointId> {
                        let hits = c.search("", &q, 10, &c.allowed(None, &none, None), p).unwrap();
                        hits.into_iter().map(|h| c.id(h.0)).collect()
                    };
                    let exact = ids(SearchParams { exact: true, ..Default::default() });
                    found += ids(SearchParams::default()).intersection(&exact).count();
                }
                found as f64 / 1000.0
            };
            assert!(recall(&c) > 0.97);
            let stays = |i: &u64| i.wrapping_mul(7919) / 5 % 10 < left;
            (0..12_000).filter(|i| !stays(i)).for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
            // If memory is short, fewer deleted points are enough.
            assert_eq!(c.plan(false).is_some(), left < 5);
            let plan = c.plan(true).unwrap();
            c.leave_out(plan);
            assert!(c.plan(true).is_none());
            let live = (0..12_000).filter(stays).count();
            assert_eq!(c.slots.len(), live);
            assert_eq!(c.dense[""].indexed, if left > 5 { live } else { 0 });
            assert!(recall(&c) > 0.97, "{bits} bits, {left} of 10 are left: {}", recall(&c));
            build(&mut c);
            assert!(recall(&c) > 0.97, "{bits} bits, {left} of 10 are left: {}", recall(&c));
            for i in (0..12_000).filter(stays) {
                let mut v = vector(i, 32);
                Distance::Cosine.prepare(&mut v);
                assert_eq!(c.vector(c.slot(PointId::Num(i)).unwrap(), ""), Some(Vector::Dense(v)));
            }
        }
    }

    fn delete(c: &mut Inner, ids: impl Iterator<Item = u64>) {
        ids.for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
        let plan = c.plan(true).expect("enough points are deleted");
        c.leave_out(plan);
    }

    fn found(c: &Inner, q: Vec<f32>, k: usize, p: SearchParams) -> Vec<PointId> {
        let none = HashSet::new();
        let hits = c.search("", &Vector::Dense(q), k, &c.allowed(None, &none, None), p).unwrap();
        hits.into_iter().map(|h| c.id(h.0)).collect()
    }

    /// The share of the ten nearest that searches find.
    fn recall(c: &Inner, vector: impl Fn(u64) -> Vec<f32>) -> f64 {
        let exact = SearchParams { exact: true, ..Default::default() };
        let one = |q: u64| {
            let right = found(c, vector(20_000 + q * 7), 10, exact);
            found(c, vector(20_000 + q * 7), 10, Default::default())
                .iter()
                .filter(|i| right.contains(i))
                .count()
        };
        (0..100).map(one).sum::<usize>() as f64 / 1000.0
    }

    fn store(c: Inner, dir: &std::path::Path) -> Inner {
        let lock = RwLock::new(c);
        assert!(crate::stored::save(dir, "1", &lock, "", &|| true).unwrap());
        lock.into_inner()
    }

    /// Reads the graph from the file as after a start. False if it was not used.
    fn restore(c: &mut Inner, dir: &std::path::Path) -> bool {
        let lock = RwLock::new(std::mem::replace(c, Inner::new(&BTreeMap::new(), &BTreeMap::new())));
        let read = crate::stored::load(dir, "1", &lock, "");
        *c = lock.into_inner();
        read.is_some_and(|(g, generation)| c.graph_restore("", g, generation))
    }

    #[test]
    fn a_stored_index_that_lost_too_much_is_not_used() {
        for (left, used) in [(8, true), (3, false)] {
            let dir = tempfile::tempdir().unwrap();
            let mut c = store(filled(12_000, 32, vector), dir.path());
            let stays = |i: &u64| i.wrapping_mul(7919) / 5 % 10 < left;
            delete(&mut c, (0..12_000).filter(|i| !stays(i)));
            assert_eq!(c.dense[""].indexed > 0, used);
            if !used {
                assert!(!restore(&mut c, dir.path()), "the same graph came back from the file");
            }
            // After a restart, only what is left is there.
            let mut c = put_all(plain(32), (0..12_000).filter(stays), |i| Some(vector(i, 32)));
            assert_eq!(restore(&mut c, dir.path()), used, "{left} of 10 are left");
            assert!(recall(&c, |i| vector(i, 32)) > 0.97);
            build(&mut c);
            assert!(recall(&c, |i| vector(i, 32)) > 0.97);
        }
    }

    /// The leader may store a newer graph while a standby reads the old one.
    #[test]
    fn a_file_that_changes_while_it_is_read_gives_no_wrong_links() {
        let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        store(filled(5000, 16, vector), dir.path());
        let mut turned = put_all(plain(16), (0..5000).rev(), |i| Some(vector(i, 16)));
        build(&mut turned);
        store(turned, other.path());
        let one = |dir: &std::path::Path| {
            let mut all = std::fs::read_dir(crate::stored::folder(dir)).unwrap();
            all.next().unwrap().unwrap().path()
        };
        let (file, newer) = (one(dir.path()), one(other.path()));
        let first = std::fs::read(&file).unwrap();
        for in_place in [false, true] {
            std::fs::write(&file, &first).unwrap();
            let mut right = put_all(plain(16), 0..5000, |i| Some(vector(i, 16)));
            assert!(restore(&mut right, dir.path()));
            let (from, to) = (newer.clone(), file.clone());
            crate::stored::BETWEEN.set(Some(Box::new(move || {
                let new = std::fs::read(from).unwrap();
                if in_place {
                    return std::fs::write(to, new).unwrap();
                }
                std::fs::write(to.with_extension("new"), new).unwrap();
                std::fs::rename(to.with_extension("new"), to).unwrap();
            })));
            let mut c = put_all(plain(16), 0..5000, |i| Some(vector(i, 16)));
            let used = restore(&mut c, dir.path());
            assert!(crate::stored::BETWEEN.take().is_none(), "the file was not replaced");
            let same = |s: usize| c.dense[""].graph.node(s) == right.dense[""].graph.node(s);
            assert!(!used || (0..5000).all(same), "links were given to the wrong points");
            assert_eq!(used, !in_place);
        }
    }

    #[test]
    fn a_vector_that_cannot_be_read_is_found_by_its_code() {
        let (dir, cache) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        store(filled(5000, 32, vector), dir.path());
        let params = Params { bits: 8, cache: cache.path().into(), ..plain(32) };
        let mut c = put_all(params, 0..5000, |i| Some(vector(i, 32)));
        let file = std::fs::read_dir(cache.path()).unwrap().next().unwrap().unwrap().path();
        let mut raw = std::fs::read(&file).unwrap();
        raw[33 * 4 * 77 + 5] ^= 1;
        std::fs::write(&file, raw).unwrap();
        assert!(restore(&mut c, dir.path()));
        assert_eq!(c.dense[""].open, [(77, true)]);
        let raw = SearchParams { raw_codes: true, ..Default::default() };
        for _ in 0..2 {
            assert_eq!(found(&c, vector(77, 32), 1, raw), [PointId::Num(77)]);
            build(&mut c);
        }
    }

    /// A restart would read it again, but until then one bad row must not cost the memory of
    /// all deleted points.
    #[test]
    fn a_damaged_vector_moves_with_the_others() {
        let cache = tempfile::tempdir().unwrap();
        let params = Params { bits: 8, cache: cache.path().into(), ..plain(32) };
        let mut c = put_all(params, 0..9000, |i| Some(vector(i, 32)));
        build(&mut c);
        let file = std::fs::read_dir(cache.path()).unwrap().next().unwrap().unwrap().path();
        let mut raw = std::fs::read(&file).unwrap();
        raw[33 * 4 * 4000 + 5] ^= 1;
        std::fs::write(&file, raw).unwrap();
        // The second time, there is no file any more that could tell.
        for left in [3000..9000, 3900..4100] {
            let gone: Vec<u64> =
                (0..9000).filter(|i| !left.contains(i) && c.slot(PointId::Num(*i)).is_some()).collect();
            gone.into_iter().for_each(|i| c.apply(Change::Delete(PointId::Num(i))));
            let plan = c.plan(true).unwrap();
            assert!(plan.is_ok(), "{:?}", plan.err());
            c.leave_out(plan);
            for i in left {
                let slot = c.slot(PointId::Num(i)).unwrap();
                let own = c.dense[""].try_at(slot).ok().map(|v| v.to_vec());
                let mut right = vector(i, 32);
                Distance::Cosine.prepare(&mut right);
                assert_eq!(own, (i != 4000).then_some(right), "{i}");
            }
            let raw = SearchParams { raw_codes: true, ..Default::default() };
            assert_eq!(found(&c, vector(4000, 32), 1, raw), [PointId::Num(4000)]);
        }
        // Writing the point repairs it.
        let vectors = vec![(String::new(), Vector::Dense(vec![1.0; 32]))];
        c.apply(Change::Put(Point { id: PointId::Num(4000), payload: Default::default(), vectors }));
        let slot = c.slot(PointId::Num(4000)).unwrap();
        assert_eq!(c.vector(slot, ""), Some(Vector::Dense(vec![1.0; 32])));
    }

    /// The new file of an index must not be removed for what was wrong with the last one.
    #[test]
    fn a_new_stored_index_is_not_outdated() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = filled(12_000, 16, vector);
        delete(&mut c, (0..12_000).filter(|i| i % 10 > 2));
        assert!(c.any_outdated());
        build(&mut c);
        let mut c = store(c, dir.path());
        c.graph_is_stored("");
        assert!(!c.any_outdated());
    }

    /// Payloads that still have to move from files to memory will need it.
    #[test]
    fn payloads_on_their_way_to_memory_are_expected() {
        let cache = tempfile::tempdir().unwrap();
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        c.keep_payloads(Some(cache.path().into()));
        for i in 0..100 {
            let payload = serde_json::from_value(json!({"t": "x".repeat(10_000)})).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: vec![] }));
        }
        assert_eq!(c.expected(), 0);
        let (more, _) = c.index_cost(&BTreeMap::new(), true);
        assert!(more > 900_000);
        c.keep_payloads(None);
        assert!(c.expected() > 900_000, "{}", c.expected());
        // They are not counted twice if the setting is stored again.
        assert_eq!(c.index_cost(&BTreeMap::new(), true), (0, 0));
        while let Some(job) = c.payload_job() {
            c.payloads_moved(job.run());
        }
        assert_eq!(c.expected(), 0);
    }

    /// Slots without this vector must not hide that most nodes lost their links.
    #[test]
    fn points_without_the_vector_do_not_count() {
        let some = |i: u64| i.is_multiple_of(4).then(|| vector(i, 32));
        let mut c = put_all(plain(32), 0..12_000, some);
        build(&mut c);
        delete(&mut c, (0..12_000).filter(|i| i % 8 == 0));
        assert_eq!(c.dense[""].indexed, 0);
        assert!(recall(&c, |i| vector(i, 32)) > 0.97);
    }

    #[test]
    fn a_single_vector_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let some = |i: u64| (i == 5).then(|| vector(i, 32));
        let mut c = put_all(plain(32), 0..5000, some);
        build(&mut c);
        let mut c = store(c, dir.path());
        let there =
            |c: &Inner| assert_eq!(found(c, vector(9, 32), 10, Default::default()), [PointId::Num(5)]);
        there(&c);
        delete(&mut c, 3000..5000);
        there(&c);
        build(&mut c);
        there(&c);
        let mut c = put_all(plain(32), 0..5000, some);
        restore(&mut c, dir.path());
        there(&c);
    }

    /// With such numbers, neither its code nor the product with the query is finite.
    #[test]
    fn a_huge_vector_does_not_spoil_other_searches() {
        let hard = |i: u64| {
            let (mut a, mut b) =
                ((i % 3 + 1) * 0x9e37_79b9_7f4a_7c15, (i + 1).wrapping_mul(0xbf58_476d_1ce4_e5b9));
            (0..128).map(|_| random(&mut a) + random(&mut b)).collect::<Vec<f32>>()
        };
        let cache = tempfile::tempdir().unwrap();
        let params = Params {
            bits: 2,
            small: true,
            distance: Distance::Dot,
            cache: cache.path().into(),
            ..plain(128)
        };
        let mut c = put_all(params, 0..6000, |i| Some(hard(i)));
        build(&mut c);
        let huge = PointId::Num(100_000);
        // How many of the ten nearest other points are found.
        let others = |c: &Inner| {
            let ten = |q: u64, exact| {
                let q = hard(20_000 + q * 7).into_iter().map(|x| x * -1000.0).collect();
                let mut ids = found(c, q, 11, SearchParams { exact, ..Default::default() });
                ids.retain(|i| *i != huge);
                ids.truncate(10);
                ids
            };
            let one = |q| ten(q, false).iter().filter(|i| ten(q, true).contains(i)).count();
            (0..100).map(one).sum::<usize>()
        };
        let before = others(&c);
        for x in [1e30, 1e35, 1e36, 3e38] {
            let vectors = vec![(String::new(), Vector::Dense(vec![x; 128]))];
            c.apply(Change::Put(Point { id: huge, payload: Default::default(), vectors }));
            let after = others(&c);
            assert!(after + 10 > before, "{x:e}: {after} instead of {before} of 1000");
        }
    }

    /// What a change of settings needs is known before it is stored.
    #[test]
    fn settings_have_a_price() {
        let cache = tempfile::tempdir().unwrap();
        let with = |bits, m| Params { bits, m, cache: cache.path().into(), ..plain(100) };
        let c = put_all(with(8, 0), 0..3000, |i| Some(vector(i, 100)));
        let price = |bits, m| c.index_cost(&[(String::new(), with(bits, m))].into(), false);
        assert_eq!(price(8, 0), (0, 0));
        assert_eq!(price(0, 0), (3000 * (400 - 104), 3000 * 400));
        assert_eq!(price(4, 0), (0, 3000 * 54));
        assert_eq!(price(8, 16).0, Hnsw::estimate(16, 3000));
    }

    /// Nodes that the indexes reject are no steps for a search, so it looks further. Others are.
    #[test]
    fn a_search_looks_further_if_the_indexes_reject() {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        for f in ["n", "x"] {
            c.set_schema(f, Some(Field::new(&json!("integer")).unwrap()));
        }
        for i in 0..60_000 {
            let payload = serde_json::from_value(json!({"n": i % 5, "x": i % 4, "m": i % 4})).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: Vec::new() }));
        }
        let wide = |key: &str| {
            let value = json!({"key": "n", "match": {"value": 3}});
            let sent = json!({"must": [value, {"key": key, "range": {"lt": 2}}]});
            let (f, none) = (Filter::parse(Some(&sent)).unwrap().unwrap(), HashSet::new());
            let filters = [&f];
            let allowed = c.allowed(Some(&filters), &none, None);
            let Allowed::Check(_, _, Some(l)) = &allowed else { panic!("{sent}") };
            assert!(l.rare && !l.exact, "{sent}");
            l.wide
        };
        assert!((1.6..2.5).contains(&wide("x")), "{}", wide("x"));
        assert_eq!(wide("m"), 1.0);
    }

    /// A filter can have very many conditions, so the clock is also looked at while the indexes
    /// answer for them.
    #[test]
    fn asking_the_indexes_takes_time() {
        let mut c = Inner::new(&BTreeMap::new(), &BTreeMap::new());
        c.set_schema("n", Some(Field::new(&json!("integer")).unwrap()));
        for i in 0..100 {
            let payload = serde_json::from_value(json!({"n": i})).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors: Vec::new() }));
        }
        let none = json!({"key": "n", "range": {"lt": 0}});
        let sent = json!({"must_not": vec![&none; 3200], "must": [{"must_not": vec![&none; 3200]}]});
        let f = Filter::parse(Some(&sent)).unwrap().unwrap();
        let run = || {
            let (filters, before) = ([&f], crate::limits::ticks());
            let test = c.test(&filters);
            assert!((0..100).all(|slot| c.known(slot, &test) == Some(true)));
            Ok(crate::limits::ticks() - before)
        };
        assert!(crate::limits::run(true, run).0.unwrap() >= 100 * 100);
    }

    /// A query can name very many terms, so the clock is looked at while they are counted.
    #[test]
    fn counting_terms_takes_time() {
        let mut c = Inner::new(&BTreeMap::new(), &[("s".to_string(), true)].into());
        c.set_schema("t", Some(Field::new(&json!({"type": "text", "scoring": true})).unwrap()));
        let words: Vec<String> = (0..40).map(|w| format!("word{w}")).collect();
        for i in 0..100 {
            let vectors = vec![("s".to_string(), Vector::Sparse((0..40).collect(), vec![1.0; 40]))];
            let payload = serde_json::from_value(json!({"t": words.join(" ")})).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors }));
        }
        let corpus: HashSet<u32> = (0..50).collect();
        let steps = |f: &dyn Fn() -> Counts| {
            let run = || {
                let before = crate::limits::ticks();
                assert_eq!(f().having, vec![50; 40]);
                Ok(crate::limits::ticks() - before)
            };
            crate::limits::run(true, run).0.unwrap()
        };
        // 40 lists of 100 points.
        let terms: Vec<u32> = (0..40).collect();
        assert!(steps(&|| c.term_counts("s", &terms, Some(&corpus))) >= 1000);
        assert!(steps(&|| c.word_counts("t", &words.join(" "), Some(&corpus)).unwrap()) >= 1000);
    }

    /// Everything around the query is rejected, and what may be found is far away.
    #[test]
    fn filtered_searches_reach_far_groups() {
        let far = |i: u64, size: usize| {
            let mut v: Vec<f32> = vector(i, size).iter().map(|x| x * 0.1).collect();
            v[usize::from(i % 500 / 50 == 0)] += 1.0;
            v
        };
        let c = filled(6000, 32, far);
        let f =
            Filter::parse(Some(&json!({"must": [{"key": "area", "match": {"value": 0}}]}))).unwrap().unwrap();
        let (f, none) = ([&f], HashSet::new());
        for q in 6050..6450 {
            let mask = Arc::new(Mask::new(6000, &c.lists(&f, 6000).unwrap()));
            let listed = Listed { mask, exact: true, rare: true, wide: 1.0 };
            let allowed = Allowed::Check(Some(c.test(&f)), &none, Some(listed));
            let hits =
                c.search("", &Vector::Dense(far(q, 32)), 10, &allowed, SearchParams::default()).unwrap();
            assert_eq!(hits.len(), 10, "query {q}");
        }
    }

    #[test]
    #[ignore = "a measurement"]
    fn filtered_searches_speed() {
        compare(100_000, 384, 200);
    }
}
