//! In-memory view of one collection. All durable state lives in the engine.
use crate::column::Column;
use crate::distance::Distance;
use crate::filter::{Ctx, Doc, Filter, Indexes, Known, Payload, Prepared};
use crate::hnsw::Hit;
use crate::index::{Field, FieldIndex, Found, Mask, Numbers};
use crate::limits::tick;
use crate::packed::{pack, View};
use crate::payloads::{Job, Moved, Payloads, Place, Raw as Packed, Read};
use crate::rights;
use crate::text::Use;
use crate::types::{ApiError, ApiResult, Fault, Point, PointId, Vector};
use parking_lot::RwLock;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Much memory was given back, so the allocator should return it to the system.
pub static FREED: AtomicBool = AtomicBool::new(false);
/// Up to this many candidates are checked and compared one by one.
const FEW: usize = 10_000;
/// From this many on, payloads in files are read together for a complete comparison.
const TOGETHER: usize = 1000;
/// Vectors waiting for the index are compared one by one, so a few are fine.
const INDEX_FROM: usize = 2000;
pub const FULL_SCAN_KB: u64 = 64 << 10;
const SEARCH_EF: usize = 200;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Type {
    Full,
    Half,
    Bytes,
}

impl Params {
    /// Brings a vector into the form in which it is stored and compared.
    fn prepare(&self, v: &mut [f32]) -> ApiResult<()> {
        self.distance.prepare(v);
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
    /// How numbers are rounded and kept in memory.
    pub kind: Type,
    pub cache: PathBuf,
}

#[derive(Default)]
struct Sparse {
    idf: bool,
    lists: HashMap<u32, Vec<(u32, f32)>>,
    /// Live points per term; the lists may still name deleted ones.
    counts: HashMap<u32, usize>,
    vectors: Vec<Option<(Vec<u32>, Vec<f32>)>>,
    /// Live points with at least one term.
    live: usize,
}

struct Multi {
    params: Params,
    vectors: Vec<Option<Vec<f32>>>,
}

struct Slot {
    id: PointId,
    payload: Place,
}

pub struct Inner {
    /// Changes when slots get new numbers.
    pub generation: u64,
    ids: BTreeMap<PointId, u32>,
    slots: Vec<Option<Slot>>,
    payloads: Payloads,
    dense: BTreeMap<String, Column>,
    sparse: BTreeMap<String, Sparse>,
    multi: BTreeMap<String, Multi>,
    indexes: Indexes,
    /// Slots whose payload was replaced. The indexes still have the old values too.
    replaced: Mask,
    /// Payloads could not be read, so deleted points keep their room.
    stuck: bool,
}

pub enum Change {
    Put(Point),
    /// The vectors are the ones already stored.
    Payload(Point),
    /// Vectors are compared even where that means reading them from the cache.
    Follow(Point),
    Delete(PointId),
}

#[derive(Default, Clone, Copy)]
pub struct SearchParams<'a> {
    /// The request names a source for the IDF statistics.
    pub idf: bool,
    /// Only these points count for the statistics.
    pub corpus: Option<&'a HashSet<u32>>,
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
    /// Conditions that need no payload, checked first.
    numbers: Vec<Numbers<'a>>,
    /// There are no other conditions.
    only: bool,
    /// Whether any condition looks at the payload.
    reads: bool,
}

/// What the payload indexes say about a filter. Slots outside of the mask cannot pass.
pub struct Listed {
    mask: Mask,
    /// The others pass, unless their payload was replaced.
    exact: bool,
    /// So few pass that a search should not compare the others on its way.
    rare: bool,
}

impl Inner {
    pub fn new(dense: &BTreeMap<String, Params>, sparse: &BTreeMap<String, bool>) -> Inner {
        Inner {
            generation: 0,
            ids: BTreeMap::new(),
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
            stuck: false,
        }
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
                if let Some(slot) = self.ids.remove(&id) {
                    self.kill(slot);
                }
            }
            Change::Payload(p) => {
                if let Some(&slot) = self.ids.get(&p.id) {
                    self.replace_payload(slot, p);
                }
            }
            Change::Follow(p) => match self.ids.get(&p.id) {
                Some(&slot) if self.vectors(slot) == p.vectors => self.replace_payload(slot, p),
                _ => self.apply(Change::Put(p)),
            },
            Change::Put(p) => {
                if let Some(&slot) = self.ids.get(&p.id) {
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
        self.unindex(slot);
        self.replaced.add(slot);
        let raw = pack(&p.payload);
        self.index(slot, View::new(&raw));
        let new = Slot { id: p.id, payload: self.payloads.put(&raw) };
        if let Some(old) = self.slots[slot as usize].replace(new) {
            self.payloads.free(old.payload);
        }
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
        if let Some(s) = &self.slots[slot as usize] {
            // The change is stored already, so it cannot fail any more.
            let old = self.payloads.get(s.payload).map_err(|e| eprintln!("{e}")).ok();
            let old = old.as_ref().map(Packed::view);
            indexes.iter_mut().for_each(|(path, i)| i.remove(slot, old, path, &fields[path]));
        }
    }

    pub fn schema(&self) -> &HashMap<String, Arc<Field>> {
        &self.indexes.1
    }

    /// An index over all payloads, for `put_schema`. Nothing may change in between.
    pub fn build_index(&self, path: &str, field: Field) -> Result<(Arc<Field>, FieldIndex), String> {
        let all = self.slots.iter().enumerate();
        self.index_of(path, field, all.filter_map(|(slot, s)| Some((s.as_ref()?.payload, slot as u32))))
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

    /// Best `k` points by BM25 over a text field.
    pub fn text_scores(
        &self,
        path: &str,
        q: &str,
        (k, b): (f32, f32),
        take: usize,
        corpus: Option<&HashSet<u32>>,
        allowed: &Allowed,
    ) -> ApiResult<Vec<(u32, f32)>> {
        let index = self.indexes.0.get(path).and_then(|i| i.scores.as_ref());
        let analyzer = self.indexes.1.get(path).and_then(|f| f.analyzer.as_ref());
        let (Some(scores), Some(a)) = (index, analyzer) else {
            let msg = format!("a `text` query needs a text index with `scoring` on `{path}`");
            return Err(Fault::unfit(msg));
        };
        let mut top = Top::new(take);
        let visible = rights::corpus(self);
        let corpus = corpus.or(visible.as_deref());
        let found = scores.search(&a.terms(q, Use::Ranking), k, b, corpus, &|s| self.is_allowed(s, allowed));
        found.into_iter().for_each(|(s, x)| top.add(Hit(x, s)));
        Ok(self.shown(top.finish().into_iter().map(|h| (h.1, h.0)).collect()))
    }

    fn kill(&mut self, slot: u32) {
        self.unindex(slot);
        if let Some(old) = self.slots[slot as usize].take() {
            self.payloads.free(old.payload);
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
        self.append_slot(Slot { id: p.id, payload }, &p.vectors);
    }

    fn append_slot(&mut self, new: Slot, vectors: &[(String, Vector)]) {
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
                Some(Vector::Multi(_, v)) => Some(v.clone()),
                _ => None,
            });
        }
        self.ids.insert(new.id, slot);
        self.slots.push(Some(new));
    }

    /// Drops the room taken by deleted points once they are the majority.
    pub fn compact(&mut self) {
        let dead = self.slots.len() - self.ids.len();
        if dead < 5000 || dead < self.ids.len() || self.stuck {
            return;
        }
        let multi = self.multi.iter().map(|(n, x)| (n.clone(), x.params.clone()));
        let dense = self.dense.iter().map(|(n, d)| (n.clone(), d.params.clone())).chain(multi).collect();
        let sparse = self.sparse.iter().map(|(n, s)| (n.clone(), s.idf)).collect();
        let mut fresh = Inner::new(&dense, &sparse);
        fresh.generation = self.generation + 1;
        for (path, field) in &self.indexes.1 {
            let field = Field::new(&field.spec).expect("the settings were accepted before");
            let all = self.ids.values().enumerate().map(|(new, old)| (self.place(*old), new as u32));
            match self.index_of(path, field, all) {
                Ok(index) => drop(fresh.put_schema(path, Some(index))),
                Err(e) => {
                    eprintln!("deleted points keep their room: {e}");
                    self.stuck = true;
                    return;
                }
            }
        }
        for (&id, &slot) in &self.ids {
            fresh.append_slot(Slot { id, payload: self.place(slot) }, &self.vectors(slot));
        }
        fresh.payloads = std::mem::take(&mut self.payloads);
        *self = fresh;
        FREED.store(true, Ordering::Relaxed);
    }

    /// None for a hidden point, as for one that does not exist.
    pub fn slot(&self, id: PointId) -> Option<u32> {
        self.ids.get(&id).copied().filter(|s| rights::shows(self, *s))
    }

    pub fn id(&self, slot: u32) -> PointId {
        self.slots[slot as usize].as_ref().expect("slot is live").id
    }

    fn place(&self, slot: u32) -> Place {
        self.slots[slot as usize].as_ref().expect("slot is live").payload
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

    /// Payloads go to files in this directory, or stay in memory.
    pub fn keep_payloads(&mut self, cache: Option<PathBuf>) {
        self.payloads.keep_in(cache);
    }

    /// Payloads should be in files, but these cannot be written.
    pub fn payloads_failed(&self) -> bool {
        self.payloads.failed()
    }

    pub fn payload_job(&self) -> Option<Job> {
        let all = self.slots.iter().enumerate();
        self.payloads.job(all.filter_map(|(slot, s)| Some((slot as u32, s.as_ref()?.payload))))
    }

    /// Takes over the result of a job that began in the same generation.
    pub fn payloads_moved(&mut self, moved: Option<Moved>) {
        let slots = &mut self.slots;
        self.payloads.finish(moved, |slot, change| {
            if let Some(Some(s)) = slots.get_mut(slot as usize) {
                change(&mut s.payload);
            }
        });
        FREED.store(true, Ordering::Relaxed);
    }

    pub fn vector(&self, slot: u32, name: &str) -> Option<Vector> {
        if let Some(d) = self.dense.get(name) {
            return d.present[slot as usize].then(|| Vector::Dense(d.at(slot).to_vec()));
        }
        if let Some(x) = self.multi.get(name) {
            return Some(Vector::Multi(x.params.size, x.vectors[slot as usize].clone()?));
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
        let Some(s) = &self.slots[slot as usize] else { return false };
        if let Some(yes) = self.answered(slot, all) {
            return yes;
        }
        match self.payloads.in_memory(s.payload) {
            Some(v) => self.holds(slot, &Doc::Here(v), all),
            None => self.holds(slot, &Doc::Later(&|| self.raw(slot), Default::default()), all),
        }
    }

    /// What was found out before the request got hold of the collection.
    fn answered(&self, slot: u32, all: &[&Filter]) -> Option<bool> {
        let mut open = false;
        for f in all {
            let known = f.known.as_ref().filter(|k| {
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
        let find =
            |f: &[&Filter]| f.iter().map(|f| f.find(&self.indexes, limit)).fold(Found::Unknown, Found::both);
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
        if self.slots[slot as usize].is_none() || !mask.has(slot) {
            return Some(false);
        }
        (!self.replaced.has(slot)).then_some(true)
    }

    /// The points that a key with a rule may see, for statistics.
    pub fn visible(&self) -> impl Iterator<Item = u32> + '_ {
        let live = (0..self.slots.len() as u32).filter(|s| self.slots[*s as usize].is_some());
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
            return self.slots[s as usize].is_some();
        }
        self.check(s, f)
    }

    fn test<'a>(&'a self, filters: &'a [&'a Filter]) -> Test<'a> {
        let (mut numbers, mut only) = (Vec::new(), true);
        for f in filters {
            only &= f.numbers(&self.indexes, &mut numbers);
        }
        Test { filters, numbers, only, reads: filters.iter().any(|f| f.reads() && f.known.is_none()) }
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
            let known = if exact && !self.replaced.has(*s) {
                Some(self.slots[*s as usize].is_some())
            } else {
                self.known(*s, f)
            };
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
        let mut only = f.only;
        for n in &f.numbers {
            match n.check(s) {
                Some(false) => return Some(false),
                Some(true) => {}
                None => only = false,
            }
        }
        let live = self.slots[s as usize].is_some();
        if only || !live {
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
        let live = |s: &u32| self.slots.get(*s as usize).is_some_and(Option::is_some);
        sample.map(|s| s as u32).filter(live).collect()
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
        let start = from.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Included);
        let all = self.ids.range((start, std::ops::Bound::Unbounded)).map(|(_, s)| *s);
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

    /// Whether searches in some vectors go without the index.
    fn compares_all(&self) -> bool {
        let slots = self.slots.len();
        let all =
            |d: &Column| slots * d.params.size * 4 <= d.params.full_scan || d.indexed + INDEX_FROM < slots;
        self.dense.values().any(all)
    }

    /// Whether a request reads so many payloads from files for this filter that it should not
    /// keep the collection meanwhile.
    fn wants(&self, f: &Filter, complete: bool) -> bool {
        if !self.payloads.many_in_files() || !f.reads() || f.names_vectors() {
            return false;
        }
        let (one, total) = ([f], self.slots.len());
        let test = self.test(&one);
        if test.only || self.exact(&one).is_some() {
            return false;
        }
        let may = self.lists(&one, total / 2).map_or(total, |l| l.iter().map(|l| l.len()).sum());
        may > TOGETHER && (complete || may <= FEW || self.share(&test) < 0.02)
    }

    pub fn allowed<'a>(
        &'a self,
        f: Option<&'a [&'a Filter]>,
        without: &'a HashSet<u32>,
        among: Option<&HashSet<u32>>,
    ) -> Allowed<'a> {
        rights::prepare(self);
        let keep = |s: &u32| !without.contains(s);
        if let Some(set) = among {
            let live = |s: &u32| keep(s) && self.slots[*s as usize].is_some() && rights::shows(self, *s);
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
        let test = self.test(f);
        if let Some(mut slots) = self.narrow(f, FEW) {
            slots.retain(keep);
            return Allowed::Few(slots);
        }
        let (total, exact) = (self.slots.len(), self.exact(f));
        // Collecting very many short lists, as with times, takes longer than it can save if
        // many points pass.
        let lists = if exact.is_some_and(|n| n < total / 16) { self.lists(f, total) } else { None };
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
        let listed = lists.map(|l| Listed { mask: Mask::new(total, &l), exact: exact.is_some(), rare });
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

    /// Closest `k` points. The hits carry similarities, see `Distance::score`.
    pub fn search(
        &self,
        name: &str,
        q: &Vector,
        k: usize,
        allowed: &Allowed,
        p: SearchParams,
    ) -> ApiResult<Vec<(u32, f32)>> {
        if p.idf && !self.sparse.get(name).is_some_and(|s| s.idf) {
            return Err(ApiError::BadRequest(format!(
                "Wrong input: the search parameter `idf` needs a sparse vector with the modifier `idf`, which `{name}` is not"
            )));
        }
        let mut top = Top::new(k);
        match q {
            Vector::Multi(..) => {
                let mut q = [(name.to_string(), q.clone())];
                self.prepare(&mut q)?;
                let metric = self.multi[name].params.distance;
                let found = self.rank(name, std::slice::from_ref(&q[0].1), k, allowed, |s| s[0])?;
                Ok(found.into_iter().map(|(s, x)| (s, metric.score(x))).collect())
            }
            Vector::Sparse(terms, weights) => {
                let s = self.sparse.get(name).ok_or_else(|| unknown(name))?;
                let mut scores: HashMap<u32, f32> = HashMap::new();
                let has_terms = |x: &&u32| s.vectors[**x as usize].as_ref().is_some_and(|v| !v.0.is_empty());
                let visible = if s.idf { rights::corpus(self) } else { None };
                let corpus = p.corpus.or(visible.as_deref());
                let documents = corpus.map_or(s.live, |c| c.iter().filter(has_terms).count());
                for (t, w) in terms.iter().zip(weights) {
                    let Some(list) = s.lists.get(t) else { continue };
                    let w = if s.idf {
                        let having = match corpus {
                            None => s.counts[t],
                            Some(c) => list.iter().filter(|x| c.contains(&x.0)).count(),
                        };
                        let (n, df) = (documents as f32, having as f32);
                        w * ((n - df + 0.5) / (df + 0.5) + 1.0).ln()
                    } else {
                        *w
                    };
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
                let mut top = Top::new(pool);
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
                    let slots: Vec<u32> = hits.iter().map(|h| h.1).collect();
                    let mut best = Top::new(k);
                    // In parts: these vectors may not fit in memory together.
                    for part in slots.chunks(1024) {
                        tick(part.len());
                        for (s, row) in part.iter().zip(d.few(part)) {
                            best.add(Hit(metric.sim(&q, &row), *s));
                        }
                    }
                    hits = best.finish();
                }
                Ok(self.shown(hits.into_iter().map(|h| (h.1, metric.score(h.0))).collect()))
            }
        }
    }

    /// Whether a search for `k` points compares all of them.
    fn scans(&self, d: &Column, k: usize, p: SearchParams) -> bool {
        let small = self.slots.len() * d.params.size * 4 <= d.params.full_scan;
        p.exact || small || k >= d.indexed / 4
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
            let ef = p.ef.unwrap_or(d.params.ef_construct.max(SEARCH_EF)).max(k);
            let mask = match allowed {
                Allowed::Check(_, _, Some(l)) if l.rare => Some(&l.mask),
                _ => None,
            };
            // Nodes that are being inserted right now are compared one by one below.
            let ok =
                |s: u32| (s as usize) < d.indexed && d.present[s as usize] && self.is_allowed(s, allowed);
            let found = d.graph.search(ef, near, &ok, mask);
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
        let mut top = Top::new(k);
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
            return Ok(x.vectors[i].as_deref().map(|v| Raw::Rows(Cow::Borrowed(v))));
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

    /// Builds the index again where its settings changed.
    pub fn change_index(&mut self, new: &BTreeMap<String, Params>) {
        for (name, d) in &mut self.dense {
            let Some(p) = new.get(name) else { continue };
            d.params.full_scan = p.full_scan;
            if p.bits != d.params.bits {
                *d = d.rebuilt(Params { cache: d.params.cache.clone(), ..p.clone() });
            } else if (p.m, p.ef_construct) != (d.params.m, d.params.ef_construct) {
                (d.params.m, d.params.ef_construct) = (p.m, p.ef_construct);
                d.graph = crate::hnsw::Hnsw::new(p.m, p.ef_construct);
                d.indexed = 0;
                d.open.clear();
                d.stored = 0;
            }
        }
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
            d.open.is_empty() && d.indexed >= 10_000 && d.indexed - d.stored.min(d.indexed) > d.indexed / 20
        };
        self.dense.iter().filter(|(_, d)| grown(d)).map(|(n, _)| n.clone()).collect()
    }

    pub fn graph_is_stored(&mut self, name: &str) {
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
        let live = slots.filter(|s| d.present[*s] && self.slots[*s].is_some());
        d.each(live.map(|s| s as u32), |slot, v| {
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

    /// Appends the checksums of vectors; None where there is none.
    pub fn graph_sums(&self, name: &str, slots: std::ops::Range<usize>, out: &mut Vec<Option<u32>>) {
        let start = slots.start;
        out.resize(slots.end, None);
        let Some(d) = self.dense.get(name) else { return };
        let live = slots.filter(|s| d.present[*s] && self.slots[*s].is_some());
        d.each(live.map(|s| s as u32), |slot, v| out[slot as usize] = Some(crate::stored::checksum(v)));
        debug_assert!(out.len() >= start);
    }

    /// Takes over a graph from a file, unless something changed meanwhile.
    pub fn graph_restore(&mut self, name: &str, g: crate::stored::Graph, generation: u64) -> bool {
        let same = self.generation == generation;
        let Some(d) = self.dense.get_mut(name).filter(|d| same && d.indexed == 0) else { return false };
        let weak = g.open.iter().filter(|(_, missing)| !missing).map(|(s, _)| *s).collect();
        d.graph = crate::hnsw::Hnsw::restored(d.params.m, d.params.ef_construct, g.nodes, &weak);
        d.indexed = g.slots;
        d.stored = g.slots;
        d.open = g.open;
        true
    }

    /// Reserves graph nodes for vectors that are not indexed yet.
    pub fn index_reserve(&mut self) -> bool {
        let total = self.slots.len();
        let mut any = false;
        for d in self.dense.values_mut().filter(|d| d.params.m > 0) {
            if total - d.indexed >= INDEX_FROM || (d.indexed > 0 && total - d.indexed >= INDEX_FROM / 4) {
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
                let sim = |a: u32, b: u32| d.sim(a, b);
                std::thread::scope(|s| {
                    for slots in part.chunks(part.len().div_ceil(threads)) {
                        s.spawn(move || {
                            for (i, _) in slots.iter().filter(|(i, _)| self.slots[*i as usize].is_some()) {
                                let own = d.at(*i);
                                d.graph.insert(*i, &d.compare(&own), &sim);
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
            let sim = |a: u32, b: u32| d.sim(a, b);
            let work = || loop {
                let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= end {
                    break;
                }
                if d.present[i] && self.slots[i].is_some() {
                    let own = d.at(i as u32);
                    d.graph.insert(i as u32, &d.compare(&own), &sim);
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
pub fn prepare(lock: &RwLock<Inner>, body: &Value, complete: bool) -> ApiResult<Prepared> {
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
    if lock.read().payloads.many_in_files() {
        filters(body, complete, &mut all);
    }
    let mut known = Vec::new();
    for (v, complete) in all {
        let Some(f) = Filter::parse(Some(v))? else { continue };
        let (complete, payloads, sample) = {
            let inner = lock.read();
            let places: Vec<Place> = inner.sample().into_iter().map(|s| inner.place(s)).collect();
            (complete || inner.compares_all(), inner.payloads.clone(), places)
        };
        if !complete && f.reads() && !rights::active() {
            // The system keeps what was read, so the next step takes no time.
            payloads.each(sample.into_iter().map(|p| (p, ())), &mut |_, _| {});
        }
        let wanted = lock.read().wants(&f, complete);
        if wanted {
            known.extend(look_through(lock, &f).map(|k| (v.clone(), Arc::new(k))));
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

/// Calls `f` with the payloads of all points that pass. Nobody waits while many are read
/// from files.
pub fn each_passing(lock: &RwLock<Inner>, filter: Option<&Filter>, mut f: impl FnMut(View)) {
    let (payloads, places) = {
        let inner = lock.read();
        let one = filter.map(|f| vec![f]);
        let slots = inner.scan(None, one.as_deref());
        if !inner.payloads.many_in_files() {
            return inner.each_payload(slots, |_, v| f(v));
        }
        let places: Vec<Place> = slots.map(|s| inner.place(s)).collect();
        (inner.payloads.clone(), places)
    };
    payloads.each(places.into_iter().map(|p| (p, ())), &mut |_, raw| f(readable(raw).view()));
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

struct Top {
    k: usize,
    heap: BinaryHeap<std::cmp::Reverse<Hit>>,
}

impl Top {
    fn new(k: usize) -> Top {
        Top { k, heap: BinaryHeap::new() }
    }

    fn add(&mut self, h: Hit) {
        if self.heap.len() < self.k {
            self.heap.push(std::cmp::Reverse(h));
        } else if self.heap.peek().is_some_and(|w| h > w.0) {
            self.heap.pop();
            self.heap.push(std::cmp::Reverse(h));
        }
    }

    fn finish(self) -> Vec<Hit> {
        self.heap.into_sorted_vec().into_iter().map(|r| r.0).collect()
    }
}

fn unknown(name: &str) -> ApiError {
    ApiError::BadRequest(format!("Wrong input: Not existing vector name error: {name}"))
}

/// Combined query for the `average_vector` recommendation strategy.
pub fn average(positive: &[Vec<f32>], negative: &[Vec<f32>]) -> Vec<f32> {
    let mean = |list: &[Vec<f32>]| -> Vec<f32> {
        (0..list[0].len()).map(|i| list.iter().map(|v| v[i]).sum::<f32>() / list.len() as f32).collect()
    };
    let p = mean(positive);
    if negative.is_empty() {
        return p;
    }
    p.iter().zip(mean(negative)).map(|(p, n)| p + p - n).collect()
}

/// Bits per dimension for searches. All methods use the same kind of codes, in the
/// size that was asked for.
fn bits_of(v: &Value, whole: &Value) -> ApiResult<u8> {
    let bad = |m: String| ApiError::BadRequest(m);
    let own = [v, whole].into_iter().map(|v| &v["quantization_config"]).find(|q| q.is_object());
    let turbo = |t: &Value| match t.as_str() {
        Some("turbo4") => 4,
        Some("turbo8" | "turbo16") => 8,
        _ => 0,
    };
    let Some(q) = own else {
        return Ok(if v["on_disk"] == json!(true) { 8 } else { turbo(&v["datatype"]) });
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

pub fn parse_params(v: &Value, whole: &Value) -> ApiResult<Params> {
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
        bits: match bits_of(v, whole)? {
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
pub fn ignored_settings(config: &Value) -> Vec<String> {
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
            out.push(format!("{at}on_disk: originals are on disk, short codes stay in memory"));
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
        if config[k].as_u64().is_some_and(|n| n > 1) {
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
        let params = Params {
            size,
            distance: Distance::Cosine,
            m: 16,
            ef_construct: 100,
            full_scan: 0,
            multi: false,
            bits: 0,
            kind: Type::Full,
            cache: PathBuf::new(),
        };
        let mut c = Inner::new(&[(String::new(), params)].into(), &BTreeMap::new());
        for (f, kind) in [("tenth", "integer"), ("area", "integer"), ("time", "float")] {
            c.set_schema(f, Some(Field::new(&json!(kind)).unwrap()));
        }
        for i in 0..points {
            let mut v = vector(i, size);
            Distance::Cosine.prepare(&mut v);
            let payload = json!({ "tenth": i.wrapping_mul(7919) / 7 % 10, "area": i % 500 / 50, "time": i.wrapping_mul(7919) % points, "text": "some words" });
            let vectors = vec![(String::new(), Vector::Dense(v))];
            let payload = serde_json::from_value(payload).unwrap();
            c.apply(Change::Put(Point { id: PointId::Num(i), payload, vectors }));
        }
        while c.dense[""].indexed < points as usize {
            c.index_reserve();
            let done = c.index_step(4);
            c.index_commit(done, 4);
        }
        c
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
            let (f, none) = ([&f], HashSet::new());
            let run = |way: &str| {
                let (mut found, start) = (Vec::new(), Instant::now());
                for q in 0..queries {
                    let q = Vector::Dense(vector(points + q * 7, size));
                    let total = c.slots.len();
                    let allowed = match way {
                        "payload" => Allowed::Check(
                            Some(Test { filters: &f, numbers: vec![], only: false, reads: true }),
                            &none,
                            None,
                        ),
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
            let right: HashSet<u32> =
                c.ids.values().copied().filter(|s| c.matches(*s, Some(&[&f]))).collect();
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
            let prepared = prepare(&lock, &body, round % 2 == 0).unwrap();
            let (known, again) = (parse(body["filter"].clone()), parse(json!({"must": [body["filter"]]})));
            used += usize::from(known.known.is_some());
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
            assert!(parse(body["filter"].clone()).known.is_none());
        }
        assert_eq!(used > 50, cache.is_some(), "{used}");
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
            c.compact();
            assert_eq!((c.slots.len(), c.generation), (2400, 1));
            (12_000..12_100).for_each(|i| put(&mut c, i));
            for (id, slot) in &c.ids {
                let PointId::Num(i) = id else { panic!() };
                assert_eq!(Value::Object(c.payload(*slot)), json!({"k": i % 7, "i": i}));
            }
            let f = Filter::parse(Some(&json!({"must": [{"key": "k", "match": {"value": 3}}]})))
                .unwrap()
                .unwrap();
            let right: Vec<u32> = c.ids.values().copied().filter(|s| c.matches(*s, Some(&[&f]))).collect();
            assert_eq!(c.narrow(&[&f], usize::MAX).unwrap(), right);
        }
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
            let mask = Mask::new(6000, &c.lists(&f, 6000).unwrap());
            let allowed =
                Allowed::Check(Some(c.test(&f)), &none, Some(Listed { mask, exact: true, rare: true }));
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
