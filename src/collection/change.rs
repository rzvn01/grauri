//! Putting points in and taking them out, with their vectors and payload indexes.
use super::*;

pub enum Change {
    Put(Point),
    /// The vectors are the ones already stored.
    Payload(Point),
    /// Vectors are compared even where that means reading them from the cache.
    Follow(Point),
    Delete(PointId),
}

impl Inner {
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

    pub(super) fn prepare_dense(&self, name: &str, v: &mut [f32]) -> ApiResult<()> {
        self.check_size(name, v)?;
        self.dense[name].params.prepare(v)
    }

    /// Makes a change visible.
    pub fn apply(&mut self, change: Change) {
        match change {
            Change::Delete(id) => {
                if let Some(slot) = self.ids.remove(id) {
                    self.delete_slot(slot);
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
                    self.delete_slot(slot);
                }
                self.add_slot(p);
            }
        }
    }

    pub(super) fn replace_payload(&mut self, slot: u32, p: Point) {
        let raw = pack(&p.payload);
        if self.reindex(slot, &raw) {
            let new = self.payloads.put(&raw);
            self.payloads.free(std::mem::replace(&mut self.slots[slot as usize], new));
        }
    }

    /// Brings the payload indexes from the stored payload of a slot to a new one. False if
    /// both are the same, so that nothing has to change.
    pub(super) fn reindex(&mut self, slot: u32, raw: &[u8]) -> bool {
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

    /// Whether these are the vectors of a point. A vector that cannot be read counts as
    /// another one: whoever asks has the right one and stores it again.
    pub(super) fn has_vectors(&self, slot: u32, vectors: &[(String, Vector)]) -> bool {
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

    pub(super) fn index(&mut self, slot: u32, payload: View) {
        let Indexes(indexes, fields) = &mut self.indexes;
        indexes.iter_mut().for_each(|(path, i)| i.add(slot, payload, path, &fields[path]));
    }

    pub(super) fn unindex(&mut self, slot: u32) {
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

    /// An index over all payloads, for `put_schema`. Nothing may change in between.
    pub fn build_index(&self, path: &str, field: Field) -> Result<(Arc<Field>, FieldIndex), String> {
        self.index_of(path, field, self.places().map(|(slot, p)| (p, slot)))
    }

    pub(super) fn index_of(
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

    /// Builds the index of a payload field, or removes it.
    pub fn set_schema(&mut self, path: &str, field: Option<Field>) {
        let new = field.map(|f| self.build_index(path, f)).transpose();
        // Without the index, filters read the payloads.
        let new = new.unwrap_or_else(|e| {
            eprintln!("no index for `{path}`: {e}");
            None
        });
        self.put_schema(path, new);
    }

    pub(super) fn delete_slot(&mut self, slot: u32) {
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

    pub(super) fn add_slot(&mut self, p: Point) {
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

    /// Bytes for names that existing points have no vector under. Each slot needs a little.
    pub fn names_cost(&self, dense: &BTreeMap<String, Params>, sparse: &BTreeMap<String, bool>) -> usize {
        let new = dense.iter().filter(|(n, _)| !self.dense.contains_key(*n) && !self.multi.contains_key(*n));
        let each = |p: &Params| if p.multi { std::mem::size_of::<Option<Rows>>() } else { 8 };
        let sparse = sparse.keys().filter(|n| !self.sparse.contains_key(*n)).count();
        let each_slot = new.map(|(_, p)| each(p)).sum::<usize>() + sparse * 48;
        self.slots.len() * each_slot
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

    /// Payloads that wait to be moved between memory and files.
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
}
