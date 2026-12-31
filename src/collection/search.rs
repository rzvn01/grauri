//! Finding the nearest points of a collection, and comparing stored vectors.
use super::*;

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

pub(super) fn max_sim(metric: Distance, size: usize, a: &[f32], b: &[f32]) -> f32 {
    let best = |row: &[f32]| b.chunks(size).map(|x| metric.sim(row, x)).fold(f32::NEG_INFINITY, f32::max);
    a.chunks(size).map(best).sum()
}

pub(super) fn sparse_dot(t: &[u32], v: &[f32], u: &[u32], w: &[f32]) -> f32 {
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
pub(super) struct Top<'a> {
    pub(super) k: usize,
    pub(super) heap: Heap<'a>,
}

/// Points with the same score come in the order of their slots. Those of several parts cannot
/// be compared, so there the ids decide, also about which ones are left out.
pub(super) enum Heap<'a> {
    Slots(BinaryHeap<Reverse<Hit>>),
    Ids(&'a Ids, BinaryHeap<Reverse<Named>>),
}

#[derive(PartialEq)]
pub(super) struct Named(pub(super) f32, pub(super) PointId, pub(super) u32);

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

pub(super) fn put<T: Ord>(heap: &mut BinaryHeap<Reverse<T>>, k: usize, h: T) {
    if heap.len() < k {
        heap.push(Reverse(h));
    } else if heap.peek().is_some_and(|w| h > w.0) {
        heap.pop();
        heap.push(Reverse(h));
    }
}

impl Top<'_> {
    pub(super) fn add(&mut self, h: Hit) {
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
    pub(super) fn least(&self) -> f32 {
        let least = match &self.heap {
            Heap::Slots(heap) => heap.peek().map(|h| h.0 .0),
            Heap::Ids(_, heap) => heap.peek().map(|h| h.0 .0),
        };
        least.unwrap_or(f32::NEG_INFINITY)
    }

    pub(super) fn finish(self) -> Vec<Hit> {
        match self.heap {
            Heap::Slots(heap) => heap.into_sorted_vec().into_iter().map(|r| r.0).collect(),
            Heap::Ids(_, heap) => heap.into_sorted_vec().into_iter().map(|r| Hit(r.0 .0, r.0 .2)).collect(),
        }
    }
}

/// The sum of some vectors, and how many there are.
#[derive(Default)]
pub struct Total(pub(super) Vec<f32>, pub(super) usize);

impl Total {
    /// Adds a vector.
    pub fn add(&mut self, v: &[f32]) {
        // The neutral value, also for a negative zero.
        self.0.resize(v.len(), -0.0);
        self.0.iter_mut().zip(v).for_each(|(sum, x)| *sum += x);
        self.1 += 1;
    }

    /// Whether nothing was added.
    pub fn is_empty(&self) -> bool {
        self.1 == 0
    }

    pub(super) fn mean(self) -> Vec<f32> {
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

impl Inner {
    /// The index of a text field, and the words of a query for it, each once.
    pub(super) fn words(&self, path: &str, q: &str) -> ApiResult<(&Scores, Vec<String>)> {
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
    pub(super) fn compare_again(&self, d: &Column, q: &[f32], all: &[Hit], best: &mut Top, off: &mut f64) {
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
    pub(super) fn scans(&self, d: &Column, k: usize, p: SearchParams) -> bool {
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
    pub(super) fn walk(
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

    pub(super) fn vector_ref(&self, name: &str, slot: u32) -> ApiResult<Option<Raw<'_>>> {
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
    pub(super) fn similarity(&self, name: &str, a: &Vector, b: &Raw) -> f32 {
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

    pub(super) fn top(&self, k: usize) -> Top<'_> {
        let heap = match self.share {
            1 => Heap::Slots(BinaryHeap::new()),
            _ => Heap::Ids(&self.ids, BinaryHeap::new()),
        };
        Top { k, heap }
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
