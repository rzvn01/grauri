//! Building the search indexes in steps, and what is stored of them.
use super::*;

/// Whether so many vectors wait for the graph that it should take them in. What waits is
/// compared one by one, so it counts for all parts together.
pub(super) fn due(d: &Column, total: usize, share: usize) -> bool {
    let waiting = total - d.indexed;
    waiting >= INDEX_FROM || (d.indexed > 0 && waiting >= INDEX_FROM / 4 / share)
}

impl Inner {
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

    /// A search index without points, with the settings of this name.
    pub fn graph_empty(&self, name: &str) -> Option<Hnsw> {
        let p = &self.dense.get(name)?.params;
        Some(Hnsw::new(p.m, p.ef_construct))
    }

    /// All slots, also those of deleted points.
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

    /// Notes that the search index is in a file now.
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

    /// What the search index depends on. A stored one with other settings is of no use.
    pub fn graph_settings(&self, name: &str) -> Option<Value> {
        let p = &self.dense.get(name)?.params;
        Some(crate::stored::settings(p.size, p.m, p.ef_construct, &format!("{:?}", p.distance)))
    }

    /// Settings, and up to which slot the graph is complete.
    pub fn graph_head(&self, name: &str) -> Option<(Value, usize)> {
        let d = self.dense.get(name)?;
        Some((self.graph_settings(name)?, d.indexed))
    }

    /// Points of the search index with their links, for a file.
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

    /// Whether a search index was given up, so that its file has to go.
    pub fn any_outdated(&self) -> bool {
        self.dense.values().any(|d| d.outdated)
    }

    /// Names of vectors whose graph was given up. The files are of no use any more.
    pub fn graphs_outdated(&mut self) -> Vec<String> {
        let all =
            self.dense.iter_mut().filter_map(|(n, d)| std::mem::take(&mut d.outdated).then(|| n.clone()));
        all.collect()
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

    /// Notes what `index_step` has done.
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
}
