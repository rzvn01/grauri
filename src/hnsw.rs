//! HNSW graph over vectors that live elsewhere. Insertion works through a
//! shared reference so that several threads can build while others search.
use crate::index::Mask;
use parking_lot::RwLock;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

const ENTRIES: usize = 16;
/// With a mask, this many nodes are compared for each one that is opened.
const AROUND: usize = 32;

/// Similarity with a total order; larger is closer.
#[derive(Clone, Copy, PartialEq)]
pub struct Hit(pub f32, pub u32);

impl Eq for Hit {}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Hit {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0).then(other.1.cmp(&self.1))
    }
}

struct Node {
    level: usize,
    links: RwLock<Vec<Vec<u32>>>,
}

pub struct Hnsw {
    m: usize,
    ef_construct: usize,
    nodes: Vec<Node>,
    entry: RwLock<Option<(u32, usize)>>,
}

thread_local! {
    static VISITED: RefCell<(Vec<u32>, u32)> = const { RefCell::new((Vec::new(), 0)) };
}

impl Hnsw {
    pub fn new(m: usize, ef_construct: usize) -> Self {
        Hnsw { m: m.max(2), ef_construct: ef_construct.max(8), nodes: Vec::new(), entry: RwLock::new(None) }
    }

    /// Makes room for nodes up to `len`. They are unreachable until inserted.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn grow(&mut self, len: usize) {
        for id in self.nodes.len()..len {
            let level = self.level(id);
            self.nodes.push(Node { level, links: RwLock::new(Vec::new()) });
        }
    }

    fn level(&self, id: usize) -> usize {
        {
            // Deterministic level from a mixed id, distributed like -ln(u)/ln(m).
            let mut x = (id as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            x ^= x >> 31;
            let u = ((x >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
            ((-u.ln() / (self.m as f64).ln()) as usize).min(16)
        }
    }

    /// Level and links of a node, for a file.
    pub fn node(&self, id: usize) -> (usize, Vec<Vec<u32>>) {
        (self.nodes[id].level, self.nodes[id].links.read().clone())
    }

    /// A graph from a file. Nodes without contents wait to be inserted; `weak` ones
    /// are inserted again and are no place to start from.
    pub fn restored(
        m: usize,
        ef_construct: usize,
        nodes: Vec<Option<(usize, Vec<Vec<u32>>)>>,
        weak: &std::collections::HashSet<u32>,
    ) -> Hnsw {
        let mut graph = Hnsw::new(m, ef_construct);
        let mut entry: Option<(u32, usize)> = None;
        for (id, n) in nodes.into_iter().enumerate() {
            let (level, links) = n.unwrap_or_else(|| (graph.level(id), Vec::new()));
            let linked = links.first().is_some_and(|l| !l.is_empty()) && !weak.contains(&(id as u32));
            if linked && entry.is_none_or(|(_, top)| level > top) {
                entry = Some((id as u32, level));
            }
            graph.nodes.push(Node { level, links: RwLock::new(links) });
        }
        graph.entry = RwLock::new(entry);
        graph
    }

    fn cap(&self, layer: usize) -> usize {
        if layer == 0 {
            self.m * 2
        } else {
            self.m
        }
    }

    /// `near` compares the new node with others, `sim` any two nodes.
    pub fn insert(&self, id: u32, near: &impl Fn(u32) -> f32, sim: &(impl Fn(u32, u32) -> f32 + Sync)) {
        let level = self.nodes[id as usize].level;
        *self.nodes[id as usize].links.write() = vec![Vec::new(); level + 1];
        let (at, top) = {
            let mut entry = self.entry.write();
            match *entry {
                None => {
                    *entry = Some((id, level));
                    return;
                }
                Some(e) => e,
            }
        };
        let mut starts = vec![at];
        for layer in (level + 1..=top).rev() {
            starts = self.closer(&starts, layer, near);
        }
        for layer in (0..=level.min(top)).rev() {
            let found = self.search_layer(&starts, layer, self.ef_construct, near, &|n| n != id, None);
            if found.is_empty() {
                continue;
            }
            starts = found.iter().map(|h| h.1).collect();
            let chosen = self.select(&found, self.m, sim);
            {
                let mut links = self.nodes[id as usize].links.write();
                for c in &chosen {
                    if !links[layer].contains(c) {
                        links[layer].push(*c);
                    }
                }
            }
            for other in chosen {
                let mut links = self.nodes[other as usize].links.write();
                let Some(list) = links.get_mut(layer) else { continue };
                if list.contains(&id) {
                    continue;
                }
                list.push(id);
                if list.len() > self.cap(layer) {
                    let mut all: Vec<Hit> = list.iter().map(|&n| Hit(sim(other, n), n)).collect();
                    all.sort_unstable_by(|a, b| b.cmp(a));
                    *list = self.select(&all, self.cap(layer), sim);
                }
            }
        }
        if level > top {
            let mut entry = self.entry.write();
            if entry.is_none_or(|(_, t)| level > t) {
                *entry = Some((id, level));
            }
        }
    }

    /// Prefers neighbours that are not already covered by a closer one.
    fn select(&self, sorted: &[Hit], max: usize, sim: &impl Fn(u32, u32) -> f32) -> Vec<u32> {
        let mut chosen: Vec<u32> = Vec::with_capacity(max);
        let mut spare = Vec::new();
        for h in sorted {
            if chosen.len() == max {
                break;
            }
            if chosen.iter().all(|&c| sim(h.1, c) < h.0) {
                chosen.push(h.1);
            } else {
                spare.push(h.1);
            }
        }
        let free = max - chosen.len();
        chosen.extend(spare.into_iter().take(free));
        chosen
    }

    /// A few good entry points for the layer below. A single one can end in the
    /// wrong cluster.
    fn closer(&self, starts: &[u32], layer: usize, near: &impl Fn(u32) -> f32) -> Vec<u32> {
        self.search_layer(starts, layer, ENTRIES, near, &|_| true, None).into_iter().map(|h| h.1).collect()
    }

    /// Best `ef` accepted nodes, closest first. Rejected nodes are still walked.
    fn search_layer(
        &self,
        starts: &[u32],
        layer: usize,
        ef: usize,
        near: &impl Fn(u32) -> f32,
        accept: &impl Fn(u32) -> bool,
        mask: Option<&Mask>,
    ) -> Vec<Hit> {
        VISITED.with_borrow_mut(|(seen, stamp)| {
            seen.resize(seen.len().max(self.nodes.len()), 0);
            *stamp = stamp.wrapping_add(1);
            if *stamp == 0 {
                seen.fill(0);
                *stamp = 1;
            }
            let mut open = BinaryHeap::new();
            let mut best: BinaryHeap<Reverse<Hit>> = BinaryHeap::new();
            for &s in starts {
                if std::mem::replace(&mut seen[s as usize], *stamp) != *stamp {
                    let hit = Hit(near(s), s);
                    open.push(hit);
                    if accept(s) {
                        best.push(Reverse(hit));
                    }
                }
            }
            while best.len() > ef {
                best.pop();
            }
            let (mut around, mut behind) = (Vec::new(), Vec::new());
            while let Some(h) = open.pop() {
                if best.len() >= ef && h.0 < best.peek().unwrap().0 .0 {
                    break;
                }
                around.clear();
                if let Some(l) = self.nodes[h.1 as usize].links.read().get(layer) {
                    around.extend_from_slice(l);
                }
                around.retain(|n| std::mem::replace(&mut seen[*n as usize], *stamp) != *stamp);
                if let Some(m) = mask {
                    // Comparing nodes that cannot be accepted would take most of the time.
                    // Their neighbours are looked at instead.
                    behind.clear();
                    behind.extend(around.iter().copied().filter(|n| !m.has(*n)));
                    around.retain(|n| m.has(*n));
                    for &b in &behind {
                        if around.len() >= AROUND {
                            break;
                        }
                        if let Some(l) = self.nodes[b as usize].links.read().get(layer) {
                            let new = |n: &u32| {
                                m.has(*n) && std::mem::replace(&mut seen[*n as usize], *stamp) != *stamp
                            };
                            around.extend(l.iter().copied().filter(new));
                        }
                    }
                }
                for &n in &around {
                    let hit = Hit(near(n), n);
                    if best.len() < ef || hit > best.peek().unwrap().0 {
                        open.push(hit);
                        if accept(n) {
                            best.push(Reverse(hit));
                            if best.len() > ef {
                                best.pop();
                            }
                        }
                    }
                }
            }
            let mut out: Vec<Hit> = best.into_iter().map(|r| r.0).collect();
            out.sort_unstable_by(|a, b| b.cmp(a));
            out
        })
    }

    /// Nodes outside of the mask cannot be accepted.
    pub fn search(
        &self,
        ef: usize,
        near: &impl Fn(u32) -> f32,
        accept: &impl Fn(u32) -> bool,
        mask: Option<&Mask>,
    ) -> Vec<Hit> {
        let Some((at, top)) = *self.entry.read() else {
            return Vec::new();
        };
        let mut starts = vec![at];
        for layer in (1..=top).rev() {
            starts = self.closer(&starts, layer, near);
        }
        let found = self.search_layer(&starts, 0, ef, near, accept, mask);
        if mask.is_some() && found.len() < ef {
            // Every way on led through more than one rejected node.
            return self.search_layer(&starts, 0, ef, near, accept, None);
        }
        found
    }
}
