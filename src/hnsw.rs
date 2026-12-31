//! HNSW graph over vectors that live elsewhere. Insertion works through a
//! shared reference so that several threads can build while others search.
use crate::index::Mask;
use parking_lot::RwLock;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

const ENTRIES: usize = 16;
/// With a mask, this many nodes are compared for each one that is opened.
const AROUND: usize = 32;

/// The nodes that a search compares. All others cannot be accepted.
#[derive(Clone, Copy)]
pub struct Among<'a> {
    pub mask: &'a Mask,
    /// Whether a node fails that is in the mask, if that is known without much work.
    pub fails: Option<&'a dyn Fn(u32) -> bool>,
}

impl Among<'_> {
    fn passes(&self, n: u32) -> bool {
        self.fails.is_none_or(|fails| !fails(n))
    }
}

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

/// Bytes for the nodes that share a lock and an allocation.
const BLOCK: usize = 1792;
/// Up to this many nodes, a link takes three bytes instead of four.
const NARROW: usize = if cfg!(test) { 3000 } else { 1 << 24 };

/// Links above the lowest layer, which about one node of `m` has.
type Upper = HashMap<u32, RwLock<Vec<Vec<u32>>>>;

pub struct Hnsw {
    m: usize,
    ef_construct: usize,
    len: usize,
    /// Bytes of a link, of a node in the lowest layer, and nodes in a block.
    width: usize,
    row: usize,
    per: usize,
    /// The lowest layer: for each node the number of links, and room for all it may have.
    /// Blocks are empty until one of their nodes gets a link.
    blocks: Vec<RwLock<Box<[u8]>>>,
    upper: Upper,
    entry: RwLock<Option<(u32, usize)>>,
}

thread_local! {
    static VISITED: RefCell<(Vec<u8>, u8)> = const { RefCell::new((Vec::new(), 0)) };
}

fn read(row: &[u8], width: usize, mut f: impl FnMut(u32)) {
    let (count, links) = row.split_at(2);
    let count = u16::from_le_bytes([count[0], count[1]]) as usize;
    if width == 3 {
        links.as_chunks::<3>().0[..count].iter().for_each(|b| f(u32::from_le_bytes([b[0], b[1], b[2], 0])));
    } else {
        links.as_chunks::<4>().0[..count].iter().for_each(|b| f(u32::from_le_bytes(*b)));
    }
}

fn write(row: &mut [u8], width: usize, links: &[u32]) {
    row[..2].copy_from_slice(&(links.len() as u16).to_le_bytes());
    for (to, l) in row[2..].chunks_exact_mut(width).zip(links) {
        to.copy_from_slice(&l.to_le_bytes()[..width]);
    }
}

impl Hnsw {
    /// Without nodes. `m`: links of a node, `ef_construct`: how far an insertion looks.
    pub fn new(m: usize, ef_construct: usize) -> Self {
        let m = m.max(2);
        let row = 2 + m * 2 * 3;
        Hnsw {
            m,
            ef_construct: ef_construct.max(8),
            len: 0,
            width: 3,
            row,
            per: (BLOCK / row).max(1),
            blocks: Vec::new(),
            upper: Upper::new(),
            entry: RwLock::new(None),
        }
    }

    /// How many nodes have room.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Bytes that this many more nodes need, about.
    pub fn estimate(m: usize, nodes: usize) -> usize {
        // The rest is for upper layers and what the allocator adds.
        nodes * (m.max(2) * 6 + 2) * 10 / 9
    }

    fn add_blocks(&mut self) {
        self.blocks.resize_with(self.len.div_ceil(self.per), RwLock::default);
    }

    /// Makes room for nodes up to `len`. They are unreachable until inserted.
    pub fn grow(&mut self, len: usize) {
        if len > NARROW && self.width == 3 {
            let mut old = Hnsw::new(self.m, self.ef_construct);
            std::mem::swap(&mut old, self);
            (self.width, self.row, self.len) = (4, 2 + self.m * 2 * 4, old.len);
            self.per = (BLOCK / self.row).max(1);
            self.add_blocks();
            (self.upper, self.entry) = (std::mem::take(&mut old.upper), RwLock::new(*old.entry.read()));
            for id in 0..self.len as u32 {
                let links = old.links(id, 0);
                self.change(id, 0, |l| *l = links);
            }
        }
        for id in self.len..len {
            let level = self.level(id);
            if level > 0 {
                self.upper.insert(id as u32, RwLock::new(vec![Vec::new(); level]));
            }
        }
        self.len = self.len.max(len);
        self.add_blocks();
    }

    fn level(&self, id: usize) -> usize {
        // Deterministic level from a mixed id, distributed like -ln(u)/ln(m).
        let mut x = (id as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
        let u = ((x >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
        ((-u.ln() / (self.m as f64).ln()) as usize).min(16)
    }

    /// The highest layer that a node is in.
    fn top(&self, id: u32) -> usize {
        self.upper.get(&id).map_or(0, |u| u.read().len())
    }

    /// Calls `f` for the links of a node. It has none in layers above its own.
    fn each(&self, id: u32, layer: usize, mut f: impl FnMut(u32)) {
        if layer > 0 {
            if let Some(u) = self.upper.get(&id) {
                u.read().get(layer - 1).into_iter().flatten().for_each(|n| f(*n));
            }
            return;
        }
        let id = id as usize;
        let block = self.blocks[id / self.per].read();
        if !block.is_empty() {
            read(&block[id % self.per * self.row..][..self.row], self.width, f);
        }
    }

    fn links(&self, id: u32, layer: usize) -> Vec<u32> {
        let mut out = Vec::new();
        self.each(id, layer, |n| out.push(n));
        out
    }

    /// Changes the links of a node. Nothing happens in layers above its own. Others that
    /// need these links wait.
    fn change(&self, id: u32, layer: usize, f: impl FnOnce(&mut Vec<u32>)) {
        if layer > 0 {
            let mut own = self.upper.get(&id).map(RwLock::write);
            if let Some(l) = own.as_mut().and_then(|u| u.get_mut(layer - 1)) {
                f(l);
                l.shrink_to_fit();
            }
            return;
        }
        let id = id as usize;
        let mut block = self.blocks[id / self.per].write();
        let own = id % self.per * self.row..(id % self.per + 1) * self.row;
        let mut links = Vec::with_capacity(self.cap(0) + 1);
        if !block.is_empty() {
            read(&block[own.clone()], self.width, |n| links.push(n));
        }
        f(&mut links);
        links.truncate(self.cap(0));
        if block.is_empty() {
            if links.is_empty() {
                return;
            }
            *block = vec![0; self.row * self.per].into_boxed_slice();
        }
        write(&mut block[own], self.width, &links);
    }

    /// Level and links of a node, for a file.
    pub fn node(&self, id: usize) -> (usize, Vec<Vec<u32>>) {
        let id = id as u32;
        let level = self.top(id);
        (level, (0..=level).map(|l| self.links(id, l)).collect())
    }

    /// Takes over a node from a file. It must have room, see `grow`.
    pub fn restore(&mut self, id: u32, level: usize, mut layers: Vec<Vec<u32>>) {
        layers.resize(level + 1, Vec::new());
        let lowest = layers.remove(0);
        self.change(id, 0, |l| *l = lowest);
        for l in &mut layers {
            l.truncate(self.m);
            l.shrink_to_fit();
        }
        match layers.is_empty() {
            true => self.upper.remove(&id),
            false => self.upper.insert(id, RwLock::new(layers)),
        };
    }

    /// Chooses where searches begin, once all nodes are there. `weak` ones are inserted again
    /// and are no place to start from. False if the graph is of no use: a quarter of its
    /// `nodes` or more lost their links, or there is no place to begin.
    pub fn restored(&mut self, weak: &HashSet<u32>, nodes: usize) -> bool {
        let mut all: Vec<(u32, usize)> = self.upper.keys().map(|id| (*id, self.top(*id))).collect();
        all.sort_unstable_by_key(|(id, level)| (Reverse(*level), *id));
        let mut all = all.into_iter().chain((0..self.len as u32).map(|id| (id, 0)));
        let entry = all.find(|(id, _)| !weak.contains(id) && !self.links(*id, 0).is_empty());
        self.entry = RwLock::new(entry);
        nodes == 0 || entry.is_some() && weak.len() * 4 <= nodes
    }

    /// Whether a node has to be inserted again, by the number of its links before and now.
    pub fn is_weak(had: usize, left: usize) -> bool {
        left == 0 || left * 2 < had
    }

    /// Nodes move down to new numbers, `moved` gives them. The others are taken out. Returns
    /// the nodes with few links, also those that were never inserted. `restored` has to follow.
    pub fn renumber(&mut self, moved: &[u32]) -> Vec<u32> {
        let new = |id: u32| moved.get(id as usize).copied().filter(|n| *n != u32::MAX);
        let (mut weak, mut len) = (Vec::new(), 0);
        for old in 0..self.len as u32 {
            let Some(id) = new(old) else { continue };
            let links = self.links(old, 0);
            let had = links.len();
            let left: Vec<u32> = links.into_iter().filter_map(new).collect();
            if Hnsw::is_weak(had, left.len()) {
                weak.push(id);
            }
            // The one that was here has moved already.
            self.change(id, 0, |l| *l = left);
            len = id as usize + 1;
        }
        for (old, layers) in std::mem::take(&mut self.upper) {
            let Some(id) = new(old) else { continue };
            let fit = |l: Vec<u32>| l.into_iter().filter_map(new).collect::<Vec<u32>>();
            let layers = layers.into_inner().into_iter().map(fit).collect();
            self.upper.insert(id, RwLock::new(layers));
        }
        self.len = len;
        let (row, per) = (self.row, self.per);
        self.blocks.truncate(len.div_ceil(per));
        self.blocks.shrink_to_fit();
        // The room after the last node belongs to nobody.
        if let Some(last) = self.blocks.last_mut().filter(|_| len % per > 0) {
            last.get_mut().iter_mut().skip(len % per * row).for_each(|b| *b = 0);
        }
        for block in self.blocks.iter_mut().map(RwLock::get_mut) {
            if block.chunks(row).all(|node| node[..2] == [0, 0]) {
                *block = Box::default();
            }
        }
        weak
    }

    /// Gives a node new links in the place of those to nodes that are `gone`: the best of those
    /// that they lead to. Once all others have such links, the gone ones can be taken out, and
    /// searches still find their way. `near` compares the node with others, `sim` any two nodes.
    pub fn mend(
        &self,
        id: u32,
        gone: &impl Fn(u32) -> bool,
        near: &impl Fn(u32) -> f32,
        sim: &impl Fn(u32, u32) -> f32,
    ) {
        for layer in 0..=self.top(id) {
            let links = self.links(id, layer);
            let (mut next, mut found): (Vec<u32>, Vec<u32>) = links.iter().partition(|n| gone(**n));
            if next.is_empty() {
                continue;
            }
            let mut seen: HashSet<u32> = links.into_iter().chain([id]).collect();
            let own = found.len();
            // Behind a gone node there can be more of them.
            for _ in 0..4 {
                let mut further = Vec::new();
                for n in std::mem::take(&mut next) {
                    self.each(n, layer, |x| {
                        if seen.insert(x) {
                            let to = if gone(x) { &mut further } else { &mut found };
                            to.push(x);
                        }
                    });
                }
                if further.is_empty() || found.len() - own >= self.cap(layer) {
                    break;
                }
                next = further;
            }
            let mut all: Vec<Hit> = found.into_iter().map(|n| Hit(near(n), n)).collect();
            all.sort_unstable_by(|a, b| b.cmp(a));
            let chosen = self.select(&all, self.cap(layer), sim);
            self.change(id, layer, |l| *l = chosen);
        }
    }

    /// The same as `renumber`, as a new graph beside this one.
    pub fn renumbered(&self, moved: &[u32]) -> (Hnsw, Vec<u32>) {
        let new = |id: u32| moved.get(id as usize).copied().filter(|n| *n != u32::MAX);
        let len = (0..self.len as u32).rev().find_map(new).map_or(0, |id| id as usize + 1);
        let (mut graph, mut weak) = (Hnsw::new(self.m, self.ef_construct), Vec::new());
        graph.grow(len);
        for old in 0..self.len as u32 {
            let Some(id) = new(old) else { continue };
            let (level, mut layers) = self.node(old as usize);
            let had = layers[0].len();
            layers.iter_mut().for_each(|l| *l = l.iter().filter_map(|n| new(*n)).collect());
            if Hnsw::is_weak(had, layers[0].len()) {
                weak.push(id);
            }
            graph.restore(id, level, layers);
        }
        (graph, weak)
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
        let level = self.top(id);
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
        if at != id {
            // Searches that begin here need the links that are left.
            (0..=level).for_each(|l| self.change(id, l, Vec::clear));
        }
        let fit = |own: u32, layer: usize, list: &mut Vec<u32>| {
            if list.len() > self.cap(layer) {
                let mut all: Vec<Hit> = list.iter().map(|&n| Hit(sim(own, n), n)).collect();
                all.sort_unstable_by(|a, b| b.cmp(a));
                *list = self.select(&all, self.cap(layer), sim);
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
            self.change(id, layer, |links| {
                // Others may have found this node already.
                let new: Vec<u32> = chosen.iter().copied().filter(|c| !links.contains(c)).collect();
                links.extend(new);
                fit(id, layer, links);
            });
            for other in chosen {
                self.change(other, layer, |links| {
                    if !links.contains(&id) {
                        links.push(id);
                        fit(other, layer, links);
                    }
                });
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
        among: Option<Among>,
    ) -> Vec<Hit> {
        VISITED.with_borrow_mut(|(seen, stamp)| {
            seen.resize(seen.len().max(self.len), 0);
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
                self.each(h.1, layer, |n| {
                    if std::mem::replace(&mut seen[n as usize], *stamp) != *stamp {
                        around.push(n);
                    }
                });
                if let Some(a) = among {
                    // Comparing nodes that cannot be accepted would take most of the time.
                    // Their neighbours are looked at instead.
                    behind.clear();
                    around.retain(|n| {
                        let passes = a.mask.has(*n) && a.passes(*n);
                        if !passes {
                            behind.push(*n);
                        }
                        passes
                    });
                    for &b in &behind {
                        if around.len() >= AROUND {
                            break;
                        }
                        self.each(b, layer, |n| {
                            if a.mask.has(n) && seen[n as usize] != *stamp && a.passes(n) {
                                seen[n as usize] = *stamp;
                                around.push(n);
                            }
                        });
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

    /// The best `ef` accepted nodes. With `among`, no others are compared.
    pub fn search(
        &self,
        ef: usize,
        near: &impl Fn(u32) -> f32,
        accept: &impl Fn(u32) -> bool,
        among: Option<Among>,
    ) -> Vec<Hit> {
        let Some((at, top)) = *self.entry.read() else {
            return Vec::new();
        };
        let mut starts = vec![at];
        for layer in (1..=top).rev() {
            starts = self.closer(&starts, layer, near);
        }
        let found = self.search_layer(&starts, 0, ef, near, accept, among);
        if among.is_some() && found.len() < ef {
            // Every way on led through more than one rejected node.
            return self.search_layer(&starts, 0, ef, near, accept, None);
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn points(n: usize) -> Vec<[f32; 6]> {
        let mut x = 9u64;
        let mut next = || {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (x >> 40) as f32 / (1 << 24) as f32
        };
        (0..n).map(|_| std::array::from_fn(|_| next())).collect()
    }

    fn sim(a: &[f32; 6], b: &[f32; 6]) -> f32 {
        -a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum::<f32>()
    }

    /// The share of the ten nearest that a search finds.
    fn recall(g: &Hnsw, all: &[[f32; 6]]) -> f64 {
        let mut found = 0;
        for q in points(5100).split_off(5000) {
            let mut right: Vec<Hit> = all.iter().zip(0..).map(|(p, i)| Hit(sim(p, &q), i)).collect();
            right.sort_unstable_by(|a, b| b.cmp(a));
            let hits = g.search(100, &|s| sim(&all[s as usize], &q), &|_| true, None);
            found += hits[..10].iter().filter(|h| right[..10].contains(h)).count();
        }
        found as f64 / 1000.0
    }

    fn insert(g: &Hnsw, all: &[[f32; 6]], id: u32) {
        let near = |a: u32, b: u32| sim(&all[a as usize], &all[b as usize]);
        g.insert(id, &|s| near(id, s), &near);
    }

    #[test]
    fn nodes_that_are_not_there_take_no_room() {
        let all = points(3000);
        let mut g = Hnsw::new(8, 60);
        g.grow(3000);
        (1000..1500).for_each(|i| insert(&g, &all, i));
        let used = |g: &Hnsw| g.blocks.iter().filter(|b| !b.read().is_empty()).count() * g.per;
        assert!((500..600).contains(&used(&g)), "{}", used(&g));
        let moved: Vec<u32> = (0..3000).map(|i| if i % 5 > 0 { i - i / 5 - 1 } else { u32::MAX }).collect();
        g.renumber(&moved);
        assert!(used(&g) < 600, "{}", used(&g));
        assert!(!g.node(moved[1201] as usize).1[0].is_empty());
    }

    #[test]
    fn the_node_where_searches_begin_can_be_inserted_again() {
        let all = points(2000);
        let mut g = Hnsw::new(8, 60);
        g.grow(2000);
        (0..2000).for_each(|i| insert(&g, &all, i));
        for _ in 0..3 {
            let (entry, _) = g.entry.read().unwrap();
            insert(&g, &all, entry);
            assert!(recall(&g, &all) > 0.97);
        }
    }

    #[test]
    fn links_stay_when_there_are_many_nodes_and_when_some_go() {
        let all = points(4000);
        let mut g = Hnsw::new(8, 60);
        for from in (0..4000).step_by(500) {
            // On the way, links become wider.
            g.grow(from + 500);
            (from..from + 500).for_each(|i| insert(&g, &all, i as u32));
        }
        assert_eq!((g.width, g.len()), (4, 4000));
        assert!(recall(&g, &all) > 0.97);
        assert!((0..4000).all(|i| {
            let (level, links) = g.node(i);
            links.len() == level + 1 && links.iter().enumerate().all(|(l, x)| x.len() <= g.cap(l))
        }));

        // The same graph from what a file has.
        let mut copy = Hnsw::new(8, 60);
        copy.grow(4000);
        (0..4000).for_each(|i| {
            let (level, links) = g.node(i);
            copy.restore(i as u32, level, links);
        });
        assert!(copy.restored(&HashSet::new(), 4000));
        assert!((0..4000).all(|i| g.node(i) == copy.node(i)));
        assert!(recall(&copy, &all) > 0.97);

        // Two of three nodes go.
        let mut moved = vec![u32::MAX; 4000];
        let left: Vec<[f32; 6]> = (0..4000).step_by(3).map(|i| all[i]).collect();
        (0..4000).step_by(3).enumerate().for_each(|(new, old)| moved[old] = new as u32);
        let weak = g.renumber(&moved);
        g.restored(&weak.iter().copied().collect(), left.len());
        assert_eq!(g.len(), left.len());
        assert!(g.blocks.len() == left.len().div_ceil(g.per));
        weak.iter().for_each(|i| insert(&g, &left, *i));
        assert!(recall(&g, &left) > 0.97);

        // With new links before that, no node has to be inserted again.
        assert!(weak.len() > left.len() / 4, "{}", weak.len());
        let gone = |i: u32| moved[i as usize] == u32::MAX;
        let near = |a: u32, b: u32| sim(&all[a as usize], &all[b as usize]);
        (0..4000).step_by(3).for_each(|i| copy.mend(i, &gone, &|n| near(i, n), &near));
        let (mut aside, weak) = copy.renumbered(&moved);
        assert!(aside.restored(&weak.iter().copied().collect(), left.len()));
        assert!((aside.len(), weak.len()) == (left.len(), 0), "{}", weak.len());
        assert!(recall(&aside, &left) > 0.97, "{}", recall(&aside, &left));
        let weak = copy.renumber(&moved);
        assert!(copy.restored(&HashSet::new(), left.len()) && weak.is_empty());
        assert!((0..left.len()).all(|i| aside.node(i) == copy.node(i)));
        g.grow(left.len() + 10);
        assert!((left.len()..left.len() + 10).all(|i| g.node(i).1[0].is_empty()), "nothing is left there");
        assert!(g.renumber(&vec![u32::MAX; left.len() + 10]).is_empty());
        assert!(g.restored(&HashSet::new(), 0) && !g.restored(&HashSet::new(), 1));
        assert!(g.search(10, &|_| 0.0, &|_| true, None).is_empty());
    }
}
