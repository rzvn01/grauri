//! Which slot a point has, in the order of the ids, and which id a slot has.
//!
//! A tree of the standard library takes about 50 bytes for each point. Here, ids are in
//! sorted blocks, and numbers and UUIDs apart, so that a number needs about 13.
use crate::index::Mask;
use crate::types::PointId;
use uuid::Uuid;

/// Ids per block.
const FULL: usize = 256;

struct Block<K> {
    keys: Vec<K>,
    slots: Vec<u32>,
}

struct Sorted<K> {
    /// The smallest id of each block.
    first: Vec<K>,
    blocks: Vec<Block<K>>,
    len: usize,
}

impl<K> Default for Sorted<K> {
    fn default() -> Self {
        Sorted { first: Vec::new(), blocks: Vec::new(), len: 0 }
    }
}

impl<K: Copy + Ord> Sorted<K> {
    /// Block and place of an id, or where it belongs.
    fn find(&self, k: K) -> (usize, Result<usize, usize>) {
        let b = self.first.partition_point(|f| *f <= k).saturating_sub(1);
        (b, self.blocks.get(b).map_or(Err(0), |b| b.keys.binary_search(&k)))
    }

    fn get(&self, k: K) -> Option<u32> {
        let (b, at) = self.find(k);
        let at = at.ok()?;
        Some(self.blocks[b].slots[at])
    }

    /// Returns the slot that the id had.
    fn insert(&mut self, k: K, slot: u32) -> Option<u32> {
        let (mut b, at) = self.find(k);
        let mut at = match at {
            Ok(at) => return Some(std::mem::replace(&mut self.blocks[b].slots[at], slot)),
            Err(at) => at,
        };
        self.len += 1;
        if self.blocks.is_empty() {
            self.add(0, Block { keys: vec![k], slots: vec![slot] });
            return None;
        }
        let end = at == FULL && b + 1 == self.blocks.len();
        if self.blocks[b].keys.len() == FULL {
            // Ids that only grow leave full blocks behind.
            let half = if end { FULL } else { FULL / 2 };
            let old = &mut self.blocks[b];
            let new = Block { keys: old.keys.split_off(half), slots: old.slots.split_off(half) };
            if end {
                self.add(b + 1, Block { keys: vec![k], slots: vec![slot] });
                return None;
            }
            self.add(b + 1, new);
            if at > half {
                (b, at) = (b + 1, at - half);
            }
        }
        let block = &mut self.blocks[b];
        block.keys.insert(at, k);
        block.slots.insert(at, slot);
        self.first[b] = block.keys[0];
        None
    }

    fn add(&mut self, at: usize, b: Block<K>) {
        self.first.insert(at, b.keys[0]);
        self.blocks.insert(at, b);
    }

    fn remove(&mut self, k: K) -> Option<u32> {
        let (b, at) = self.find(k);
        let at = at.ok()?;
        self.len -= 1;
        self.blocks[b].keys.remove(at);
        let slot = self.blocks[b].slots.remove(at);
        // Small blocks become one with their neighbour.
        let size = |b: usize| self.blocks.get(b).map_or(FULL, |b| b.keys.len());
        if size(b) == 0 {
            self.blocks.remove(b);
            self.first.remove(b);
            return Some(slot);
        }
        let left = if size(b) + size(b + 1) <= FULL / 2 { Some(b) } else { b.checked_sub(1) };
        if let Some(l) = left.filter(|l| size(*l) + size(l + 1) <= FULL / 2) {
            let right = self.blocks.remove(l + 1);
            self.first.remove(l + 1);
            self.blocks[l].keys.extend(right.keys);
            self.blocks[l].slots.extend(right.slots);
        }
        if let Some(block) = self.blocks.get(b) {
            self.first[b] = block.keys[0];
        }
        Some(slot)
    }

    fn from(&self, k: Option<K>) -> impl Iterator<Item = u32> + '_ {
        let (b, at) = k.map_or((0, Ok(0)), |k| self.find(k));
        let (Ok(at) | Err(at)) = at;
        let first = self.blocks.get(b).map_or(&[][..], |b| &b.slots[at..]);
        let others = self.blocks.get(b + 1..).unwrap_or_default();
        first.iter().chain(others.iter().flat_map(|b| &b.slots)).copied()
    }

    fn slots(&mut self) -> impl Iterator<Item = &mut u32> {
        self.blocks.iter_mut().flat_map(|b| &mut b.slots)
    }
}

#[derive(Default)]
pub struct Ids {
    numbers: Sorted<u64>,
    uuids: Sorted<u128>,
    /// Ids by slot. The upper halves exist from the first UUID on.
    low: Vec<u64>,
    high: Vec<u64>,
    is_uuid: Mask,
}

impl Ids {
    /// Number of points.
    pub fn len(&self) -> usize {
        self.numbers.len + self.uuids.len
    }

    /// The slot of a point.
    pub fn get(&self, id: PointId) -> Option<u32> {
        match id {
            PointId::Num(n) => self.numbers.get(n),
            PointId::Uuid(u) => self.uuids.get(u.as_u128()),
        }
    }

    /// Forgets a point. Returns its slot.
    pub fn remove(&mut self, id: PointId) -> Option<u32> {
        match id {
            PointId::Num(n) => self.numbers.remove(n),
            PointId::Uuid(u) => self.uuids.remove(u.as_u128()),
        }
    }

    /// Gives the next slot to a point.
    pub fn push(&mut self, id: PointId) {
        let slot = self.low.len() as u32;
        match id {
            PointId::Num(n) => {
                self.numbers.insert(n, slot);
                self.low.push(n);
                if !self.high.is_empty() {
                    self.high.push(0);
                }
            }
            PointId::Uuid(u) => {
                let n = u.as_u128();
                self.uuids.insert(n, slot);
                self.high.resize(self.low.len(), 0);
                self.low.push(n as u64);
                self.high.push((n >> 64) as u64);
                self.is_uuid.add(slot);
            }
        }
    }

    /// The point that a slot belongs to, or belonged to.
    pub fn of(&self, slot: u32) -> PointId {
        let low = self.low[slot as usize];
        if !self.is_uuid.has(slot) {
            return PointId::Num(low);
        }
        PointId::Uuid(Uuid::from_u128(u128::from(self.high[slot as usize]) << 64 | u128::from(low)))
    }

    /// Slots in the order of the ids, from this one on.
    pub fn from(&self, id: Option<PointId>) -> impl Iterator<Item = u32> + '_ {
        let (n, u) = match id {
            None => (Some(None), None),
            Some(PointId::Num(n)) => (Some(Some(n)), None),
            Some(PointId::Uuid(u)) => (None, Some(u.as_u128())),
        };
        n.map(|n| self.numbers.from(n)).into_iter().flatten().chain(self.uuids.from(u))
    }

    /// Slots move down to new numbers, `moved` gives them. Nothing is left of the others.
    pub fn renumber(&mut self, moved: &[u32]) {
        self.numbers.slots().chain(self.uuids.slots()).for_each(|s| *s = moved[*s as usize]);
        let mut is_uuid = Mask::default();
        let all = moved.iter().enumerate().filter(|(_, new)| **new != u32::MAX);
        all.for_each(|(old, new)| {
            if self.is_uuid.has(old as u32) {
                is_uuid.add(*new);
            }
        });
        self.is_uuid = is_uuid;
        keep(&mut self.low, moved);
        if !self.high.is_empty() {
            keep(&mut self.high, moved);
        }
    }
}

/// Leaves out what belongs to slots that are gone.
pub fn keep<T>(all: &mut Vec<T>, moved: &[u32]) {
    let mut old = moved.iter();
    all.retain(|_| old.next().is_some_and(|new| *new != u32::MAX));
    all.shrink_to_fit();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn behaves_like_a_tree() {
        let mut x = 7u64;
        let mut next = |n: u64| {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (x >> 33) % n
        };
        for kind in 0..3 {
            let (mut ids, mut model) = (Ids::default(), BTreeMap::new());
            let make = |n: u64| match kind {
                0 => PointId::Num(n),
                1 => PointId::Uuid(Uuid::from_u128(u128::from(n) << 90 | 5)),
                _ if n.is_multiple_of(3) => PointId::Num(n),
                _ => PointId::Uuid(Uuid::from_u128(u128::from(n))),
            };
            let mut slots = 0u32;
            for round in 0..60_000u64 {
                // First growing ids, then random ones, then mostly deletions.
                let id = make(if round < 5000 { round } else { next(9000) });
                if round > 5000 && next(10) < if round < 30_000 { 3 } else { 6 } {
                    assert_eq!(ids.remove(id), model.remove(&id));
                } else {
                    ids.push(id);
                    model.insert(id, slots);
                    slots += 1;
                }
                if round % 4999 == 0 || round == 59_999 {
                    assert_eq!(ids.len(), model.len());
                    assert!(model.iter().all(|(id, s)| ids.get(*id) == Some(*s) && ids.of(*s) == *id));
                    for from in [None, Some(make(0)), Some(make(4321)), Some(make(20_000))] {
                        let all: Vec<u32> = model
                            .iter()
                            .filter(|(id, _)| from.is_none_or(|f| **id >= f))
                            .map(|(_, s)| *s)
                            .collect();
                        assert_eq!(ids.from(from).collect::<Vec<_>>(), all, "{kind} {from:?}");
                    }
                    assert!(ids.numbers.blocks.len() + ids.uuids.blocks.len() < 6 + model.len() / 60);
                }
            }
            // Without the gaps, the slots have new numbers in the same order.
            let mut moved = vec![u32::MAX; slots as usize];
            let mut live: Vec<u32> = model.values().copied().collect();
            live.sort_unstable();
            live.iter().enumerate().for_each(|(new, old)| moved[*old as usize] = new as u32);
            ids.renumber(&moved);
            model.values_mut().for_each(|s| *s = moved[*s as usize]);
            assert!(model.iter().all(|(id, s)| ids.get(*id) == Some(*s) && ids.of(*s) == *id));
            assert_eq!((ids.low.len(), ids.len()), (model.len(), model.len()));
        }
    }
}
