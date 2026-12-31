//! Search graphs in files, so that they need not be built again after a start.
//!
//! A file is only a shortcut. Every node has a checksum of its vector: nodes whose
//! point changed or is gone are left out, and points without a node are inserted
//! as usual. A missing, old or damaged file costs time, never correct results.
use crate::collection::Inner;
use crate::frame;
use crate::hnsw::Hnsw;
use crate::types::PointId;
use parking_lot::RwLock;
use ring::digest;
use serde_json::{json, Value};
use std::fs;
use std::io::{BufReader, BufWriter, Seek, Write};
use std::path::{Path, PathBuf};

const HEAD: u64 = 0x4752_4150_0001;
const NODES: u64 = 0x4752_4150_0002;
const END: u64 = 0x4752_4150_0003;
/// Nodes per frame, and per turn with the lock.
const PART: usize = 5000;
/// Below this share of usable nodes, a new graph is better.
const ENOUGH: f64 = 0.8;

/// A node of a graph. The slots are those of the instance that wrote it.
pub struct Node {
    pub slot: u32,
    pub id: PointId,
    pub sum: u32,
    pub level: usize,
    pub links: Vec<Vec<u32>>,
}

/// What a file gives for the present slots.
pub(crate) struct Graph {
    /// Slots below this number are covered.
    pub slots: usize,
    pub graph: Hnsw,
    /// Have to be inserted: not in the graph at all (true), or with few links left.
    pub open: Vec<(u32, bool)>,
}

/// Where stored search indexes are.
pub fn folder(dir: &Path) -> PathBuf {
    dir.join("index")
}

/// `owner` is the number of the collection, with the part if it is divided.
fn file(dir: &Path, owner: &str, name: &str) -> PathBuf {
    let hash = digest::digest(&digest::SHA256, name.as_bytes());
    let short: String = hash.as_ref()[..8].iter().map(|b| format!("{b:02x}")).collect();
    folder(dir).join(format!("{owner}-{short}.graph"))
}

/// Removes files of owners that do not exist, and unfinished ones.
pub fn clean(dir: &Path, known: &dyn Fn(&str) -> bool) {
    for f in fs::read_dir(folder(dir)).into_iter().flatten().flatten() {
        let name = f.file_name().to_string_lossy().into_owned();
        let owner = name.rsplit_once('-').map(|n| n.0);
        if !name.ends_with(".graph") || !owner.is_some_and(known) {
            let _ = fs::remove_file(f.path());
        }
    }
}

/// Removes the file of a graph that was given up.
pub fn remove(dir: &Path, owner: &str, name: &str) {
    let _ = fs::remove_file(file(dir, owner, name));
}

/// What is known about the vector of a slot.
#[derive(Clone, Copy, PartialEq)]
pub enum Sum {
    /// There is none, or no point.
    Absent,
    /// There is one, but it cannot be read.
    Unknown,
    Of(u32),
}

/// A checksum of a vector, to see whether it has changed.
pub fn checksum(v: &[f32]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    let mut raw = [0; 1024];
    for part in v.chunks(256) {
        for (to, x) in raw.as_chunks_mut::<4>().0.iter_mut().zip(part) {
            *to = x.to_le_bytes();
        }
        h.update(&raw[..part.len() * 4]);
    }
    h.finalize()
}

fn encode(nodes: &[Node]) -> Vec<u8> {
    let mut out = Vec::new();
    for n in nodes {
        out.extend_from_slice(&n.slot.to_le_bytes());
        let mut id = Vec::new();
        n.id.key(&mut id);
        out.push(id.len() as u8);
        out.extend_from_slice(&id);
        out.extend_from_slice(&n.sum.to_le_bytes());
        out.push(n.level as u8);
        out.push(n.links.len() as u8);
        for layer in &n.links {
            out.extend_from_slice(&(layer.len() as u16).to_le_bytes());
            layer.iter().for_each(|l| out.extend_from_slice(&l.to_le_bytes()));
        }
    }
    out
}

fn decode(mut b: &[u8]) -> Option<Vec<Node>> {
    fn take<const N: usize>(b: &mut &[u8]) -> Option<[u8; N]> {
        let (head, rest) = b.split_first_chunk::<N>()?;
        *b = rest;
        Some(*head)
    }
    let mut out = Vec::new();
    while !b.is_empty() {
        let slot = u32::from_le_bytes(take(&mut b)?);
        let [n] = take(&mut b)?;
        let (id, rest) = b.split_at_checked(n as usize)?;
        b = rest;
        let id = PointId::from_key(id)?;
        let sum = u32::from_le_bytes(take(&mut b)?);
        let [level, layers] = take(&mut b)?;
        let mut links = Vec::with_capacity(layers as usize);
        for _ in 0..layers {
            let n = u16::from_le_bytes(take(&mut b)?) as usize;
            let (raw, rest) = b.split_at_checked(n * 4)?;
            b = rest;
            links.push(raw.as_chunks::<4>().0.iter().map(|x| u32::from_le_bytes(*x)).collect());
        }
        out.push(Node { slot, id, sum, level: level as usize, links });
    }
    Some(out)
}

/// Writes the graph of one vector name. False if it became outdated meanwhile.
/// Only the thread that changes graphs may call this.
pub fn save(
    dir: &Path,
    owner: &str,
    inner: &RwLock<Inner>,
    name: &str,
    leads: &dyn Fn() -> bool,
) -> std::io::Result<bool> {
    let (head, generation, end) = {
        let inner = inner.read();
        let Some((head, end)) = inner.graph_head(name) else { return Ok(false) };
        (head, inner.generation, end)
    };
    let to = file(dir, owner, name);
    crate::fsio::make_folder(&folder(dir))?;
    let part = to.with_extension(format!("{}.partial", uuid::Uuid::new_v4()));
    let write = || -> std::io::Result<bool> {
        let mut out = BufWriter::with_capacity(1 << 20, fs::File::create(&part)?);
        let mut put = |kind: u64, payload: &[u8]| {
            let mut raw = Vec::with_capacity(payload.len() + frame::HEADER);
            frame::encode(&mut raw, kind, payload).map_err(|e| std::io::Error::other(e.to_string()))?;
            out.write_all(&raw)
        };
        put(HEAD, head.to_string().as_bytes())?;
        let mut count = 0u64;
        for from in (0..end).step_by(PART) {
            let nodes = {
                let inner = inner.read();
                if inner.generation != generation {
                    return Ok(false);
                }
                inner.graph_nodes(name, from..(from + PART).min(end))
            };
            count += nodes.len() as u64;
            put(NODES, &encode(&nodes))?;
        }
        put(END, &count.to_le_bytes())?;
        out.flush()?;
        out.get_ref().sync_all()?;
        if !leads() {
            return Ok(false);
        }
        fs::rename(&part, &to)?;
        Ok(true)
    };
    let done = write();
    if !matches!(done, Ok(true)) {
        let _ = fs::remove_file(&part);
    }
    done
}

#[cfg(test)]
thread_local! {
    /// What happens after a file was read for the first time.
    pub static BETWEEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

/// Reads the graph of one vector name and fits it to the present points. None if there is
/// none, if it cannot be read, or if too little of it is left to be of use.
pub(crate) fn load(dir: &Path, owner: &str, inner: &RwLock<Inner>, name: &str) -> Option<(Graph, u64)> {
    let (head, mut graph, generation, end) = {
        let inner = inner.read();
        (inner.graph_settings(name)?, inner.graph_empty(name)?, inner.generation, inner.slots())
    };
    // Read twice, so that the memory for all nodes is not needed next to the graph. It has to
    // be the same file: the leader can put a newer one in its place at any time.
    let file = fs::File::open(file(dir, owner, name)).ok()?;
    let read = |each: &mut dyn FnMut(Vec<Node>) -> Option<()>| -> Option<()> {
        (&file).rewind().ok()?;
        let mut f = BufReader::with_capacity(1 << 20, &file);
        let (kind, first) = frame::read(&mut f).ok()??;
        let found: Value = serde_json::from_slice(&first).ok()?;
        if kind != HEAD || head.as_object()?.iter().any(|(k, v)| found[k] != *v) {
            return None;
        }
        let mut count = 0u64;
        loop {
            match frame::read(&mut f).ok()?? {
                (NODES, raw) => {
                    let nodes = decode(&raw)?;
                    count += nodes.len() as u64;
                    each(nodes)?;
                }
                (END, raw) => return (raw == count.to_le_bytes()).then_some(()),
                _ => return None,
            }
        }
    };
    let mut old: Vec<(u32, PointId, u32)> = Vec::new();
    read(&mut |nodes| {
        old.extend(nodes.into_iter().map(|n| (n.slot, n.id, n.sum)));
        Some(())
    })?;
    #[cfg(test)]
    BETWEEN.take().into_iter().for_each(|f| f());
    // Checksums of the present vectors, a part at a time.
    let mut sums = Vec::with_capacity(end);
    for from in (0..end).step_by(PART) {
        let inner = inner.read();
        if inner.generation != generation {
            return None;
        }
        inner.graph_sums(name, from..(from + PART).min(end), &mut sums);
    }
    let largest = old.iter().map(|n| n.0).max()? as usize;
    // From the slots in the file to the present ones.
    let mut now = vec![u32::MAX; largest + 1];
    let mut there = vec![false; end];
    let mut usable = 0;
    {
        let inner = inner.read();
        for (slot, id, sum) in old {
            if let Some(new) = inner.slot(id).filter(|s| sums.get(*s as usize) == Some(&Sum::Of(sum))) {
                if std::mem::replace(&mut there[new as usize], true) {
                    return None;
                }
                now[slot as usize] = new;
                usable += 1;
            }
        }
    }
    let present = sums.iter().filter(|s| **s != Sum::Absent).count();
    if (usable as f64) < present as f64 * ENOUGH {
        return None;
    }
    graph.grow(end);
    let (mut open, mut restored) = (Vec::new(), 0);
    read(&mut |nodes| {
        let inner = inner.read();
        if inner.generation != generation {
            return None;
        }
        for n in nodes {
            let Some(slot) = now.get(n.slot as usize).copied().filter(|s| *s != u32::MAX) else { continue };
            // On a network file system, even an open file can have other contents now.
            if inner.id(slot) != n.id || sums[slot as usize] != Sum::Of(n.sum) {
                return None;
            }
            let had = n.links.first().map_or(0, Vec::len);
            let fit = |layer: Vec<u32>| {
                let links = layer.into_iter().filter_map(|l| now.get(l as usize).copied());
                links.filter(|l| *l != u32::MAX).collect::<Vec<u32>>()
            };
            let links: Vec<Vec<u32>> = n.links.into_iter().map(fit).collect();
            if Hnsw::is_weak(had, links.first().map_or(0, Vec::len)) {
                open.push((slot, false));
            }
            graph.restore(slot, n.level, links);
            restored += 1;
        }
        Some(())
    })?;
    if restored != usable || !graph.restored(&open.iter().map(|o| o.0).collect(), usable) {
        return None;
    }
    let missing = sums.iter().zip(&there).enumerate();
    let missing = missing.filter(|(_, (sum, there))| **sum != Sum::Absent && !**there);
    open.extend(missing.map(|(i, _)| (i as u32, true)));
    Some((Graph { slots: end, graph, open }, generation))
}

/// Settings that decide whether a graph can be used.
pub fn settings(size: usize, m: usize, ef: usize, distance: &str) -> Value {
    json!({"size": size, "m": m, "ef_construct": ef, "distance": distance})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_are_read_as_written() {
        let make = |i: u32| Node {
            slot: i,
            id: if i.is_multiple_of(2) {
                PointId::Num(i as u64)
            } else {
                PointId::Uuid(uuid::Uuid::from_u128(i as u128))
            },
            sum: checksum(&[i as f32; 300]),
            level: (i % 3) as usize,
            links: (0..=i % 3).map(|l| (0..i + l).collect()).collect(),
        };
        let nodes: Vec<Node> = (0..40).map(make).collect();
        let raw = encode(&nodes);
        let back = decode(&raw).unwrap();
        assert_eq!(encode(&back), raw);
        assert!((1..30).all(|cut| decode(&raw[..raw.len() - cut]).is_none_or(|n| n.len() < 40)));
        assert_ne!(checksum(&[1.0, 2.0]), checksum(&[2.0, 1.0]));
    }
}
