//! Segments: sorted files with entries that do not change any more.
use super::*;

/// A segment that comes from another member, in the directory where it is needed. It is removed
/// unless it is adopted.
pub struct Incoming {
    pub(super) out: Option<SegmentWriter>,
    pub(super) path: PathBuf,
    pub(super) name: String,
}

impl Incoming {
    /// A new file for the contents of another member.
    pub(crate) fn new(dir: &Path, epoch: u64) -> Result<Incoming> {
        // Named like others of this owner, so that the next one removes what a crash left behind.
        let name = format!("seg-{epoch:020}-in-{}", new_token()?);
        let out = Some(SegmentWriter::create(dir, &name)?);
        Ok(Incoming { out, path: dir.join(&name), name })
    }

    /// Keys must come in ascending order.
    pub(crate) fn add(&mut self, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
        self.out.as_mut().ok_or_else(gone)?.add(k, Some(v))
    }

    /// Syncs the file. Nothing can be added after that.
    pub(crate) fn finish(&mut self) -> Result<()> {
        self.out.take().ok_or_else(gone)?.finish()
    }

    /// Puts the complete contents in the place of those of the engine.
    pub(crate) fn hand_to(mut self, engine: &Engine) -> Result<()> {
        if self.out.is_some() {
            return Err(Error::Io("the contents are not complete".into()));
        }
        engine.adopt(std::mem::take(&mut self.name))
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        if !self.name.is_empty() {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) struct SegmentWriter {
    pub(super) out: io::BufWriter<File>,
    pub(super) chunk: Vec<Op>,
    pub(super) size: usize,
    pub(super) frames: u64,
}

impl SegmentWriter {
    pub(super) fn create(dir: &Path, name: &str) -> Result<SegmentWriter> {
        let out = io::BufWriter::with_capacity(1 << 20, fsio::create_new(&dir.join(name))?);
        Ok(SegmentWriter { out, chunk: Vec::new(), size: 0, frames: 0 })
    }

    /// Keys must be added in ascending order.
    pub(super) fn add(&mut self, k: Vec<u8>, v: Option<Vec<u8>>) -> Result<()> {
        self.chunk.push(match v {
            Some(v) => Op::Put(k, v),
            None => Op::Delete(k),
        });
        self.size += ops_size(&self.chunk[self.chunk.len() - 1..]);
        if self.size > 1 << 20 || self.chunk.len() == 256 {
            self.frame()
        } else {
            Ok(())
        }
    }

    pub(super) fn frame(&mut self) -> Result<()> {
        if !self.chunk.is_empty() {
            let mut buf = Vec::new();
            frame::encode(&mut buf, 0, &frame::encode_ops(&self.chunk)?)?;
            self.out.write_all(&buf)?;
            self.frames += 1;
            self.chunk.clear();
            self.size = 0;
        }
        Ok(())
    }

    /// The footer proves that the segment is complete.
    pub(super) fn finish(mut self) -> Result<()> {
        self.frame()?;
        crash_point("segment-half-written");
        let mut footer = Vec::new();
        frame::encode(&mut footer, self.frames, b"end")?;
        self.out.write_all(&footer)?;
        self.out.into_inner().map_err(|e| Error::Io(e.to_string()))?.sync_all()?;
        Ok(())
    }
}

/// Writes a segment from older ones and changes to them. Deletions are kept.
pub(crate) fn write_segment(dir: &Path, name: &str, older: &[String], delta: &Delta) -> Result<()> {
    let mut out = SegmentWriter::create(dir, name)?;
    merged(dir, older, delta, &mut |k, v| out.add(k, v))?;
    out.finish()
}

/// Reads a segment frame by frame.
pub(super) struct SegmentReader {
    pub(super) name: String,
    pub(super) file: io::BufReader<File>,
    pub(super) left: u64,
    pub(super) ops: std::vec::IntoIter<Op>,
    pub(super) frames: u64,
    pub(super) done: bool,
}

impl SegmentReader {
    /// `many` are read at the same time.
    pub(super) fn open(dir: &Path, name: &str, many: usize) -> Result<SegmentReader> {
        let file = File::open(dir.join(name)).map_err(|e| unread(name, e))?;
        let left = file.metadata()?.len();
        let ahead = if memory::pressed() || many > 12 { 128 << 10 } else { 1 << 20 };
        let file = io::BufReader::with_capacity(ahead, file);
        Ok(SegmentReader {
            name: name.into(),
            file,
            left,
            ops: Vec::new().into_iter(),
            frames: 0,
            done: false,
        })
    }

    pub(super) fn next(&mut self) -> Result<Option<Op>> {
        loop {
            if let Some(op) = self.ops.next() {
                return Ok(Some(op));
            }
            if self.done {
                return Ok(None);
            }
            let damaged = || Error::Corrupt(self.name.clone());
            let mut buf = vec![0; frame::HEADER];
            let rest = self.left.checked_sub(buf.len() as u64).ok_or_else(damaged)?;
            io::Read::read_exact(&mut self.file, &mut buf).map_err(|e| unread(&self.name, e))?;
            let len = frame::payload_len(&buf).filter(|n| *n as u64 <= rest).ok_or_else(damaged)?;
            buf.resize(frame::HEADER + len, 0);
            io::Read::read_exact(&mut self.file, &mut buf[frame::HEADER..])
                .map_err(|e| unread(&self.name, e))?;
            let (count, payload, _) = frame::decode(&buf, 0).ok_or_else(damaged)?;
            self.left = rest - len as u64;
            if self.left == 0 {
                if payload != b"end" || count != self.frames {
                    return Err(damaged());
                }
                self.done = true;
            } else {
                self.ops = frame::decode_ops(payload).ok_or_else(damaged)?.into_iter();
                self.frames += 1;
            }
        }
    }
}

/// Joins segments (oldest first) and the pending changes in key order. The
/// newest entry of a key wins; deletions are passed on as None.
pub(crate) fn merged(
    dir: &Path,
    segments: &[String],
    delta: &Delta,
    out: &mut dyn FnMut(Vec<u8>, Option<Vec<u8>>) -> Result<()>,
) -> Result<()> {
    let split = |op: Op| match op {
        Op::Put(k, v) => (k, Some(v)),
        Op::Delete(k) => (k, None),
    };
    let open = |n: &String| SegmentReader::open(dir, n, segments.len());
    let mut readers = segments.iter().map(open).collect::<Result<Vec<_>>>()?;
    let mut heads = readers.iter_mut().map(|r| Ok(r.next()?.map(split))).collect::<Result<Vec<_>>>()?;
    let mut pending = delta.iter().peekable();
    loop {
        let oldest = heads.iter().flatten().map(|h| &h.0);
        let Some(key) = oldest.chain(pending.peek().map(|p| p.0)).min().cloned() else {
            return Ok(());
        };
        let mut value = None;
        for (head, reader) in heads.iter_mut().zip(&mut readers) {
            if head.as_ref().is_some_and(|h| h.0 == key) {
                value = head.take().and_then(|h| h.1);
                *head = reader.next()?.map(split);
            }
        }
        if let Some((_, v)) = pending.next_if(|p| *p.0 == key) {
            value = v.clone();
        }
        out(key, value)?;
    }
}

pub(super) fn apply(map: &mut Map, ops: Vec<Op>) {
    for op in ops {
        match op {
            Op::Put(k, v) => map.insert(k, v),
            Op::Delete(k) => map.remove(&k),
        };
    }
}

/// Adds a change to those that are not in a segment.
pub(crate) fn remember(delta: &mut Delta, op: &Op) {
    match op {
        Op::Put(k, v) => delta.insert(k.clone(), Some(v.clone())),
        Op::Delete(k) => delta.insert(k.clone(), None),
    };
}
