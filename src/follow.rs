//! A standby reads the leader's log from the shared directory and can take over.
//!
//! The leader writes the file `LEADER` twice a second. It is only a hint: who
//! may write is decided by the manifest and `OWNER`, so a standby that takes
//! over too early stops the old leader but loses nothing.
use crate::engine::{
    merged, read_manifest, remember, Delta, Engine, Error, Manifest, Op, Options, Result, Writer,
};
use crate::frame;
use crate::fsio;
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};

const SIZE: usize = 1024;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Beat {
    /// Manifest version at which this leader took over.
    pub epoch: u64,
    /// Newest manifest version.
    pub version: u64,
    pub count: u64,
    /// Where standbys send writes.
    pub address: String,
    /// The leader has stopped on purpose; no need to wait.
    pub released: bool,
}

impl Beat {
    pub fn write(&self, dir: &Path) -> Result<()> {
        let mut text = serde_json::to_vec(self).map_err(|e| Error::Io(e.to_string()))?;
        if text.len() > SIZE {
            return Err(Error::TooLarge);
        }
        text.resize(SIZE, b' ');
        let mut f = OpenOptions::new().write(true).create(true).truncate(false).open(dir.join("LEADER"))?;
        f.write_all(&text)?;
        f.sync_data()?;
        Ok(())
    }

    /// None while there is no complete beat.
    pub fn read(dir: &Path) -> Option<Beat> {
        serde_json::from_slice(&fsio::read_fresh(&dir.join("LEADER")).ok()?).ok()
    }
}

pub struct Follower {
    dir: PathBuf,
    manifest: Manifest,
    /// Log being read, and how far.
    log: String,
    offset: u64,
    /// Changes in this log, needed to take over.
    delta: Delta,
}

impl Follower {
    /// Hands the current contents to `visit`. The leader may remove files while
    /// they are read; then this fails and has to be started again from nothing.
    pub fn open(dir: &Path, visit: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<()>) -> Result<Follower> {
        let missing = || Error::Io("no leader has used this directory".into());
        let manifest = read_manifest(dir, None)?.ok_or_else(missing)?;
        let log = manifest.log.clone().ok_or_else(missing)?;
        let mut f = Follower { dir: dir.to_path_buf(), manifest, log, offset: 0, delta: Delta::new() };
        f.read(None)?;
        merged(dir, &f.manifest.segments, &f.delta, &mut |k, v| match v {
            Some(v) => visit(k, v),
            None => Ok(()),
        })?;
        Ok(f)
    }

    /// Complete batches after the current position, up to `end`.
    fn read(&mut self, end: Option<u64>) -> Result<Vec<Vec<Op>>> {
        let buf = fsio::read_from(&self.dir.join(&self.log), self.offset)?;
        let mut batches = Vec::new();
        let mut at = 0;
        while end.is_none_or(|e| self.offset + (at as u64) < e) {
            // An incomplete batch is still being written.
            let Some((_, payload, next)) = frame::decode(&buf, at) else { break };
            let ops = frame::decode_ops(payload).ok_or_else(|| Error::Corrupt(self.log.clone()))?;
            ops.iter().for_each(|op| remember(&mut self.delta, op));
            batches.push(ops);
            at = next;
        }
        self.offset += at as u64;
        Ok(batches)
    }

    /// New changes in order. `version` is the newest manifest known from a beat.
    /// `Error::Behind` means that the contents have to be loaded again.
    pub fn poll(&mut self, version: u64) -> Result<Vec<Vec<Op>>> {
        if version > self.manifest.version {
            let next = read_manifest(&self.dir, Some(version))?.ok_or(Error::Behind)?;
            return self.advance(next);
        }
        self.read(None)
    }

    /// Reads finished logs to their recorded end, then the current one.
    fn advance(&mut self, next: Manifest) -> Result<Vec<Vec<Op>>> {
        let mut out = Vec::new();
        if next.log.as_ref() != Some(&self.log) {
            let at = next.before.iter().position(|(name, _)| *name == self.log).ok_or(Error::Behind)?;
            for (name, end) in &next.before[at..] {
                if *name != self.log {
                    self.log = name.clone();
                    self.offset = 0;
                }
                out.extend(self.read(Some(*end))?);
                // More was read than the next leader accepted: written by one
                // that had already been replaced.
                if self.offset != *end {
                    return Err(Error::Behind);
                }
            }
            self.log = next.log.clone().ok_or(Error::Behind)?;
            self.offset = 0;
            self.delta.clear();
        }
        self.manifest = next;
        out.extend(self.read(None)?);
        Ok(out)
    }

    /// Becomes the leader. Returns the changes that were not read before.
    /// After `Error::Behind` the directory has to be opened normally.
    pub fn take_over(mut self, options: Options) -> Result<(Engine, Vec<Vec<Op>>)> {
        let (claimed, token) = Writer::claim(&self.dir)?;
        // From here on the previous leader cannot acknowledge anything.
        let rest = self.advance(claimed)?;
        let writer = Writer::begin(&self.dir, options, self.manifest, token, self.delta, self.offset)?;
        Ok((Engine::start(writer, None)?, rest))
    }
}
