//! A standby reads the leader's log from the shared directory and can take over.
//!
//! The leader writes the file `LEADER` twice a second. It is only a hint: who
//! may write is decided by the manifest and `OWNER`, so a standby that takes
//! over too early stops the old leader but loses nothing.
use crate::engine::{
    commit, merged, new_token, read_manifest, remember, write_owner, Delta, Engine, Error, Manifest, Op,
    Options, Result, Status, Writer,
};
use crate::frame;
use crate::fsio::{self, crash_point};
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
    /// Where standbys send writes, REST and gRPC.
    pub address: String,
    pub grpc: String,
    /// SHA-256 of the leader's certificate, empty without TLS.
    pub fingerprint: String,
    /// The leader has stopped on purpose; no need to wait.
    pub released: bool,
}

impl Beat {
    /// Writes the sign of life of the leader.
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
        serde_json::from_slice(&fsio::read_small(&dir.join("LEADER")).ok()?).ok()
    }
}

pub enum Takeover {
    /// The new writer, and changes that were not read before.
    Done(Engine, Vec<Vec<Op>>),
    /// Another standby was faster.
    Lost,
}

pub struct Follower {
    dir: PathBuf,
    manifest: Manifest,
    /// Log being read, and how far.
    log: String,
    offset: u64,
    /// Changes in this log, needed to take over.
    delta: Delta,
    /// The manifest of another standby that was faster. It counts like one from a beat, because that
    /// standby may have ended before its first one.
    found: u64,
}

impl Follower {
    /// Hands the current contents to `visit`. The leader may remove files while
    /// they are read; then this fails and has to be started again from nothing.
    pub fn open(dir: &Path, visit: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<()>) -> Result<Follower> {
        let missing = || Error::Io("no leader has used this directory".into());
        let manifest = read_manifest(dir, None)?.ok_or_else(missing)?;
        let log = manifest.log.clone().ok_or_else(missing)?;
        let mut f =
            Follower { dir: dir.to_path_buf(), manifest, log, offset: 0, delta: Delta::new(), found: 0 };
        f.read(None)?;
        merged(dir, &f.manifest.segments, &f.delta, &mut |k, v| match v {
            Some(v) => visit(k, v),
            None => Ok(()),
        })?;
        Ok(f)
    }

    /// True once a leader has finished starting in this directory.
    pub fn exists(dir: &Path) -> Result<bool> {
        Ok(read_manifest(dir, None)?.is_some_and(|m| m.log.is_some()))
    }

    /// Goes on at a place in the log that is known already.
    pub(crate) fn resume(
        dir: PathBuf,
        manifest: Manifest,
        log: String,
        offset: u64,
        delta: Delta,
    ) -> Follower {
        Follower { dir, manifest, log, offset, delta, found: 0 }
    }

    /// Follows an engine of this process from its present end on. Nothing may be written until
    /// this returns.
    pub(crate) fn beside(dir: &Path, status: &Status) -> Result<Follower> {
        let (log, offset) = status.at();
        let manifest = read_manifest(dir, Some(status.version()))?.ok_or(Error::Behind)?;
        if manifest.log.as_ref() != Some(&log) {
            return Err(Error::Behind);
        }
        Ok(Follower { dir: dir.to_path_buf(), manifest, log, offset, delta: Delta::new(), found: 0 })
    }

    /// Newest manifest that was read.
    pub fn version(&self) -> u64 {
        self.manifest.version
    }

    /// The log and the place in it up to which it has read.
    pub fn position(&self) -> (String, u64) {
        (self.log.clone(), self.offset)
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
            if !ops.is_empty() {
                batches.push(ops);
            }
            at = next;
        }
        self.offset += at as u64;
        Ok(batches)
    }

    /// New changes in order. `version` is the newest manifest known from a beat.
    /// `Error::Behind` means that the contents have to be loaded again.
    pub fn poll(&mut self, version: u64) -> Result<Vec<Vec<Op>>> {
        let version = version.max(self.found);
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

    /// Tries to become the leader. After an error the data has to be loaded again.
    pub fn take_over(&mut self) -> Result<Takeover> {
        let token = new_token()?;
        let mut seen = Vec::new();
        let claimed = loop {
            let claimed = self.manifest.claimed_by(&token);
            if commit(&self.dir, &claimed)? {
                break claimed;
            }
            // This version exists. The old leader may have started a new log
            // without telling; anybody else is a new leader.
            let next = self.next_manifest()?;
            if next.epoch != self.manifest.epoch {
                self.found = next.version;
                return if seen.is_empty() { Ok(Takeover::Lost) } else { Err(Error::Behind) };
            }
            seen.extend(self.advance(next)?);
        };
        crash_point("claimed");
        write_owner(&self.dir, &token)?;
        crash_point("owner-written");
        // From here on the previous leader cannot acknowledge anything.
        seen.extend(self.advance(claimed)?);
        let delta = std::mem::take(&mut self.delta);
        let writer =
            Writer::begin(&self.dir, Options::default(), self.manifest.clone(), token, delta, self.offset)?;
        Ok(Takeover::Done(Engine::start(writer, None)?, seen))
    }

    /// The client of the file system may need a moment to see a new file.
    fn next_manifest(&self) -> Result<Manifest> {
        for _ in 0..200 {
            match read_manifest(&self.dir, Some(self.manifest.version + 1)) {
                Ok(Some(m)) => return Ok(m),
                Err(e @ (Error::Corrupt(_) | Error::Newer(_))) => return Err(e),
                _ => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
        Err(Error::Behind)
    }
}
