//! What is known about a running writer, for others to read: how far it is, whether it failed, and which logs are to be copied.
use super::*;

/// Logs that still have to be copied to the backup storage. They stay on disk until then.
#[derive(Clone)]
pub struct Trail {
    /// When this began, Unix time in ms.
    pub since: u64,
    /// Oldest first. The last one is being written.
    pub logs: Vec<Logged>,
}

#[derive(Clone)]
pub struct Logged {
    pub name: String,
    /// Length that has been acknowledged.
    pub end: u64,
    /// Nothing more is added.
    pub done: bool,
    /// It is not known when the part before this was written, only that it was before `since`.
    pub blind: u64,
    /// (Unix time in ms, length): the log had grown to this length when writes were acknowledged.
    pub marks: Vec<(u64, u64)>,
}

/// More times are not kept in memory.
pub(super) const TRAIL_MARKS: usize = 100_000;

impl Trail {
    /// How many times of writes are kept.
    pub fn marks(&self) -> usize {
        self.logs.iter().map(|l| l.marks.len()).sum()
    }

    /// Notes that the current log was acknowledged up to `end`. False if there are too many
    /// times to go on, which takes more than a day without a copy.
    pub(super) fn grow(&mut self, now: u64, end: u64) -> bool {
        let Some(log) = self.logs.last_mut() else { return true };
        log.end = end;
        match log.marks.last_mut() {
            Some(m) if m.0 == now => m.1 = end,
            _ => log.marks.push((now, end)),
        }
        if self.marks() <= TRAIL_MARKS {
            return true;
        }
        // The last one of each second also holds for the writes before it.
        for log in &mut self.logs {
            log.marks.dedup_by(|next, kept| {
                let same = next.0 / 1000 == kept.0 / 1000;
                if same {
                    *kept = *next;
                }
                same
            });
        }
        // With hardly any room gained, this would be done for every write.
        self.marks() <= TRAIL_MARKS / 10 * 9
    }
}

/// More finished logs are not held back for the backup storage.
pub(super) const TRAIL_LOGS: usize = 16;

/// What others may know about the writer.
pub struct Status {
    pub epoch: u64,
    pub(super) version: AtomicU64,
    /// When the writer failed.
    pub(super) failed: OnceLock<Instant>,
    pub(super) files: Mutex<Files>,
    /// The engine is about to end.
    pub(super) ending: AtomicBool,
    /// Somebody else keeps the changes until they are in a segment, so the log is not synced.
    pub(super) kept_elsewhere: AtomicBool,
    /// Readers of segments; see `Frozen`.
    pub(super) pins: AtomicU64,
    pub(super) at: Mutex<(String, u64)>,
    /// None unless logs are copied. Also None after they could not be held back any longer.
    pub(super) trail: Mutex<Option<Trail>>,
}

/// What a single instance knows about the files since its writer failed.
#[derive(Default)]
pub(super) struct Files {
    /// One is damaged, missing or cannot be read.
    pub(super) lost: bool,
    /// When a start would have found everything last.
    pub(super) whole: Option<Instant>,
}

impl Status {
    /// The number of the present manifest.
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// Whether nothing can be written any more.
    pub fn failed(&self) -> bool {
        self.failed.get().is_some()
    }

    /// How long ago the writer failed.
    pub fn failed_for(&self) -> Option<Duration> {
        self.failed.get().map(|f| f.elapsed())
    }

    /// Whether a start would not find everything that a single instance has in memory.
    pub fn found_damage(&self) -> bool {
        self.files.lock().unwrap().lost
    }

    /// Whether a start would find everything, as of a moment ago. Only known after a failure.
    pub fn can_start(&self) -> bool {
        self.files.lock().unwrap().whole.is_some_and(|at| at.elapsed() < 3 * AGAIN)
    }

    pub(super) fn saw(&self, found: &Result<()>) {
        let mut files = self.files.lock().unwrap();
        if let (Err(e), false) = (found, files.lost) {
            eprintln!("{e}. {AFTER_DAMAGE}");
        }
        *files = Files { lost: found.is_err(), whole: found.is_ok().then(Instant::now) };
    }

    /// Log and length after the last write.
    pub fn at(&self) -> (String, u64) {
        self.at.lock().unwrap().clone()
    }

    /// The logs to copy, and a moment at which nothing else had been acknowledged by
    /// this leader.
    pub fn trail(&self) -> Option<(Trail, u64)> {
        let trail = self.trail.lock().unwrap();
        // Writes that are acknowledged within this millisecond come later.
        Some((trail.clone()?, now_ms() - 1))
    }

    /// Number of logs in the trail, and of the times that are kept for them.
    pub fn waiting(&self) -> Option<(usize, usize)> {
        let trail = self.trail.lock().unwrap();
        trail.as_ref().map(|t| (t.logs.len(), t.marks()))
    }

    /// The logs before `name` and this one up to `to` are no longer needed.
    pub fn copied(&self, name: &str, to: u64) {
        if let Some(t) = self.trail.lock().unwrap().as_mut() {
            if let Some(at) = t.logs.iter().position(|l| l.name == name) {
                t.logs.drain(..at);
                t.logs[0].marks.retain(|m| m.1 > to);
            }
        }
    }
}

/// Fails if a start would not find what this process has: a manifest that is not older, and all
/// files that it names. With `whole`, they are read to the end as well, like at a start.
pub(super) fn find_files(dir: &Path, version: u64, whole: bool) -> Result<()> {
    let latest = read_manifest(dir, None)?.filter(|m| m.version >= version);
    let m = latest.ok_or_else(|| Error::Io("the manifest is missing".into()))?;
    for name in m.segments.iter().chain(&m.log) {
        File::open(dir.join(name)).map_err(|e| unread(name, e))?;
    }
    if whole {
        if let Some(log) = &m.log {
            frame::read_log(&fsio::read_fresh(&dir.join(log)).map_err(|e| unread(log, e))?, log)?;
        }
        merged(dir, &m.segments, &Delta::new(), &mut |_, _| Ok(()))?;
        memory::give_back();
    }
    Ok(())
}

pub(super) fn unread(name: &str, e: io::Error) -> Error {
    Error::Io(format!("{name}: {e}"))
}

/// Looks again and again whether a start would find everything, after the writer of a single
/// instance has failed. Until it would, this process may have the last complete copy. All files
/// are read once. The storage can hang, so nobody waits for this.
pub(super) fn watch_files(dir: &Path, status: &Arc<Status>) {
    let (dir, version, status) = (dir.to_path_buf(), status.version(), Arc::downgrade(status));
    let work = move || {
        let mut read = false;
        loop {
            let began = Instant::now();
            let found = find_files(&dir, version, !read);
            let Some(status) = status.upgrade() else { return };
            status.saw(&found);
            drop(status);
            let pause = match found {
                Ok(()) => AGAIN,
                // That does not get better.
                Err(Error::Corrupt(_)) => return,
                Err(_) => AGAIN.max(5 * began.elapsed()),
            };
            read |= found.is_ok();
            std::thread::sleep(pause);
        }
    };
    // Without the thread nothing asks for a restart.
    let _ = std::thread::Builder::new().name("files".into()).spawn(work);
}
