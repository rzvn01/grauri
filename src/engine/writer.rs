//! The thread that writes: the log, syncing it, and turning finished logs into segments.
use super::*;

/// Smallest log that is written as a segment when memory is short.
pub(super) const EARLY: u64 = 8 << 20;

/// Finished logs that stay available for standbys.
pub(super) const KEEP_LOGS: usize = 3;

pub struct Writer {
    pub(super) dir: PathBuf,
    pub(super) options: Options,
    pub(super) manifest: Manifest,
    pub(super) log: File,
    pub(super) log_len: u64,
    /// As much of the log is on the disk for certain.
    pub(super) synced: u64,
    /// Number that belongs to this log, see `frame`.
    pub(super) seed: u64,
    pub(super) delta: Delta,
    pub(super) next_file: u64,
    pub(super) failed: Option<Error>,
    pub(super) status: Arc<Status>,
    /// Files to remove once nobody reads them.
    pub(super) unused: Vec<String>,
    pub(super) merge: Option<Merge>,
    /// The segments have changed, or a merge was not possible: look again at this time.
    pub(super) look: Option<Instant>,
}

/// Segments that are being joined into a new one while writes go on. Segments never change, so
/// that needs no lock. The writer replaces them when the new one is complete.
pub(super) struct Merge {
    pub(super) name: String,
    pub(super) from: Vec<String>,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) thread: JoinHandle<Result<()>>,
}

/// Without a limit, writes that are quicker than the merges could pile up segments.
pub(super) const MOST_SEGMENTS: usize = 32;

impl Writer {
    pub(super) fn open(
        dir: &Path,
        options: Options,
        visit: &mut dyn FnMut(Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<Writer> {
        let (claimed, token) = Writer::claim(dir, options.only_new)?;

        // The previous owner can no longer acknowledge anything, so the log is final.
        let mut delta = Delta::new();
        let mut end = 0;
        if let Some(name) = &claimed.log {
            let (batches, valid) = frame::read_log(&fsio::read_fresh(&dir.join(name))?, name)?;
            end = valid;
            for ops in batches {
                for op in &ops {
                    remember(&mut delta, op);
                }
            }
        }
        merged(dir, &claimed.segments, &delta, &mut |k, v| match v {
            Some(v) => visit(k, v),
            None => Ok(()),
        })?;
        Writer::begin(dir, options, claimed, token, delta, end)
    }

    /// Makes this process the only one that can have writes acknowledged.
    /// With `only_new`, a directory that somebody has used is left alone.
    pub(crate) fn claim(dir: &Path, only_new: bool) -> Result<(Manifest, String)> {
        fs::create_dir_all(dir)?;
        let token = new_token()?;
        let claimed = claim(dir, &token, only_new)?;
        crash_point("claimed");
        write_owner(dir, &token)?;
        crash_point("owner-written");
        Ok((claimed, token))
    }

    /// Starts a log of its own. `delta` holds the changes of the last log, which
    /// is valid up to `end`.
    pub(crate) fn begin(
        dir: &Path,
        options: Options,
        claimed: Manifest,
        token: String,
        delta: Delta,
        end: u64,
    ) -> Result<Writer> {
        debug_assert_eq!(claimed.token, token);
        let first_log = format!("log-{:020}-{:010}", claimed.epoch, 0);
        let (log, log_len, seed) = new_log(&dir.join(&first_log))?;
        let status = Arc::new(Status {
            epoch: claimed.epoch,
            version: AtomicU64::new(claimed.version),
            failed: OnceLock::new(),
            files: Mutex::default(),
            ending: AtomicBool::new(false),
            kept_elsewhere: AtomicBool::new(false),
            pins: AtomicU64::new(0),
            at: Mutex::new((first_log.clone(), 0)),
            trail: Mutex::new(None),
        });
        let mut w = Writer {
            status,
            unused: Vec::new(),
            dir: dir.to_path_buf(),
            options,
            manifest: claimed,
            log,
            log_len,
            synced: 0,
            seed,
            delta,
            next_file: 1,
            failed: None,
            merge: None,
            look: Some(Instant::now()),
        };
        // Serving starts only if this second commit wins as well.
        w.rotate(first_log, end, false)?;
        w.remove_leftovers();
        Ok(w)
    }

    pub(super) fn run(mut self, rx: Receiver<Msg>, state: Arc<RwLock<Option<Map>>>) -> Writer {
        let mut held = None;
        while let Some(msg) = held.take().or_else(|| self.wait(&rx)) {
            let (first, done) = match msg {
                Msg::Freeze(done) => {
                    self.status.pins.fetch_add(1, Ordering::SeqCst);
                    let status = self.status.clone();
                    let mut frozen =
                        Frozen { segments: Vec::new(), log: Default::default(), time: 0, status };
                    let r = self.guarded(Self::flush);
                    frozen.segments = self.manifest.segments.clone();
                    frozen.log = (self.manifest.log.clone().unwrap_or_default(), self.log_len);
                    frozen.time = now_ms();
                    let _ = done.send(r.map(|()| frozen));
                    continue;
                }
                Msg::Record(done) => {
                    self.record();
                    let _ = done.send(Ok(()));
                    continue;
                }
                Msg::Flush(done) => {
                    let r = self.guarded(Self::flush);
                    memory::give_back();
                    let _ = done.send(r);
                    continue;
                }
                Msg::Tidy(done) => {
                    let r = self.guarded(Self::tidy);
                    let _ = done.send(r);
                    continue;
                }
                Msg::Adopt(name, done) => {
                    let r = self.guarded(|w| w.adopt(name));
                    let _ = done.send(r);
                    continue;
                }
                Msg::Write(ops, done) => (ops, done),
            };
            let mut size = ops_size(&first);
            let mut group = vec![(first, done)];
            while size < self.options.group_bytes {
                match rx.try_recv() {
                    Ok(Msg::Write(ops, done)) => {
                        size += ops_size(&ops);
                        group.push((ops, done));
                    }
                    Ok(other) => {
                        held = Some(other);
                        break;
                    }
                    Err(_) => break,
                }
            }
            let result = self.guarded(|w| w.append(&group));
            let ok = result.is_ok();
            let mut waiting = Vec::with_capacity(group.len());
            {
                let mut map = state.write().unwrap();
                for (ops, done) in group {
                    if ok {
                        for op in &ops {
                            remember(&mut self.delta, op);
                        }
                        if let Some(map) = map.as_mut() {
                            apply(map, ops);
                        }
                    }
                    waiting.push(done);
                }
            }
            for done in waiting {
                let _ = done.send(result.clone());
            }
            let full = self.log_len >= self.options.flush_bytes;
            // Pending changes are in memory. If that is short, they are written earlier.
            if ok && (full || self.log_len >= self.options.flush_bytes.min(EARLY) && memory::pressed()) {
                // These writes are already durable; a failure stops later ones.
                let _ = self.guarded(Self::flush);
                memory::give_back();
            }
        }
        self.end_merge(false);
        self
    }

    /// The next message. Takes care of merges meanwhile.
    pub(super) fn wait(&mut self, rx: &Receiver<Msg>) -> Option<Msg> {
        loop {
            self.care();
            let busy = self.merge.is_some() || self.look.is_some();
            if !busy && self.unused.is_empty() {
                return rx.recv().ok();
            }
            match rx.recv_timeout(Duration::from_millis(if busy { 50 } else { 500 })) {
                Ok(msg) => return Some(msg),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return None,
            }
        }
    }

    /// Publishes a merge that is complete, and starts the next one.
    pub(super) fn care(&mut self) {
        if self.failed.is_some() {
            self.end_merge(false);
            self.look = None;
            self.unused.clear();
            return;
        }
        self.clear(&self.held_logs());
        if let Some(m) = self.merge.take_if(|m| m.thread.is_finished()) {
            let done = m.thread.join().unwrap_or_else(|_| Err(Error::Io("the merge ended early".into())));
            match done {
                Ok(()) => drop(self.guarded(|w| w.replace(m.from, m.name))),
                // Damage has to be known as soon as possible, so it stops the writes.
                Err(e @ Error::Corrupt(_)) => drop(self.guarded(|_| Err(e))),
                Err(e) => {
                    if self.guarded(|w| w.check_owner()).is_ok() {
                        eprintln!("merging files: {e}; trying again later");
                    }
                    self.look = Some(Instant::now() + AGAIN);
                }
            }
        }
        if self.failed.is_none() && self.merge.is_none() && self.look.is_some_and(|at| at <= Instant::now()) {
            self.look = match self.begin_merge() {
                Ok(true) => None,
                // There is no room.
                Ok(false) => Some(Instant::now() + AGAIN),
                Err(e) => {
                    eprintln!("merging files: {e}; trying again later");
                    Some(Instant::now() + AGAIN)
                }
            };
        }
    }

    /// Starts to join the newest segments if there are many of similar size. False if that has
    /// to wait.
    pub(super) fn begin_merge(&mut self) -> Result<bool> {
        let all = &self.manifest.segments;
        let mut sizes = Vec::new();
        for name in all {
            sizes.push(fs::metadata(self.dir.join(name)).map_err(|e| unread(name, e))?.len());
        }
        // Old and new files exist side by side until the end, and writes go on meanwhile. With
        // less than twice the reserve, logs are no longer held for the backup storage.
        let (free, total) = fsio::room(&self.dir)?;
        let reserve = fsio::reserve(total) * if self.status.waiting().is_some() { 2 } else { 1 };
        let spare = free.saturating_sub(reserve + 2 * self.options.flush_bytes);
        let from = match merge_from(&sizes, self.options.max_segments) {
            _ if is_last_chance(&sizes, spare, self.options.flush_bytes) => 0,
            // A few of them are better than none.
            Some(from) => match (from..sizes.len() - 1).find(|from| cost(&sizes[*from..]) <= spare) {
                Some(from) => from,
                None => return Ok(false),
            },
            None => return Ok(true),
        };
        let from_start = from == 0;
        let from = all[from..].to_vec();
        let name = self.new_name("seg");
        let stop = Arc::new(AtomicBool::new(false));
        let (dir, to, parts, halt) = (self.dir.clone(), name.clone(), from.clone(), stop.clone());
        let work = move || {
            #[cfg(test)]
            tests::pause(&halt);
            let file = dir.join(&to);
            let (mut out, mut written) = (SegmentWriter::create(&dir, &to)?, 0);
            let done = merged(&dir, &parts, &Delta::new(), &mut |k, v| {
                if halt.load(Ordering::Relaxed) {
                    return Err(Error::Stopped("the merge is not needed".into()));
                }
                written += v.as_ref().map_or(0, |v| k.len() + v.len()) as u64;
                if written >= 8 << 20 {
                    written = 0;
                    let (free, total) = fsio::room(&dir)?;
                    // Writes need what is left more than this does.
                    if free < fsio::reserve(total) / 2 {
                        return Err(Error::Io("there is too little room".into()));
                    }
                }
                match v {
                    // Deletions matter only while an older segment can hold the key.
                    None if from_start => Ok(()),
                    v => out.add(k, v),
                }
            });
            let done = done.and_then(|()| out.finish());
            if done.is_err() || halt.load(Ordering::Relaxed) {
                // No manifest will name it.
                let _ = fs::remove_file(file);
            }
            done
        };
        let thread = std::thread::Builder::new().name("merge".into()).spawn(work)?;
        self.merge = Some(Merge { name, from, stop, thread });
        Ok(true)
    }

    /// Publishes a manifest with `name` in place of the segments that it was made from.
    pub(super) fn replace(&mut self, from: Vec<String>, name: String) -> Result<()> {
        let mut next = self.manifest.clone();
        let at = next.segments.windows(from.len()).position(|w| *w == from[..]);
        let at = at.ok_or_else(|| Error::Io("the merged files are not in use".into()))?;
        next.segments.splice(at..at + from.len(), [name]);
        fsio::sync_dir(&self.dir)?;
        crash_point("merged-before-commit");
        self.publish(next, from, false)
    }

    /// Gives up a merge. It may still be syncing its file, which nobody has to wait for unless
    /// the room is needed.
    pub(super) fn end_merge(&mut self, wait: bool) {
        if let Some(m) = self.merge.take() {
            m.stop.store(true, Ordering::Relaxed);
            if wait {
                let _ = m.thread.join();
                // It may have been complete already. No manifest names it.
                let _ = fs::remove_file(self.dir.join(&m.name));
            }
            self.look = Some(Instant::now());
        }
    }

    /// After any failure the state of the file is unknown, so nothing more is
    /// written until the directory is reopened and recovered.
    pub(super) fn guarded(&mut self, f: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        if let Some(e) = &self.failed {
            return Err(match e {
                Error::Fenced => Error::Fenced,
                other => Error::Stopped(other.to_string()),
            });
        }
        let mut r = f(self);
        // A new owner removes the old files, which can surface here as a stale
        // file handle. Report the reason instead of the symptom.
        let missing = self.options.alone && matches!(r, Err(Error::Corrupt(_)));
        if (missing || matches!(r, Err(Error::Io(_)))) && matches!(self.check_owner(), Err(Error::Fenced)) {
            r = Err(Error::Fenced);
        }
        if let Err(e) = &r {
            // The writes only learn that they failed, and with standbys not even that.
            if !matches!(e, Error::Fenced) {
                eprintln!("writing has ended: {e}");
            }
            self.failed = Some(e.clone());
            let _ = self.status.failed.set(Instant::now());
            if self.options.alone && !matches!(e, Error::Fenced) {
                // The first answer already says what helps.
                let found = match e {
                    Error::Corrupt(_) => Err(e.clone()),
                    _ => find_files(&self.dir, self.manifest.version, false),
                };
                if found.is_err() {
                    self.status.saw(&found);
                }
                watch_files(&self.dir, &self.status);
            }
        }
        r
    }

    pub(super) fn append(&mut self, group: &[(Vec<Op>, Sender<Result<()>>)]) -> Result<()> {
        let mut buf = Vec::new();
        for (ops, _) in group {
            frame::encode(&mut buf, self.synced ^ self.seed, &frame::encode_ops(ops)?)?;
        }
        let half = buf.len() / 2;
        self.log.write_all(&buf[..half])?;
        crash_point("log-half-written");
        self.log.write_all(&buf[half..])?;
        crash_point("log-before-sync");
        #[cfg(test)]
        fsio::tests::before_sync(&self.dir)?;
        if !self.status.kept_elsewhere.load(Ordering::SeqCst) {
            fsio::sync_log(&self.log)?;
            self.synced = self.log_len + buf.len() as u64;
        }
        crash_point("log-after-sync");
        self.check_owner()?;
        self.log_len += buf.len() as u64;
        self.status.at.lock().unwrap().1 = self.log_len;
        let mut trail = self.status.trail.lock().unwrap();
        // The time is taken before anybody gets the answer.
        if trail.as_mut().is_some_and(|t| !t.grow(now_ms(), self.log_len)) {
            *trail = None;
        }
        Ok(())
    }

    pub(super) fn record(&mut self) {
        let old = |(name, end): &(String, u64)| Logged {
            name: name.clone(),
            end: *end,
            done: true,
            blind: *end,
            marks: Vec::new(),
        };
        let mut logs: Vec<Logged> = self.manifest.before.iter().map(old).collect();
        // The start of a log is no change.
        let blind = if self.log_len > frame::HEADER as u64 { self.log_len } else { 0 };
        let name = self.manifest.log.clone().unwrap_or_default();
        logs.push(Logged { name, end: self.log_len, done: false, blind, marks: Vec::new() });
        *self.status.trail.lock().unwrap() = Some(Trail { since: now_ms(), logs });
    }

    /// Goes on with a new log in the trail. Gives the logs that must stay.
    pub(super) fn follow_trail(&self) -> Vec<String> {
        let mut trail = self.status.trail.lock().unwrap();
        let Some(t) = trail.as_mut() else { return Vec::new() };
        // A backup storage that cannot be reached must not fill the disk.
        let tight = fsio::room(&self.dir).is_ok_and(|(free, all)| free < 2 * fsio::reserve(all));
        if t.logs.len() > TRAIL_LOGS || tight {
            *trail = None;
            return Vec::new();
        }
        if let Some(last) = t.logs.last_mut() {
            last.done = true;
        }
        let name = self.manifest.log.clone().unwrap_or_default();
        t.logs.push(Logged { name, end: self.log_len, done: false, blind: 0, marks: Vec::new() });
        t.logs.iter().map(|l| l.name.clone()).collect()
    }

    /// Removes files that are no longer in use, unless somebody still reads segments.
    pub(super) fn clear(&mut self, held: &[String]) {
        if !self.unused.is_empty() && self.status.pins.load(Ordering::SeqCst) == 0 {
            let all = std::mem::take(&mut self.unused);
            let (stay, gone): (Vec<_>, Vec<_>) = all.into_iter().partition(|n| held.contains(n));
            self.unused = stay;
            for name in gone {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }

    /// Logs that must stay because they were not copied to the backup storage.
    pub(super) fn held_logs(&self) -> Vec<String> {
        let trail = self.status.trail.lock().unwrap();
        trail.iter().flat_map(|t| &t.logs).map(|l| l.name.clone()).collect()
    }

    pub(super) fn check_owner(&self) -> Result<()> {
        let (path, token) = (self.dir.join("OWNER"), self.manifest.token.as_bytes());
        // Giving up is final, so that needs the thorough way of reading.
        if fsio::read_small(&path)? == token || fsio::read_fresh(&path)? == token {
            Ok(())
        } else {
            Err(Error::Fenced)
        }
    }

    pub(super) fn flush(&mut self) -> Result<()> {
        if self.delta.is_empty() {
            return Ok(());
        }
        let (name, end) = self.next_log()?;
        self.rotate(name, end, false)
    }

    /// Writes everything into one segment without what was deleted, if that fits.
    pub(super) fn tidy(&mut self) -> Result<()> {
        self.end_merge(true);
        let mut need = 0;
        let read = merged(&self.dir, &self.manifest.segments, &self.delta, &mut |k, v| {
            need += v.map_or(0, |v| k.len() + v.len() + 64) as u64;
            Ok(())
        });
        // Nothing was written, so it is a file that a start could not read either.
        read.map_err(|e| match e {
            Error::Io(e) if self.options.alone => Error::Corrupt(e),
            e => e,
        })?;
        if self.manifest.segments.is_empty() || need + need / 8 > fsio::room(&self.dir)?.0 {
            return self.flush();
        }
        let (name, end) = self.next_log()?;
        self.rotate(name, end, true)
    }

    /// Goes on with one segment that holds everything. Standbys have to load it again.
    pub(super) fn adopt(&mut self, name: String) -> Result<()> {
        self.end_merge(true);
        let (log, _) = self.next_log()?;
        self.log.sync_all()?;
        self.synced = self.log_len;
        let mut next = self.manifest.clone();
        let mut obsolete = std::mem::replace(&mut next.segments, vec![name]);
        obsolete.extend(next.log.replace(log));
        obsolete.extend(next.before.drain(..).map(|b| b.0));
        fsio::sync_dir(&self.dir)?;
        crash_point("adopt-before-commit");
        self.publish(next, obsolete, true)
    }

    /// Goes on in a new log. Returns its name and the end of the last one.
    pub(super) fn next_log(&mut self) -> Result<(String, u64)> {
        let name = self.new_name("log");
        let end = self.log_len;
        (self.log, self.log_len, self.seed) = new_log(&self.dir.join(&name))?;
        self.synced = 0;
        Ok((name, end))
    }

    /// Writes the pending changes as a segment and publishes it together with
    /// the new, empty log.
    pub(super) fn rotate(&mut self, log_name: String, end: u64, all: bool) -> Result<()> {
        self.log.sync_all()?;
        self.synced = self.log_len;
        let mut next = self.manifest.clone();
        next.before.extend(next.log.replace(log_name).map(|old| (old, end)));
        let extra = next.before.len().saturating_sub(KEEP_LOGS);
        let mut obsolete: Vec<String> = next.before.drain(..extra).map(|b| b.0).collect();
        if all || !self.delta.is_empty() {
            let name = self.new_name("seg");
            let mut out = SegmentWriter::create(&self.dir, &name)?;
            if all {
                merged(&self.dir, &next.segments, &self.delta, &mut |k, v| match v {
                    None => Ok(()),
                    v => out.add(k, v),
                })?;
                obsolete.append(&mut next.segments);
            } else {
                // Merges go on beside the writes, see `Merge`.
                for (k, v) in &self.delta {
                    out.add(k.clone(), v.clone())?;
                }
            }
            out.finish()?;
            next.segments.push(name);
        }
        fsio::sync_dir(&self.dir)?;
        crash_point("files-before-commit");
        self.publish(next, obsolete, true)?;
        while self.merge.is_some()
            && self.manifest.segments.len() > MOST_SEGMENTS
            && !self.status.ending.load(Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_millis(20));
            self.care();
        }
        Ok(())
    }

    /// Makes `next` the present state. `rotated` if it has a new log.
    pub(super) fn publish(
        &mut self,
        mut next: Manifest,
        mut obsolete: Vec<String>,
        rotated: bool,
    ) -> Result<()> {
        next.version += 1;
        if !commit(&self.dir, &next)? {
            return Err(Error::Fenced);
        }
        self.manifest = next;
        if rotated {
            self.delta.clear();
        }
        self.check_owner()?;
        *self.status.at.lock().unwrap() = (self.manifest.log.clone().unwrap_or_default(), self.log_len);
        self.status.version.store(self.manifest.version, Ordering::SeqCst);
        crash_point("committed-before-cleanup");
        self.unused.append(&mut obsolete);
        let held = if rotated { self.follow_trail() } else { self.held_logs() };
        self.look = Some(Instant::now());
        self.clear(&held);
        if let Some(old) = self.manifest.version.checked_sub(8) {
            let _ = fs::remove_file(self.dir.join(manifest_name(old)));
        }
        Ok(())
    }

    /// Only files from earlier owners are candidates, so a stalled cleanup can
    /// never touch files of a later owner.
    pub(super) fn remove_leftovers(&self) {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return;
        };
        for name in entries.flatten().filter_map(|e| e.file_name().into_string().ok()) {
            let mut parts = name.splitn(3, '-');
            let kind = parts.next().unwrap_or("");
            let number = parts.next().and_then(|n| n.parse::<u64>().ok());
            let stale = match (kind, number) {
                ("seg" | "log", Some(epoch)) => {
                    epoch < self.manifest.epoch
                        && !self.manifest.segments.contains(&name)
                        && self.manifest.log.as_ref() != Some(&name)
                        && !self.manifest.before.iter().any(|b| b.0 == name)
                }
                ("manifest", Some(version)) => version + 8 < self.manifest.version,
                ("tmp", _) => self.is_old_draft(&name),
                _ => false,
            };
            if stale {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }

    /// Whether the draft of a manifest was left behind. Nobody can publish it any more once its
    /// version is taken. Later owners have higher ones, and still need theirs. A draft that was
    /// cut off does not say its version, but nobody needs a day to write one.
    pub(super) fn is_old_draft(&self, name: &str) -> bool {
        let path = self.dir.join(name);
        let read = || {
            let checked: Checked = serde_json::from_slice(&fs::read(&path).ok()?).ok()?;
            let whole = crc32fast::hash(checked.manifest.as_bytes()) == checked.crc;
            serde_json::from_str::<Manifest>(&checked.manifest).ok().filter(|_| whole)
        };
        let age = || fs::metadata(&path).ok()?.modified().ok()?.elapsed().ok();
        match read() {
            Some(draft) => draft.version <= self.manifest.epoch,
            None => age().is_some_and(|age| age > Duration::from_secs(24 * 3600)),
        }
    }

    pub(super) fn new_name(&mut self, kind: &str) -> String {
        let n = self.next_file;
        self.next_file += 1;
        format!("{kind}-{:020}-{n:010}", self.manifest.epoch)
    }
}

/// Room for merging these segments.
pub(super) fn cost(sizes: &[u64]) -> u64 {
    sizes.iter().map(|s| s + s / 8).sum()
}

/// Whether merging all segments fits now, but soon not any more. Points that are written again
/// and again would then fill the disk with their old versions, which only that removes. It has
/// to be worth it: something must have been written since the oldest segment was made.
pub(super) fn is_last_chance(sizes: &[u64], spare: u64, flush: u64) -> bool {
    let [oldest, newer @ ..] = sizes else { return false };
    let all = cost(sizes);
    // Merges take longer with more data, and this has to wait for the one that runs.
    let soon = (5 * flush).max(all / 4);
    newer.iter().sum::<u64>() > oldest / 8 && all <= spare && all + soon > spare
}

/// Index of the first segment to merge, up to the newest one. Merging only newer segments of
/// similar size keeps large old ones from being written again and again.
pub(super) fn merge_from(sizes: &[u64], most: usize) -> Option<usize> {
    let mut from = sizes.len().checked_sub(1)?;
    let mut size = sizes[from];
    while from > 0 && sizes[from - 1] <= size.saturating_mul(2) {
        from -= 1;
        size += sizes[from];
    }
    if sizes.len() > most.max(1) {
        from = from.min(sizes.len() - 2);
    }
    let few = if sizes.len() > most.max(1) { 2 } else { 4 };
    (sizes.len() - from >= few).then_some(from)
}

/// Creates a log. Returns its length and number as well.
pub(super) fn new_log(path: &Path) -> Result<(File, u64, u64)> {
    let (start, seed) = frame::log_start()?;
    let mut log = fsio::create_new(path)?;
    log.write_all(&start)?;
    Ok((log, start.len() as u64, seed))
}

pub(super) fn ops_size(ops: &[Op]) -> usize {
    ops.iter()
        .map(|op| match op {
            Op::Put(k, v) => 9 + k.len() + v.len(),
            Op::Delete(k) => 9 + k.len(),
        })
        .sum()
}

/// Notes that the log-writer ended by a panic, after which nothing is written either.
pub(super) struct Ended {
    pub(super) status: Arc<Status>,
    pub(super) dir: PathBuf,
    pub(super) alone: bool,
}

impl Drop for Ended {
    fn drop(&mut self) {
        if std::thread::panicking() && self.status.failed.set(Instant::now()).is_ok() && self.alone {
            watch_files(&self.dir, &self.status);
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Checked {
    pub(super) crc: u32,
    pub(super) manifest: String,
}
