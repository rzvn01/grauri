//! Reading and comparing what a backup holds.
use super::*;

/// What a restore has to give, computed from the segments.
#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
pub(super) struct Contents {
    pub(super) collections: BTreeMap<String, Sum>,
    /// Aliases, accounts and everything else.
    pub(super) other: Sum,
}

#[derive(Serialize, Deserialize, Clone, Default, PartialEq)]
pub(super) struct Sum {
    pub(super) points: u64,
    pub(super) sha256: String,
}

/// Called with the number of bytes that were read or written.
pub(super) type Step<'a> = &'a mut dyn FnMut(usize) -> std::result::Result<(), Bad>;

/// Goes through all entries, one at a time. The memory does not depend on their number.
pub(super) fn contents_of(dir: &Path, files: &[String], step: Step) -> std::result::Result<Contents, Bad> {
    struct Open(Context, u64);
    impl Open {
        fn add(&mut self, k: &[u8], v: &[u8]) {
            for part in [k, v] {
                self.0.update(&(part.len() as u64).to_le_bytes());
                self.0.update(part);
            }
        }
        fn sum(self) -> Sum {
            Sum { points: self.1, sha256: hex(self.0.finish().as_ref()) }
        }
    }
    let new = || Open(Context::new(&SHA256), 0);
    let (mut found, mut other) = (BTreeMap::new(), new());
    let mut stopped = None;
    let read = merged(dir, files, &Delta::new(), &mut |k, v| {
        let Some(v) = v else { return Ok(()) };
        if let Err(e) = step(k.len() + v.len()) {
            stopped = Some(e);
            return Err(engine::Error::Stopped(String::new()));
        }
        let name = k.strip_prefix(META.as_bytes()).filter(|_| k != ALIASES);
        if let Some(name) = name {
            let meta: Value = serde_json::from_slice(&v).map_err(|_| damaged(&k))?;
            let number = meta["number"].as_u64().ok_or_else(|| damaged(&k))?;
            let mut open = new();
            open.add(&k, &v);
            found.insert(number, (String::from_utf8_lossy(name).into_owned(), open));
        } else if k.starts_with(b"p/") {
            // Points without a collection belong to a restore that was going on.
            let open = found.get_mut(&number_of(&k)?).map_or(&mut other, |f| &mut f.1);
            open.add(&k, &v);
            open.1 += 1;
        } else {
            other.add(&k, &v);
        }
        Ok(())
    });
    if let Some(e) = stopped {
        return Err(e);
    }
    read?;
    let collections = found.into_values().map(|(name, open)| (name, open.sum())).collect();
    Ok(Contents { collections, other: other.sum() })
}

/// Lets a check or a restore stop before it takes the room or the time that the running data needs.
pub(super) struct Care<'a> {
    pub(super) what: &'static str,
    pub(super) db: &'a Db,
    pub(super) dir: &'a Path,
    pub(super) bytes: usize,
    pub(super) asked: Instant,
}

impl Care<'_> {
    pub(super) fn room(&self, need: u64) -> std::result::Result<(), Bad> {
        let (free, total) = crate::fsio::room(self.dir).map_err(|e| e.to_string())?;
        if free < need.saturating_add(crate::fsio::reserve(total)) {
            let (need, reserve) = (need >> 20, crate::fsio::reserve(total) >> 20);
            return Err(Bad::Other(format!(
                "not enough free space for the {}: it needs {need} MB, {reserve} MB are the reserve, and {} MB are free",
                self.what,
                free >> 20
            )));
        }
        Ok(())
    }

    pub(super) fn step(&mut self, bytes: usize) -> std::result::Result<(), Bad> {
        self.bytes += bytes;
        if self.bytes > 8 << 20 {
            self.bytes = 0;
            self.room(0)?;
            if self.asked.elapsed() > Duration::from_secs(5) {
                self.asked = Instant::now();
                if !self.db.still_leads() {
                    return Err(Bad::Other("another instance leads now".into()));
                }
            }
        }
        Ok(())
    }
}

/// Changes after a backup, collected into segments that follow those of the backup.
pub(super) struct Later<'a> {
    pub(super) dir: &'a Path,
    pub(super) files: Vec<String>,
    pub(super) delta: Delta,
    pub(super) size: usize,
    pub(super) count: usize,
}

impl Later<'_> {
    pub(super) fn add(&mut self, ops: Vec<Op>) -> std::result::Result<(), Bad> {
        for op in &ops {
            self.size += match op {
                Op::Put(k, v) => k.len() + v.len() + 64,
                Op::Delete(k) => k.len() + 64,
            };
            remember(&mut self.delta, op);
        }
        if self.size > 64 << 20 {
            self.save()?;
        }
        Ok(())
    }

    pub(super) fn save(&mut self) -> std::result::Result<(), Bad> {
        // Each file that is read later needs memory of its own.
        let older = if self.files.len() < 16 { Vec::new() } else { std::mem::take(&mut self.files) };
        let name = format!("later-{:010}", self.count);
        self.count += 1;
        write_segment(self.dir, &name, &older, &self.delta)?;
        self.files.push(name);
        for f in older {
            let _ = std::fs::remove_file(self.dir.join(f));
        }
        self.delta.clear();
        self.size = 0;
        Ok(())
    }
}

pub(super) fn hash_file(path: &Path) -> Result<File> {
    let fail = |e: std::io::Error| format!("{}: {e}", path.display());
    let mut file = std::fs::File::open(path).map_err(fail)?;
    let (mut hash, mut size, mut buf) = (Context::new(&SHA256), 0, vec![0; 1 << 20]);
    loop {
        match file.read(&mut buf).map_err(fail)? {
            0 => return Ok(File { sha256: hex(hash.finish().as_ref()), size }),
            n => {
                hash.update(&buf[..n]);
                size += n as u64;
            }
        }
    }
}

/// Collections that were created or deleted by changes after a backup.
pub(super) fn follow_names(names: &mut BTreeSet<String>, ops: &[Op]) {
    let name = |k: &[u8]| k.strip_prefix(META.as_bytes()).map(|n| String::from_utf8_lossy(n).into_owned());
    for op in ops {
        match op {
            Op::Put(k, _) => names.extend(name(k)),
            Op::Delete(k) => {
                name(k).map(|n| names.remove(&n));
            }
        }
    }
}

/// The first difference between what was recorded and what was restored.
pub(super) fn difference(want: &Contents, found: &Contents) -> Option<String> {
    for (name, w) in &want.collections {
        match found.collections.get(name) {
            None => return Some(format!("the collection {name} is missing")),
            Some(f) if f.points != w.points => {
                return Some(format!("the collection {name} has {} points instead of {}", f.points, w.points))
            }
            Some(f) if f != w => return Some(format!("the contents of the collection {name} are different")),
            _ => {}
        }
    }
    if let Some(name) = found.collections.keys().find(|n| !want.collections.contains_key(*n)) {
        return Some(format!("the collection {name} was not in the backup"));
    }
    (want.other != found.other).then(|| "aliases, accounts or settings are different".into())
}
