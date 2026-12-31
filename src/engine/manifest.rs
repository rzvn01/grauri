//! The manifest: which files belong to the data, and who may write.
use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub(super) format: u32,
    pub version: u64,
    /// Version at which the current owner claimed the directory.
    pub epoch: u64,
    pub(super) token: String,
    pub segments: Vec<String>,
    pub log: Option<String>,
    /// Finished logs with their valid length, oldest first, kept for standbys.
    #[serde(default)]
    pub before: Vec<(String, u64)>,
}

pub(super) fn manifest_name(version: u64) -> String {
    format!("manifest-{version:020}")
}

/// The given version, or the latest one.
pub(crate) fn read_manifest(dir: &Path, version: Option<u64>) -> Result<Option<Manifest>> {
    let mut latest = version;
    for entry in version.is_none().then(|| fs::read_dir(dir)).transpose()?.into_iter().flatten() {
        let name = entry?.file_name();
        let version = name.to_str().and_then(|n| n.strip_prefix("manifest-")?.parse::<u64>().ok());
        latest = latest.max(version);
    }
    let Some(version) = latest else {
        return Ok(None);
    };
    let name = manifest_name(version);
    let damaged = || Error::Corrupt(name.clone());
    let raw = fsio::read_fresh(&dir.join(&name))?;
    let checked: Checked = serde_json::from_slice(&raw).map_err(|_| damaged())?;
    if crc32fast::hash(checked.manifest.as_bytes()) != checked.crc {
        return Err(damaged());
    }
    // Other fields may have changed as well, so this comes first.
    let format = serde_json::from_str::<Format>(&checked.manifest).map_err(|_| damaged())?.format;
    if format > 1 {
        return Err(Error::Newer(format));
    }
    let m: Manifest = serde_json::from_str(&checked.manifest).map_err(|_| damaged())?;
    if m.format != 1 || m.version != version {
        return Err(damaged());
    }
    Ok(Some(m))
}

#[derive(Deserialize)]
pub(super) struct Format {
    pub(super) format: u64,
}

/// Publishes a manifest, unless its version or a later one exists.
pub(crate) fn commit(dir: &Path, m: &Manifest) -> Result<bool> {
    let json = |e: serde_json::Error| Error::Io(e.to_string());
    let manifest = serde_json::to_string(m).map_err(json)?;
    let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
    let bytes = serde_json::to_vec(&checked).map_err(json)?;
    let tmp = dir.join(format!("tmp-{}", m.token));
    let name = manifest_name(m.version);
    if !fsio::publish_exclusive(&tmp, &dir.join(&name), &bytes)? {
        return Ok(false);
    }
    // Old versions are removed, so the name is free again for a process that stood still for
    // long. It must not win: what it knows is out of date.
    for entry in fs::read_dir(dir)? {
        let other = entry?.file_name();
        if other.to_str().is_some_and(|o| o.starts_with("manifest-") && *o > *name) {
            let _ = fs::remove_file(dir.join(&name));
            return Ok(false);
        }
    }
    Ok(true)
}

impl Manifest {
    /// The next version, owned by `token`.
    pub(crate) fn claimed_by(&self, token: &str) -> Manifest {
        let version = self.version + 1;
        Manifest { version, epoch: version, token: token.to_string(), ..self.clone() }
    }
}

/// Asks the storage whether the instance with this token may write.
pub(crate) fn owned_by(dir: &Path, token: &str) -> bool {
    fsio::read_small(&dir.join("OWNER")).is_ok_and(|t| t == token.as_bytes())
}

pub(super) fn claim(dir: &Path, token: &str, only_new: bool) -> Result<Manifest> {
    for _ in 0..100 {
        let m = read_manifest(dir, None)?.unwrap_or(Manifest {
            format: 1,
            version: 0,
            epoch: 0,
            token: String::new(),
            segments: Vec::new(),
            log: None,
            before: Vec::new(),
        });
        if only_new && m.version > 0 {
            return Err(Error::Fenced);
        }
        let m = m.claimed_by(token);
        if commit(dir, &m)? {
            return Ok(m);
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    Err(Error::Fenced)
}

/// Overwritten in place on purpose: tokens have a fixed length, and keeping the
/// same file lets NFS clients revalidate it with a plain open.
pub(crate) fn write_owner(dir: &Path, token: &str) -> Result<()> {
    let path = dir.join("OWNER");
    let mut f = OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
    f.write_all(token.as_bytes())?;
    f.sync_all()?;
    fsio::sync_dir(dir)?;
    Ok(())
}

/// A name that no other instance has.
pub(crate) fn new_token() -> Result<String> {
    let mut random = [0u8; 16];
    io::Read::read_exact(&mut File::open("/dev/urandom")?, &mut random)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    Ok(format!("{now:016x}{:032x}", u128::from_le_bytes(random)))
}
