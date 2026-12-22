//! File system primitives. Every durable step goes through here so that crash
//! points can be injected in one place.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

/// Aborts the process when `GRAURI_CRASH_AT=<name>` or `<name>:<nth hit>` matches.
pub fn crash_point(name: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::OnceLock;
    static TARGET: OnceLock<Option<(String, u64)>> = OnceLock::new();
    static HITS: AtomicU64 = AtomicU64::new(0);
    let target = TARGET.get_or_init(|| {
        let raw = std::env::var("GRAURI_CRASH_AT").ok()?;
        Some(match raw.split_once(':') {
            Some((n, c)) => (n.to_string(), c.parse().unwrap_or(1)),
            None => (raw, 1),
        })
    });
    if let Some((n, nth)) = target {
        if n == name && HITS.fetch_add(1, Ordering::SeqCst) + 1 == *nth {
            std::process::abort();
        }
    }
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Opening the file again (instead of reusing a handle) makes an NFS client
/// revalidate its cache with the server.
pub fn read_fresh(path: &Path) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    File::open(path)?.read_to_end(&mut buf)?;
    Ok(buf)
}

/// The same, starting at `offset`.
pub fn read_from(path: &Path, offset: u64) -> io::Result<Vec<u8>> {
    let mut f = File::open(path)?;
    io::Seek::seek(&mut f, io::SeekFrom::Start(offset))?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)?;
    Ok(buf)
}

pub fn create_new(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

/// Publishes `bytes` as `dst` only if `dst` does not exist yet. Returns false
/// when somebody else already published it.
pub fn publish_exclusive(tmp: &Path, dst: &Path, bytes: &[u8]) -> io::Result<bool> {
    let _ = fs::remove_file(tmp);
    let mut f = create_new(tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    crash_point("manifest-before-link");
    let won = match fs::hard_link(tmp, dst) {
        Ok(()) => true,
        // A retransmitted request can report EEXIST for our own success.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => read_fresh(dst)? == bytes,
        Err(e) => return Err(e),
    };
    crash_point("manifest-after-link");
    sync_dir(dst.parent().expect("manifest has a parent"))?;
    let _ = fs::remove_file(tmp);
    Ok(won)
}
