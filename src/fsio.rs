//! File system primitives. Every durable step goes through here so that crash
//! points can be injected in one place.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

/// Aborts the process when `GRAURI_CRASH_AT=<name>` or `<name>:<nth hit>` matches.
pub fn crash_point(name: &str) {
    #[cfg(test)]
    tests::reached(name);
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

/// Syncs a log. For tests, `GRAURI_SYNC_DELAY_MS` makes that as slow as on a remote storage, and
/// it stands still while there is a file with the name in `GRAURI_SYNC_HOLD`.
pub fn sync_log(log: &File) -> io::Result<()> {
    use std::sync::OnceLock;
    use std::time::Duration;
    static DELAY: OnceLock<Option<Duration>> = OnceLock::new();
    let wanted = || Some(Duration::from_millis(std::env::var("GRAURI_SYNC_DELAY_MS").ok()?.parse().ok()?));
    if let Some(delay) = DELAY.get_or_init(wanted) {
        std::thread::sleep(*delay);
    }
    static HOLD: OnceLock<Option<std::path::PathBuf>> = OnceLock::new();
    if let Some(hold) = HOLD.get_or_init(|| std::env::var_os("GRAURI_SYNC_HOLD").map(Into::into)) {
        while hold.exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    log.sync_data()
}

/// Free bytes for this process, and the size of the file system.
pub fn room(dir: &Path) -> io::Result<(u64, u64)> {
    #[cfg(test)]
    if let Some(room) = tests::pretended(dir) {
        return Ok(room);
    }
    let path = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(dir.as_os_str()))?;
    let mut s = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path ends with a zero byte, and `s` is read only after success.
    let s = unsafe {
        if libc::statvfs(path.as_ptr(), s.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        s.assume_init()
    };
    Ok((s.f_bavail as u64 * s.f_frsize as u64, s.f_blocks as u64 * s.f_frsize as u64))
}

/// Room that is kept for deletions, restarts and changes of the leader, which write too.
pub fn reserve(total: u64) -> u64 {
    (total / 20).min(512 << 20).max((160 << 20).min(total / 4))
}

/// Makes sure that names of files in a directory survive a crash.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Asks the server for the contents, never a local copy.
///
/// Opening a file again is not enough on NFS: with a delegation, the client
/// answers from memory, and after a network cut it does so for a moment even
/// though the server has revoked the delegation. Direct reads are always sent.
pub fn read_fresh(path: &Path) -> io::Result<Vec<u8>> {
    read_from(path, 0)
}

/// The same with a single request, for files that are read all the time. Large reads are split
/// into many requests by the client, also behind the end of the file.
pub fn read_small(path: &Path) -> io::Result<Vec<u8>> {
    const SIZE: usize = 4096;
    let Ok(file) = OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(path) else {
        return read_fresh(path);
    };
    let mut space = vec![0u8; 2 * SIZE];
    let shift = space.as_ptr().align_offset(SIZE);
    let buf = &mut space[shift..][..SIZE];
    match file.read_at(buf, 0) {
        Ok(n) if n < SIZE => Ok(buf[..n].to_vec()),
        _ => read_fresh(path),
    }
}

/// Like `read_fresh`, starting at `offset`.
pub fn read_from(path: &Path, offset: u64) -> io::Result<Vec<u8>> {
    let direct = OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(path);
    let file = match direct {
        Ok(f) => f,
        // Some local file systems, such as older tmpfs, have no direct reads.
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => File::open(path)?,
        Err(e) => return Err(e),
    };
    // Local file systems need aligned addresses, offsets and lengths.
    const BLOCK: usize = 4096;
    let mut space = vec![0u8; (256 << 10) + BLOCK];
    let shift = space.as_ptr().align_offset(BLOCK);
    let buf = &mut space[shift..][..256 << 10];
    let mut at = offset - offset % BLOCK as u64;
    let mut skip = (offset - at) as usize;
    let mut out = Vec::new();
    loop {
        let n = match file.read_at(buf, at) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            // An odd offset is only reached at the end of the file.
            Err(e) if e.raw_os_error() == Some(libc::EINVAL) && !at.is_multiple_of(BLOCK as u64) => 0,
            Err(e) => return Err(e),
        };
        if n == 0 {
            return Ok(out);
        }
        out.extend_from_slice(&buf[skip.min(n)..n]);
        skip = skip.saturating_sub(n);
        at += n as u64;
    }
}

/// An error that names its file.
fn named(path: &Path, e: io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("{}: {e}", path.display()))
}

/// Makes a folder and those above it, if they are missing. On NFS, this computer can remember for
/// a while that a folder is missing which another one has just made: the server says that it is
/// there, and a look at it says that it is not. Reading the folder above it ends that.
pub fn make_folder(path: &Path) -> io::Result<()> {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let seen = match fs::metadata(path) {
            Ok(m) if m.is_dir() => return Ok(()),
            Ok(_) => "it is no folder".to_string(),
            Err(e) => e.to_string(),
        };
        match fs::create_dir_all(path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                if std::time::Instant::now() > end {
                    return Err(io::Error::new(e.kind(), format!("{}: {e}, but {seen}", path.display())));
                }
                let above = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
                fs::read_dir(above).map_err(|e| named(above, e))?.for_each(drop);
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            done => return done.map_err(|e| named(path, e)),
        }
    }
}

/// Opens a file to write into it, and creates it if it is missing. The two are asked separately:
/// for a file that another computer has open and that cannot be reached, an NFS server can answer
/// the request for both with an error that says that the file exists.
pub fn open_or_create(path: &Path) -> io::Result<File> {
    let mut last = None;
    for _ in 0..5 {
        match OpenOptions::new().write(true).open(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            done => return done.map_err(|e| named(path, e)),
        }
        match OpenOptions::new().write(true).create_new(true).mode(0o640).open(path) {
            // Somebody else was faster.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => last = Some(e),
            done => return done.map_err(|e| named(path, e)),
        }
    }
    Err(named(path, last.expect("there was a reason to try again")))
}

/// Creates a file that does not exist. Its name must be one that only this process uses.
pub fn create_new(path: &Path) -> io::Result<File> {
    // The files hold password hashes. Other accounts of the computer have no use for them.
    match OpenOptions::new().write(true).create_new(true).mode(0o640).open(path) {
        // An NFS server that gets the request twice can answer the second one like this, although it
        // has made the file for the first one. Nobody else uses the name, so the file is ours.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let file = OpenOptions::new().write(true).open(path).map_err(|e| named(path, e))?;
            match file.metadata()?.len() {
                0 => Ok(file),
                _ => Err(named(path, e)),
            }
        }
        done => done.map_err(|e| named(path, e)),
    }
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
        // Whoever published this version has removed the drafts of others for it.
        Err(e) if e.kind() == io::ErrorKind::NotFound && dst.exists() => read_fresh(dst)? == bytes,
        Err(e) => return Err(named(dst, e)),
    };
    crash_point("manifest-after-link");
    sync_dir(dst.parent().expect("manifest has a parent"))?;
    let _ = fs::remove_file(tmp);
    Ok(won)
}

#[cfg(test)]
pub mod tests {
    #[test]
    fn an_empty_file_with_the_own_name_is_the_own_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        std::io::Write::write_all(&mut super::create_new(&path).unwrap(), b"").unwrap();
        std::io::Write::write_all(&mut super::create_new(&path).unwrap(), b"x").unwrap();
        let e = super::create_new(&path).unwrap_err();
        assert!(e.kind() == io::ErrorKind::AlreadyExists && e.to_string().contains("log"), "{e}");
        assert_eq!(std::fs::read(&path).unwrap(), b"x");
        let folder = dir.path().join("a/b");
        super::make_folder(&folder).unwrap();
        super::make_folder(&folder).unwrap();
        // Neither what is there nor what is missing is a problem here, and nothing is cut off.
        std::io::Write::write_all(&mut super::open_or_create(&path).unwrap(), b"").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"x");
        super::open_or_create(&dir.path().join("new")).unwrap();
        let e = super::open_or_create(&dir.path().join("no/folder")).unwrap_err();
        assert!(e.kind() == io::ErrorKind::NotFound && e.to_string().contains("no/folder"), "{e}");
    }

    use parking_lot::Mutex;
    use std::cell::RefCell;
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    type Hook = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;
    static HOOKS: Mutex<Vec<(PathBuf, Hook)>> = Mutex::new(Vec::new());

    type Step = (String, Box<dyn FnOnce()>);
    thread_local! {
        static STEP: RefCell<Option<Step>> = const { RefCell::new(None) };
    }

    /// Calls `f` when this thread comes to the crash point `name` for the first time.
    pub fn stand_still(name: &str, f: impl FnOnce() + 'static) {
        STEP.set(Some((name.into(), Box::new(f))));
    }

    pub fn reached(name: &str) {
        let step = STEP.with_borrow_mut(|s| s.take_if(|s| s.0 == name));
        if let Some((_, f)) = step {
            f();
        }
    }

    /// Calls `hook` whenever something was written to a log in this directory and is about to be
    /// synced. An error counts as one of the sync.
    pub fn on_sync(dir: &Path, hook: impl Fn() -> io::Result<()> + Send + Sync + 'static) {
        HOOKS.lock().push((dir.to_path_buf(), Arc::new(hook)));
    }

    /// Bytes of the files in a directory.
    pub fn size(dir: &Path) -> u64 {
        let files = std::fs::read_dir(dir).unwrap().flatten().filter_map(|f| f.metadata().ok());
        files.filter(|m| m.is_file()).map(|m| m.len()).sum()
    }

    type Rooms = Vec<(PathBuf, Arc<dyn Fn(&Path) -> (u64, u64) + Send + Sync>)>;
    static ROOMS: Mutex<Rooms> = Mutex::new(Vec::new());

    /// From now on, `f` tells the free room in this directory, and the size of the file system.
    pub fn pretend_room(dir: &Path, f: impl Fn(&Path) -> (u64, u64) + Send + Sync + 'static) {
        ROOMS.lock().push((dir.to_path_buf(), Arc::new(f)));
    }

    pub fn pretended(dir: &Path) -> Option<(u64, u64)> {
        let f = ROOMS.lock().iter().find(|r| r.0 == dir)?.1.clone();
        Some(f(dir))
    }

    pub fn before_sync(dir: &Path) -> io::Result<()> {
        let hook = HOOKS.lock().iter().find(|h| h.0 == dir).map(|h| h.1.clone());
        hook.map_or(Ok(()), |h| h())
    }
}
