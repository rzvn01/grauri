//! How much memory the process may use. Uploads take a share of it while they are read, and
//! new data is refused before the system ends the process.
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore, SemaphorePermit};

const MB: usize = 1 << 20;
/// Somebody who waits longer has given up.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// Room for all uploads that are being read. More would not make them faster: they keep the
/// processors busy, and the changes of a collection are worked out one after the other.
const UPLOADS: usize = 128 * MB;
/// Below this limit, saving memory comes before speed.
const LITTLE: usize = 1024 * MB;
/// Smaller uploads need no share.
const SMALL: usize = MB;

/// Set once at start. Without it, as in tests, there is no limit.
struct Setup {
    /// The setting: None for the limit of the container, 0 for no limit.
    fixed: Option<usize>,
    /// Asks the allocator to return free memory of this thread to the system.
    collect: fn(),
    begin: Instant,
}

static SETUP: OnceLock<Setup> = OnceLock::new();
/// The last answers, and when they were looked up in ms.
static LIMIT: (AtomicUsize, AtomicU64) = (AtomicUsize::new(0), AtomicU64::new(u64::MAX));
static USED: (AtomicUsize, AtomicU64) = (AtomicUsize::new(0), AtomicU64::new(u64::MAX));
/// Much memory was freed, so it should go back to the system.
static FREED: AtomicBool = AtomicBool::new(false);

/// `limit` is None for the limit of the container, or 0 for no limit.
pub fn start(limit: Option<usize>, collect: fn()) {
    let _ = SETUP.set(Setup { fixed: limit, collect, begin: Instant::now() });
    if is_little() {
        // Searches get a little slower without pages of 2 MB, but parts of many of those stay
        // unused, which matters here.
        // SAFETY: only changes how this process gets its memory.
        unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0) };
    }
}

fn cached(place: &(AtomicUsize, AtomicU64), begin: Instant, ms: u64, look: impl Fn() -> usize) -> usize {
    let now = begin.elapsed().as_millis() as u64;
    let last = place.1.load(Relaxed);
    if last == u64::MAX || now >= last + ms {
        place.0.store(look(), Relaxed);
        place.1.store(now, Relaxed);
    }
    place.0.load(Relaxed)
}

/// The smallest limit of the control groups that this process is in, or the memory of the
/// machine.
fn found() -> usize {
    let read = |path: String| fs::read_to_string(path).ok()?.trim().parse::<usize>().ok();
    let mut all = Vec::new();
    for line in fs::read_to_string("/proc/self/cgroup").unwrap_or_default().lines() {
        let mut parts = line.splitn(3, ':').skip(1);
        let (Some(kind), Some(path)) = (parts.next(), parts.next()) else { continue };
        let (root, file) = match kind {
            "" => ("/sys/fs/cgroup", "memory.max"),
            k if k.split(',').any(|k| k == "memory") => ("/sys/fs/cgroup/memory", "memory.limit_in_bytes"),
            _ => continue,
        };
        // The groups above have limits too. In a container, only the own one can be seen.
        let mut path = path.trim_end_matches('/');
        loop {
            all.extend(read(format!("{root}{path}/{file}")));
            match path.rsplit_once('/') {
                Some((above, _)) => path = above,
                None => break,
            }
        }
    }
    let info = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let total = info
        .lines()
        .find_map(|l| l.strip_prefix("MemTotal:")?.trim().strip_suffix("kB")?.trim().parse().ok());
    all.extend(total.map(|kb: usize| kb << 10));
    all.into_iter().min().unwrap_or(usize::MAX)
}

/// Bytes that the process may use, if there is a limit.
pub fn limit() -> Option<usize> {
    #[cfg(test)]
    if let Some((_, limit)) = tests::PRETENDED.get() {
        return Some(limit);
    }
    let s = SETUP.get()?;
    // The limit of a container can change while it runs.
    let limit = s.fixed.unwrap_or_else(|| cached(&LIMIT, s.begin, 10_000, found));
    (limit > 0).then_some(limit)
}

/// Whether saving memory comes before speed.
pub fn is_little() -> bool {
    limit().is_some_and(|l| l <= LITTLE)
}

fn look() -> usize {
    let raw = fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let mut pages = raw.split(' ').skip(1).map(|n| n.parse::<usize>().unwrap_or(0));
    // Without files: the system can drop those at any time.
    let own = pages.next().unwrap_or(0).saturating_sub(pages.next().unwrap_or(0));
    // SAFETY: only asks for a number.
    own * unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.max(4096) as usize
}

/// Bytes in use, as the limit counts them.
pub fn used() -> usize {
    #[cfg(test)]
    if let Some((used, _)) = tests::PRETENDED.get() {
        return used;
    }
    SETUP.get().map_or_else(look, |s| cached(&USED, s.begin, 20, look))
}

/// What stays free for searches, deletions, a change of the leader and work in progress.
pub fn reserve(limit: usize) -> usize {
    (limit / 6).clamp(64 * MB, 1024 * MB).min(limit / 2)
}

/// Used memory and the limit, if `more` does not fit any more without using the reserve.
pub fn short(more: usize) -> Option<(usize, usize)> {
    let limit = limit()?;
    let used = used();
    (used + more > limit - reserve(limit)).then_some((used, limit))
}

/// Memory gets short soon, so changes should not be kept in memory for long.
pub fn pressed() -> bool {
    limit().is_some_and(|l| used() + 2 * reserve(l) > l)
}

/// Whether a reader that needs so much would put the process at risk.
pub fn lacks(more: usize) -> bool {
    limit().is_some_and(|l| used() + more + reserve(l) / 4 > l)
}

/// Returns free memory of this thread to the system.
pub fn give_back() {
    if let Some(s) = SETUP.get() {
        (s.collect)();
        USED.1.store(u64::MAX, Relaxed);
    }
}

/// Called when an upload that needed so much is done. Every thread keeps what it freed for
/// later uploads, until it has had nothing to do for a few seconds. If memory is short, it
/// goes back at once, although the system takes a while to provide it again.
pub fn done(need: usize) {
    if need >= SMALL && pressed() {
        give_back();
    }
}

/// Much memory was freed. `returns` gives it back in the background.
pub fn freed() {
    FREED.store(true, Relaxed);
}

/// To be run in a thread of its own. The allocator returns memory only when it is busy again,
/// which can take forever on a standby. `sooner` is told whether that should be quick.
pub fn returns(sooner: fn(bool)) {
    let mut last = false;
    loop {
        std::thread::sleep(Duration::from_secs(2));
        let hurry = is_little() || pressed();
        if std::mem::replace(&mut last, hurry) != hurry {
            sooner(hurry);
        }
        if FREED.swap(false, Relaxed) {
            give_back();
        }
    }
}

/// Bytes that are appended up to a fixed size and then stay for long. They come from the
/// system itself, which gives only what is used: the allocator rounds such sizes up by as
/// much as an eighth.
pub struct Pages {
    start: std::ptr::NonNull<u8>,
    len: usize,
    size: usize,
    /// Whether anything was written.
    used: bool,
    /// All that was mapped, to get a start that suits large pages.
    whole: (std::ptr::NonNull<u8>, usize),
}

/// Size of a large page. Reading here and there is quicker in them.
pub const LARGE: usize = 2 * MB;

// SAFETY: the memory belongs to this value alone.
unsafe impl Send for Pages {}
// SAFETY: a shared reference only reads.
unsafe impl Sync for Pages {}

impl Pages {
    /// Room for so many bytes. Memory is only used where something was written.
    pub fn new(size: usize) -> Pages {
        let mapped = if size > LARGE / 2 { size.max(LARGE) + LARGE } else { size.max(1) };
        let (access, kind) = (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS);
        // SAFETY: asks for new memory and changes nothing that exists.
        let whole = unsafe { libc::mmap(std::ptr::null_mut(), mapped, access, kind, -1, 0) };
        if whole == libc::MAP_FAILED {
            std::alloc::handle_alloc_error(std::alloc::Layout::array::<u8>(mapped).expect("a valid size"));
        }
        let whole = std::ptr::NonNull::new(whole.cast::<u8>()).expect("not at zero");
        let shift = if mapped > LARGE { whole.as_ptr().align_offset(LARGE) } else { 0 };
        // SAFETY: the shift is less than what was mapped in addition.
        let start = unsafe { whole.add(shift) };
        Pages { start, len: 0, size, used: false, whole: (whole, mapped) }
    }

    /// Goes on after so many bytes without contents. They are zeros and take no memory.
    pub fn skip(&mut self, bytes: usize) {
        assert!(bytes <= self.size - self.len, "there is room for it");
        self.len += bytes;
    }

    /// Appends bytes. There must be room for them.
    pub fn push(&mut self, more: &[u8]) {
        assert!(more.len() <= self.size - self.len, "there is room for it");
        // SAFETY: the target is inside of the memory, as just checked, and nobody else has it.
        unsafe { self.start.as_ptr().add(self.len).copy_from_nonoverlapping(more.as_ptr(), more.len()) };
        self.len += more.len();
        self.used = true;
    }

    /// Makes one large page of it, once it is full. Where the system cannot do that, or not
    /// now, nothing changes.
    pub fn join(&mut self) {
        const MADV_COLLAPSE: libc::c_int = 25;
        if self.size > LARGE / 2 && self.used && !is_little() {
            // SAFETY: the contents stay the same, and the range is inside of what was mapped.
            unsafe { libc::madvise(self.start.as_ptr().cast(), LARGE, MADV_COLLAPSE) };
        }
    }
}

impl std::ops::Deref for Pages {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the first `len` bytes were written.
        unsafe { std::slice::from_raw_parts(self.start.as_ptr(), self.len) }
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        // SAFETY: this is what `new` got, and nobody uses it any more.
        unsafe { libc::munmap(self.whole.0.as_ptr().cast(), self.whole.1) };
    }
}

/// Why an upload is not accepted.
#[derive(Debug)]
pub enum Refused {
    TooLarge(String),
    Busy,
    /// It would not fit in memory: what it needs, what is used, and the limit.
    Memory(usize, usize, usize),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::TooLarge(why) => f.write_str(why),
            Refused::Busy => f.write_str("too many large requests at the same time; try again in a moment"),
            Refused::Memory(need, used, limit) => write!(
                f,
                "the request needs about {} MB of memory while it is read, but {} of {} MB are in use; send it in smaller parts, raise the memory limit or delete data",
                need / MB, used / MB, limit / MB
            ),
        }
    }
}

/// Room for uploads that are being read, in KiB.
fn uploads() -> &'static (Semaphore, usize) {
    static ROOM: OnceLock<(Semaphore, usize)> = OnceLock::new();
    ROOM.get_or_init(|| {
        let room = limit().map_or(UPLOADS, |l| (reserve(l) / 2).min(UPLOADS)) >> 10;
        (Semaphore::new(room), room)
    })
}

/// The memory that an upload needs until it is stored.
pub struct Share {
    _room: Option<SemaphorePermit<'static>>,
    large: bool,
}

impl Drop for Share {
    fn drop(&mut self) {
        if self.large {
            freed();
        }
    }
}

/// Waits until there is room for an upload. One that is larger than all the room runs alone.
pub async fn share(need: usize) -> Result<Share, Refused> {
    if need < SMALL {
        return Ok(Share { _room: None, large: false });
    }
    let (room, all) = uploads();
    let part = (need >> 10).min(*all) as u32;
    let permit = tokio::time::timeout(PATIENCE, room.acquire_many(part)).await;
    let permit = permit.map_err(|_| Refused::Busy)?.map_err(|_| Refused::Busy)?;
    // The reserve has room for all others.
    if need >> 10 > *all && lacks(need) {
        give_back();
        if lacks(need) {
            return Err(Refused::Memory(need, used(), limit().unwrap_or(0)));
        }
    }
    Ok(Share { _room: Some(permit), large: need > 4 * MB })
}

/// Bodies of changes that are being received.
#[derive(Default)]
struct Bodies {
    used: usize,
    /// One of them may always go on, so that they cannot all wait for each other.
    first: bool,
}

static BODIES: parking_lot::Mutex<Bodies> = parking_lot::Mutex::new(Bodies { used: 0, first: false });
static ROOM_AGAIN: Notify = Notify::const_new();

/// Memory of a body. It grows while the body arrives.
#[derive(Default)]
pub struct Arriving {
    bytes: usize,
    first: bool,
}

impl Arriving {
    fn try_grow(&mut self, more: usize) -> bool {
        let most = limit().map_or(1024 * MB, |l| (l / 8).min(1024 * MB));
        let mut all = BODIES.lock();
        if all.used + more > most && !self.first {
            if all.first {
                return false;
            }
            (all.first, self.first) = (true, true);
        }
        all.used += more;
        self.bytes += more;
        true
    }

    /// Waits for room.
    pub async fn grow(&mut self, more: usize) -> Result<(), Refused> {
        let end = tokio::time::Instant::now() + PATIENCE;
        loop {
            let again = ROOM_AGAIN.notified();
            tokio::pin!(again);
            // From here on, no notice is missed.
            again.as_mut().enable();
            if self.try_grow(more) {
                return Ok(());
            }
            tokio::time::timeout_at(end, again).await.map_err(|_| Refused::Busy)?;
        }
    }

    /// How many bytes are counted.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for Arriving {
    fn drop(&mut self) {
        if self.bytes == 0 && !self.first {
            return;
        }
        let mut all = BODIES.lock();
        all.used -= self.bytes;
        all.first &= !self.first;
        drop(all);
        ROOM_AGAIN.notify_waiters();
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        /// Used memory and the limit, for this thread.
        pub static PRETENDED: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
    }

    #[test]
    fn the_reserve_leaves_most_of_the_memory() {
        for mb in [16, 64, 256, 512, 2048, 65536] {
            let r = reserve(mb * MB);
            assert!(r <= mb * MB / 2 && r >= (mb * MB / 6).min(1024 * MB), "{mb}");
        }
        assert!(look() > MB && found() > MB);
    }

    #[test]
    fn pages_hold_what_was_added() {
        let mut p = Pages::new(10_000);
        assert!(p.is_empty());
        (0..100u8).for_each(|i| p.push(&[i; 100]));
        assert!(p.len() == 10_000 && p.chunks(100).zip(0..).all(|(c, i)| c == [i; 100]));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| p.push(&[1]))).is_err());
        let mut p = Pages::new(LARGE - 100);
        p.skip(5000);
        (0..100).for_each(|_| p.push(&[7; 20_000]));
        p.join();
        assert!((p.as_ptr() as usize).is_multiple_of(LARGE) && p.len() == 2_005_000);
        assert!(p[..5000].iter().all(|b| *b == 0) && p[5000..].iter().all(|b| *b == 7));
    }

    #[tokio::test(start_paused = true)]
    async fn bodies_wait_for_each_other_but_one_goes_on() {
        let (mut a, mut b, mut c) = (Arriving::default(), Arriving::default(), Arriving::default());
        a.grow(700 * MB).await.unwrap();
        b.grow(300 * MB).await.unwrap();
        // There is no room for both, but the first one that asks may go on.
        a.grow(300 * MB).await.unwrap();
        assert!(matches!(b.grow(100 * MB).await, Err(Refused::Busy)), "waits, and gives up at some time");
        let waits = tokio::spawn(async move {
            c.grow(100 * MB).await.unwrap();
            c.bytes()
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!waits.is_finished());
        drop(a);
        assert_eq!(waits.await.unwrap(), 100 * MB);
        drop(b);
        let all = BODIES.lock();
        assert_eq!((all.used, all.first), (0, false));
    }

    #[tokio::test(start_paused = true)]
    async fn large_uploads_take_turns() {
        let one = share(100 * MB).await.unwrap();
        let _small = share(1000).await.unwrap();
        assert!(matches!(share(50 * MB).await, Err(Refused::Busy)));
        drop(one);
        // More than there is: it runs alone.
        let all = share(5000 * MB).await.unwrap();
        assert!(matches!(share(2 * MB).await, Err(Refused::Busy)));
        drop(all);
        share(2 * MB).await.unwrap();
    }
}
