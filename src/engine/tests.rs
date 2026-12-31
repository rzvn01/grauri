use super::status::TRAIL_MARKS;
use super::writer::{is_last_chance, merge_from};
use super::*;
use std::fs::OpenOptions;

/// How long a merge waits before it begins, in ms.
static PAUSE: AtomicU64 = AtomicU64::new(0);
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

pub fn pause(stop: &AtomicBool) {
    let end = Instant::now() + Duration::from_millis(PAUSE.load(Ordering::SeqCst));
    while Instant::now() < end && !stop.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn segments(dir: &Path) -> Vec<String> {
    read_manifest(dir, None).unwrap().unwrap().segments
}

/// Four segments of the same size, which are merged.
fn four(e: &Engine, from: u32) {
    for n in from..from + 4 {
        let ops = (0..100u32).map(|k| Op::Put((n * 60 + k).to_be_bytes().into(), n.to_be_bytes().into()));
        e.write(ops.chain([Op::Delete(n.to_be_bytes().into())]).collect()).unwrap();
        e.flush().unwrap();
    }
}

fn until(what: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !what() {
        assert!(Instant::now() < end, "takes too long");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn writes_go_on_while_segments_are_merged() {
    let _one = ONE_AT_A_TIME.lock();
    let dir = tempfile::tempdir().unwrap();
    PAUSE.store(1500, Ordering::SeqCst);
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    let start = Instant::now();
    four(&e, 0);
    // The merge waits. Deletions and new values that come meanwhile must win over it.
    e.write(vec![Op::Delete(70u32.to_be_bytes().into()), Op::Put(b"new".into(), b"1".into())]).unwrap();
    e.flush().unwrap();
    e.write(vec![Op::Put(b"log".into(), b"1".into())]).unwrap();
    assert!(start.elapsed() < Duration::from_millis(1400), "a write waited for the merge");
    assert_eq!(segments(dir.path()).len(), 5);
    until(|| segments(dir.path()).len() == 2);
    PAUSE.store(0, Ordering::SeqCst);
    let want = e.take_values();
    drop(e);
    let mut found = Map::new();
    let again = Engine::open_with(dir.path(), Options::default(), &mut |k, v| {
        found.insert(k, v);
        Ok(())
    });
    assert!(again.is_ok() && found == want && !found.contains_key(&70u32.to_be_bytes()[..]));
    assert!(found.contains_key(&b"new"[..]) && found.contains_key(&b"log"[..]));
}

#[test]
fn a_merge_ends_with_the_engine_and_leaves_nothing() {
    let _one = ONE_AT_A_TIME.lock();
    let dir = tempfile::tempdir().unwrap();
    PAUSE.store(60_000, Ordering::SeqCst);
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    four(&e, 0);
    std::thread::sleep(Duration::from_millis(200));
    let start = Instant::now();
    // Everything anew: that needs the room of the merge.
    e.tidy().unwrap();
    assert_eq!(segments(dir.path()).len(), 1);
    four(&e, 9);
    drop(e);
    assert!(start.elapsed() < Duration::from_secs(10));
    PAUSE.store(0, Ordering::SeqCst);
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    until(|| {
        let there = fs::read_dir(dir.path()).unwrap().map(|f| f.unwrap().file_name().into_string().unwrap());
        let there: std::collections::BTreeSet<_> = there.filter(|n| n.starts_with("seg-")).collect();
        there == segments(dir.path()).into_iter().collect()
    });
    assert_eq!(e.get(&(9u32 * 60 + 99).to_be_bytes()), Some(10u32.to_be_bytes().into()));
}

#[test]
fn files_go_when_nobody_reads_them_any_more() {
    let _one = ONE_AT_A_TIME.lock();
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    PAUSE.store(500, Ordering::SeqCst);
    four(&e, 0);
    let frozen = e.freeze().unwrap();
    until(|| segments(dir.path()).len() == 1);
    PAUSE.store(0, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(700));
    assert!(frozen.segments.len() == 4 && frozen.segments.iter().all(|s| dir.path().join(s).exists()));
    let names = frozen.segments.clone();
    drop(frozen);
    // Without another write.
    until(|| names.iter().all(|s| !dir.path().join(s).exists()));
}

#[test]
fn a_merge_of_a_replaced_leader_changes_nothing() {
    let _one = ONE_AT_A_TIME.lock();
    let dir = tempfile::tempdir().unwrap();
    PAUSE.store(500, Ordering::SeqCst);
    let old = Engine::open(dir.path(), Options::default()).unwrap();
    four(&old, 0);
    std::thread::sleep(Duration::from_millis(100));
    PAUSE.store(60_000, Ordering::SeqCst);
    let new = Engine::open(dir.path(), Options::default()).unwrap();
    let before = segments(dir.path());
    until(|| old.status().failed());
    assert_eq!(segments(dir.path()), before);
    new.write(vec![Op::Put(b"x".into(), b"1".into())]).unwrap();
    PAUSE.store(0, Ordering::SeqCst);
    assert_eq!(old.write(vec![]).unwrap_err().to_string(), Error::Fenced.to_string());
}

#[test]
fn segments_of_similar_size_are_merged() {
    for (sizes, most, want) in [
        (&[][..], 8, None),
        (&[64, 64, 64], 8, None),
        (&[64, 64, 64, 64], 8, Some(0)),
        (&[900, 64, 64, 64, 64], 8, Some(1)),
        // Old ones that are much larger stay, until there are too many.
        (&[90_000, 9000, 900, 64], 8, None),
        (&[90_000, 9000, 900, 64], 3, Some(2)),
        (&[64, 64], 1, Some(0)),
        (&[64], 0, None),
    ] {
        assert_eq!(merge_from(sizes, most), want, "{sizes:?}");
    }
    // While there is much room, and when it is too late, nothing special happens.
    for (sizes, spare, want) in [
        (&[100, 64][..], 1000, false),
        (&[100, 64], 400, true),
        (&[100, 64], 150, false),
        // Hardly anything is new.
        (&[1000, 64], 1300, false),
        (&[1000, 200], 1500, true),
        (&[1000, 200], 2000, false),
        (&[100], 150, false),
        (&[], 0, false),
    ] {
        assert_eq!(is_last_chance(sizes, spare, 64), want, "{sizes:?} {spare}");
    }
}

#[test]
fn a_removed_version_cannot_be_published_again() {
    let dir = tempfile::tempdir().unwrap();
    let version = |v: u64| Manifest {
        format: 1,
        version: v,
        epoch: v,
        token: format!("{v}"),
        segments: Vec::new(),
        log: None,
        before: Vec::new(),
    };
    for v in 1..=12 {
        assert!(commit(dir.path(), &version(v)).unwrap());
    }
    let old = dir.path().join(manifest_name(3));
    fs::remove_file(&old).unwrap();
    assert!(!commit(dir.path(), &version(3)).unwrap() && !old.exists());
    assert_eq!(read_manifest(dir.path(), None).unwrap().unwrap().version, 12);
    assert!(commit(dir.path(), &version(13)).unwrap());
}

#[test]
fn data_of_a_newer_version_is_not_called_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = r#"{"format":2,"version":7,"something":[]}"#.to_string();
    let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
    fs::write(dir.path().join(manifest_name(7)), serde_json::to_vec(&checked).unwrap()).unwrap();
    assert!(matches!(read_manifest(dir.path(), None), Err(Error::Newer(2))));
    assert!(matches!(Engine::open(dir.path(), Options::default()), Err(Error::Newer(2))));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn the_times_of_writes_are_limited() {
    let log = |name: &str| Logged { name: name.into(), end: 0, done: false, blind: 0, marks: Vec::new() };
    let mut t = Trail { since: 0, logs: vec![log("a")] };
    // 500 writes per second, for more than an hour.
    for n in 1..=2_000_000u64 {
        if n == 1_000_000 {
            t.logs.push(log("b"));
        }
        assert!(t.grow(n * 2, n * 100));
        assert!(t.marks() <= TRAIL_MARKS);
    }
    for (log, last) in t.logs.iter().zip([999_999u64, 2_000_000]) {
        assert_eq!((log.end, log.marks.last()), (last * 100, Some(&(last * 2, last * 100))));
        assert!(log.marks.windows(2).all(|m| m[0].0 < m[1].0 && m[0].1 < m[1].1));
        // No write gets a time that is too early, or more than a second too late.
        for m in log.marks.windows(2) {
            let first = (m[0].1 / 100 + 1) * 2;
            assert!(m[1].0 == m[1].1 / 50 && m[1].0 - first < 1000);
        }
    }
    // One write per second cannot be thinned out, so it ends at some point.
    let mut t = Trail { since: 0, logs: vec![log("a")] };
    let end = (1..200_000u64).find(|n| !t.grow(n * 1000, *n));
    assert_eq!(end, Some(TRAIL_MARKS as u64 + 1));
}

/// A crash while a manifest is published leaves its draft behind. The next owner removes
/// those that nobody can publish any more, and no others.
#[test]
fn drafts_of_earlier_owners_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    e.write(vec![Op::Put(b"k".into(), b"v".into())]).unwrap();
    drop(e);
    let old = read_manifest(dir.path(), None).unwrap().unwrap();
    let draft = |name: &str, m: Manifest| {
        let manifest = serde_json::to_string(&m).unwrap();
        let checked = Checked { crc: crc32fast::hash(manifest.as_bytes()), manifest };
        fs::write(dir.path().join(name), serde_json::to_vec(&checked).unwrap()).unwrap();
    };
    let next = old.version + 1;
    draft("tmp-earlier", Manifest { version: next, ..old.clone() });
    // Somebody who wanted to claim the directory and did not get to it.
    draft("tmp-claim", Manifest { version: next, epoch: next, ..old.clone() });
    // Somebody who claims it after the next owner.
    draft("tmp-later", Manifest { version: next + 1, epoch: next + 1, ..old.clone() });
    for name in ["tmp-cut", "tmp-cut-long-ago"] {
        fs::write(dir.path().join(name), b"{\"crc\":1,\"mani").unwrap();
    }
    let long_ago = SystemTime::now() - Duration::from_secs(25 * 3600);
    let cut = OpenOptions::new().write(true).open(dir.path().join("tmp-cut-long-ago")).unwrap();
    cut.set_modified(long_ago).unwrap();
    let e = Engine::open(dir.path(), Options::default()).unwrap();
    assert_eq!(e.status().epoch, next);
    let there = |name: &str| dir.path().join(name).exists();
    assert!(!there("tmp-earlier") && !there("tmp-claim") && !there("tmp-cut-long-ago"));
    // The second one may just be being written.
    assert!(there("tmp-later") && there("tmp-cut"));
    assert!(!there(&format!("tmp-{}", e.token())));
    assert_eq!(e.take_values().get(b"k".as_slice()), Some(&b"v".to_vec()));
}

/// Two want the same version, and the faster one removes the draft of the other before that
/// one publishes it. It has lost then, which is no failure of the storage.
#[test]
fn whoever_loses_its_draft_to_a_faster_owner_tries_the_next_version() {
    let dir = tempfile::tempdir().unwrap();
    let (path, first) = (dir.path().to_path_buf(), Arc::new(Mutex::new(None)));
    let faster = first.clone();
    fsio::tests::stand_still("manifest-before-link", move || {
        let drafts = || {
            let names = fs::read_dir(&path).unwrap().map(|f| f.unwrap().file_name());
            names.filter(|n| n.to_string_lossy().starts_with("tmp-")).count()
        };
        assert_eq!(drafts(), 1);
        *faster.lock().unwrap() = Some(Engine::open(&path, Options::default()).unwrap());
        assert_eq!(drafts(), 0);
    });
    let second = Engine::open(dir.path(), Options::default()).unwrap();
    let first = first.lock().unwrap().take().unwrap();
    assert!(second.status().epoch > first.status().epoch);
    assert!(second.is_owner() && !first.is_owner());
    assert!(matches!(first.write(vec![Op::Put(b"k".into(), b"v".into())]), Err(Error::Fenced)));
}
