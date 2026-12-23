use grauri::{Engine, Error, Op, Options};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

fn put(k: &str, v: &str) -> Op {
    Op::Put(k.into(), v.into())
}

fn open(dir: &tempfile::TempDir) -> Result<Engine, Error> {
    Engine::open(dir.path(), Options::default())
}

fn files(dir: &tempfile::TempDir, kind: &str) -> Vec<PathBuf> {
    let mut v: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with(kind))
        .collect();
    v.sort();
    v
}

#[test]
fn survives_reopen_with_deletes() {
    let dir = tempfile::tempdir().unwrap();
    for round in 0..12 {
        let e = open(&dir).unwrap();
        e.write(vec![put("gone", "x"), put(&format!("k{round}"), "v")]).unwrap();
        e.flush().unwrap();
        e.write(vec![Op::Delete("gone".into())]).unwrap();
    }
    let e = open(&dir).unwrap();
    assert_eq!(e.len(), 12);
    assert_eq!(e.get(b"gone"), None);
    assert!(files(&dir, "seg-").len() <= 8);
    assert!(files(&dir, "manifest-").len() <= 10);
}

#[test]
fn concurrent_writers_all_land() {
    let dir = tempfile::tempdir().unwrap();
    let e = Arc::new(open(&dir).unwrap());
    let hs: Vec<_> = (0..16)
        .map(|t| {
            let e = e.clone();
            std::thread::spawn(move || {
                (0..50).for_each(|i| e.write(vec![put(&format!("{t}/{i}"), "v")]).unwrap())
            })
        })
        .collect();
    hs.into_iter().for_each(|h| h.join().unwrap());
    drop(e);
    assert_eq!(open(&dir).unwrap().len(), 800);
}

#[test]
fn second_owner_fences_the_first() {
    let dir = tempfile::tempdir().unwrap();
    let old = open(&dir).unwrap();
    old.write(vec![put("a", "1")]).unwrap();
    let new = open(&dir).unwrap();
    assert_eq!(new.get(b"a"), Some(b"1".to_vec()));
    assert!(matches!(old.write(vec![put("b", "lost")]), Err(Error::Fenced)));
    assert!(matches!(old.flush(), Err(Error::Fenced)));
    assert_eq!(old.get(b"b"), None);
    new.write(vec![put("c", "2")]).unwrap();
    drop((old, new));
    let e = open(&dir).unwrap();
    assert_eq!((e.get(b"b"), e.get(b"c")), (None, Some(b"2".to_vec())));
}

#[test]
fn torn_log_tail_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir).unwrap();
    e.write(vec![put("a", "1")]).unwrap();
    e.write(vec![put("b", "2")]).unwrap();
    drop(e);
    let log = files(&dir, "log-").pop().unwrap();
    let bytes = fs::read(&log).unwrap();
    fs::write(&log, &bytes[..bytes.len() - 1]).unwrap();
    let e = open(&dir).unwrap();
    assert_eq!((e.get(b"a"), e.get(b"b")), (Some(b"1".to_vec()), None));
}

#[test]
fn damage_to_acknowledged_log_data_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir).unwrap();
    e.write(vec![put("a", "1")]).unwrap();
    e.write(vec![put("b", "2")]).unwrap();
    drop(e);
    let log = files(&dir, "log-").pop().unwrap();
    let mut bytes = fs::read(&log).unwrap();
    bytes[25] ^= 1;
    fs::write(&log, bytes).unwrap();
    assert!(matches!(open(&dir), Err(Error::Corrupt(_))));
}

/// A frame as anybody can compute it.
fn frame(durable: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = 0x5653_4631u32.to_le_bytes().to_vec();
    out.extend((payload.len() as u32).to_le_bytes());
    out.extend(durable.to_le_bytes());
    let crc = crc32fast::hash(&[&out[..], payload].concat());
    out.extend(crc.to_le_bytes());
    out.extend(payload);
    out
}

fn put_raw(k: &str, v: &[u8]) -> Vec<u8> {
    let mut out = vec![1];
    out.extend((k.len() as u32).to_le_bytes());
    out.extend((v.len() as u32).to_le_bytes());
    out.extend(k.as_bytes());
    out.extend(v);
    out
}

#[test]
fn stored_values_cannot_pass_for_frames() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir).unwrap();
    e.write(vec![put("a", "1")]).unwrap();
    let forged: Vec<u8> = (0..600).chain([u64::MAX]).flat_map(|durable| frame(durable, b"")).collect();
    e.write(vec![Op::Put("b".into(), forged)]).unwrap();
    drop(e);
    let log = files(&dir, "log-").pop().unwrap();
    let bytes = fs::read(&log).unwrap();
    fs::write(&log, &bytes[..bytes.len() - 1]).unwrap();
    let e = open(&dir).unwrap();
    assert_eq!((e.get(b"a"), e.get(b"b")), (Some(b"1".to_vec()), None));
}

#[test]
fn a_damaged_start_of_a_log_is_reported() {
    for at in 0..20 {
        let dir = tempfile::tempdir().unwrap();
        let e = open(&dir).unwrap();
        e.write(vec![put("a", "1")]).unwrap();
        drop(e);
        let log = files(&dir, "log-").pop().unwrap();
        let mut bytes = fs::read(&log).unwrap();
        bytes[at] ^= 1;
        fs::write(&log, bytes).unwrap();
        assert!(matches!(open(&dir), Err(Error::Corrupt(_))), "byte {at}");
    }
}

#[test]
fn logs_of_older_versions_are_read() {
    let old = |damage: Option<usize>| {
        let dir = tempfile::tempdir().unwrap();
        drop(open(&dir).unwrap());
        let mut bytes = frame(0, &put_raw("a", b"1"));
        bytes.extend(frame(bytes.len() as u64, &put_raw("b", b"2")));
        let whole = bytes.len();
        bytes.extend(&frame(whole as u64, &put_raw("c", b"3"))[..25]);
        if let Some(at) = damage {
            bytes[at] ^= 1;
        }
        fs::write(files(&dir, "log-").pop().unwrap(), bytes).unwrap();
        open(&dir).map(|e| (e.get(b"a"), e.get(b"b"), e.get(b"c")))
    };
    assert_eq!(old(None).unwrap(), (Some(b"1".to_vec()), Some(b"2".to_vec()), None));
    assert!(matches!(old(Some(25)), Err(Error::Corrupt(_))));
}

#[test]
fn every_damaged_segment_byte_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir).unwrap();
    e.write(vec![put("a", "1"), put("b", "2")]).unwrap();
    e.flush().unwrap();
    drop(e);
    let seg = files(&dir, "seg-").pop().unwrap();
    let good = fs::read(&seg).unwrap();
    for i in 0..good.len() {
        let mut bad = good.clone();
        bad[i] ^= 0x10;
        fs::write(&seg, bad).unwrap();
        assert!(matches!(open(&dir), Err(Error::Corrupt(_))), "byte {i} not detected");
        fs::write(&seg, &good[..i]).unwrap();
        assert!(matches!(open(&dir), Err(Error::Corrupt(_))), "cut at {i} not detected");
    }
    fs::write(&seg, &good).unwrap();
    assert_eq!(open(&dir).unwrap().len(), 2);
}

#[test]
fn logs_stay_until_they_are_copied() {
    let dir = tempfile::tempdir().unwrap();
    let e = open(&dir).unwrap();
    let status = e.status();
    e.write(vec![put("before", "1")]).unwrap();
    e.record().unwrap();
    let first = status.trail().unwrap().0;
    let last = first.logs.last().unwrap();
    // It is known that this write was made, but not when.
    assert!(last.blind == last.end && last.marks.is_empty() && first.since > 0);
    for n in 0..8 {
        e.write(vec![put("k", &n.to_string())]).unwrap();
        e.flush().unwrap();
    }
    let (trail, now) = status.trail().unwrap();
    for log in &trail.logs {
        let size = std::fs::metadata(dir.path().join(&log.name)).unwrap().len();
        assert_eq!(size, log.end, "{} is held with all of its contents", log.name);
        assert!(log.marks.iter().all(|m| m.0 <= now + 1 && m.1 <= log.end));
        assert!(log.done == (log.name != trail.logs.last().unwrap().name));
    }
    assert_eq!(files(&dir, "log-").len(), trail.logs.len());
    // Whatever was copied is removed with the next change of the log.
    status.copied(&trail.logs.last().unwrap().name, 0);
    e.write(vec![put("k", "9")]).unwrap();
    e.flush().unwrap();
    assert!(files(&dir, "log-").len() <= 4);
    // Nobody copies: they are given up in the end.
    for n in 0..20 {
        e.write(vec![put("k", &n.to_string())]).unwrap();
        e.flush().unwrap();
    }
    assert!(status.trail().is_none() && files(&dir, "log-").len() <= 4);
    // A copy that was still going on ends after that.
    status.copied(&trail.logs[0].name, 5);
    assert!(status.waiting().is_none());
    e.write(vec![put("after", "1")]).unwrap();
    e.flush().unwrap();
    e.record().unwrap();
    status.copied(&trail.logs[0].name, 5);
    assert!(status.waiting().is_some());
    drop(e);
    assert_eq!(open(&dir).unwrap().get(b"k"), Some(b"19".to_vec()));
}
