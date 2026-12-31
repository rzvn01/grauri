//! The stored search index while the server runs.
use grauri::collection::SearchParams;
use grauri::db::{Db, Mode, Selector, Update};
use grauri::types::{Point, PointId, Vector};
use serde_json::json;
use std::path::Path;
use std::time::{Duration, Instant};

fn vector(i: u64) -> Vec<f32> {
    let mut x = i.wrapping_add(7).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
    };
    (0..16).map(|_| next()).collect()
}

fn files(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("index")).map_or(0, |d| d.count())
}

fn wait(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn finds_itself(db: &Db, i: u64) -> bool {
    let c = db.get("c").unwrap();
    let inner = c.parts[0].read();
    let none = Default::default();
    let q = Vector::Dense(vector(i));
    let hits = inner.search("", &q, 1, &inner.allowed(None, &none, None), SearchParams::default());
    inner.id(hits.unwrap()[0].0) == PointId::Num(i)
}

/// Size of the stored index.
fn stored(dir: &Path) -> u64 {
    let files = std::fs::read_dir(dir.join("index")).into_iter().flatten().flatten();
    files.filter_map(|f| f.metadata().ok()).map(|m| m.len()).sum()
}

#[test]
fn the_index_stays_when_most_points_go_and_is_stored_again() {
    const ALL: u64 = 40_000;
    const LEFT: usize = 12_000;
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let config =
        json!({"vectors": {"size": 16, "distance": "Euclid"}, "hnsw_config": {"full_scan_threshold": 1}});
    db.create("c", config).unwrap();
    for from in (0..ALL).step_by(1000) {
        let one = |i| Point {
            id: PointId::Num(i),
            payload: Default::default(),
            vectors: vec![(String::new(), Vector::Dense(vector(i)))],
        };
        let points = (from..from + 1000).map(one).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    }
    let indexed = |db: &Db| db.get("c").unwrap().parts[0].read().indexed();
    wait("everything is in the index", || indexed(&db) == ALL as usize);
    wait("the index is stored", || files(dir.path()) == 1);
    // It is stored several times while it grows.
    let mut before = 0;
    while before != stored(dir.path()) || before == 0 {
        before = stored(dir.path());
        std::thread::sleep(Duration::from_secs(2));
    }
    let gone = (0..ALL).filter(|i| i % 10 > 2).map(PointId::Num).collect();
    db.update("c", Update::Delete(Selector::Ids(gone))).unwrap();
    // The search index is complete all the time, also at the moment at which the points leave.
    wait("the room is given back", || {
        let c = db.get("c").unwrap();
        let inner = c.parts[0].read();
        assert!(inner.indexed() >= LEFT, "{} are left in the index", inner.indexed());
        inner.slots() == LEFT
    });
    assert!((0..ALL).filter(|i| i % 10 < 3).step_by(37).all(|i| finds_itself(&db, i)));
    let small = |size: u64| size > 0 && size < before / 2;
    wait(&format!("a smaller index is stored, the last one had {before} bytes"), || {
        small(stored(dir.path()))
    });
    drop(db);
    let db = Db::open(dir.path()).unwrap();
    wait("the index is there again", || indexed(&db) == LEFT);
    assert!((0..ALL).filter(|i| i % 10 < 3).step_by(37).all(|i| finds_itself(&db, i)));
}
