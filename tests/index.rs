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

#[test]
fn a_stored_index_goes_when_it_lost_too_much() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let config =
        json!({"vectors": {"size": 16, "distance": "Euclid"}, "hnsw_config": {"full_scan_threshold": 1}});
    db.create("c", config).unwrap();
    for from in (0..12_000).step_by(1000) {
        let one = |i| Point {
            id: PointId::Num(i),
            payload: Default::default(),
            vectors: vec![(String::new(), Vector::Dense(vector(i)))],
        };
        let points = (from..from + 1000).map(one).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    }
    wait("the index is stored", || files(dir.path()) == 1);
    let gone = (0..12_000).filter(|i| i % 10 > 2).map(PointId::Num).collect();
    db.update("c", Update::Delete(Selector::Ids(gone))).unwrap();
    wait("the file is removed", || files(dir.path()) == 0);
    assert!((0..12_000).filter(|i| i % 10 < 3).step_by(37).all(|i| finds_itself(&db, i)));
    drop(db);
    let db = Db::open(dir.path()).unwrap();
    wait("there is a new index", || db.get("c").unwrap().parts[0].read().indexed() == 3600);
    assert!((0..12_000).filter(|i| i % 10 < 3).step_by(37).all(|i| finds_itself(&db, i)));
}
