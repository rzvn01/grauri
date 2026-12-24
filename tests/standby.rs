//! A standby whose cache is damaged.
use grauri::collection::SearchParams;
use grauri::db::{Db, Mode, Update};
use grauri::ha::{Ha, Settings};
use grauri::types::{Point, PointId, Vector};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn join(dir: &Path, name: &str) -> Arc<Db> {
    let (address, grpc) = (format!("{name}:1"), format!("{name}:2"));
    // Long enough that nobody takes over in between.
    let ha = Ha::new(Settings { address, grpc, timeout: Duration::from_secs(60) });
    Db::join(dir, Arc::new(ha), name).unwrap()
}

fn put(db: &Db, ids: std::ops::Range<u64>) {
    let one = |i| Point {
        id: PointId::Num(i),
        payload: Default::default(),
        vectors: vec![(String::new(), Vector::Dense(vector(i)))],
    };
    let points = ids.map(one).collect();
    db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
}

fn vector(i: u64) -> Vec<f32> {
    (0..8).map(|d| ((i * 31 + d * 7) % 101) as f32 - 50.0).collect()
}

fn count(db: &Db) -> usize {
    db.get("c").map_or(0, |c| c.parts[0].read().len())
}

fn wait(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn damage(cache: &Path) {
    for f in std::fs::read_dir(cache).unwrap().flatten() {
        let mut raw = std::fs::read(f.path()).unwrap();
        raw.iter_mut().step_by(9).for_each(|b| *b ^= 1);
        std::fs::write(f.path(), raw).unwrap();
    }
}

fn bits(db: &Db) -> String {
    db.get("c").unwrap().config.read()["quantization_config"].to_string()
}

#[test]
fn a_damaged_cache_stops_neither_a_standby_nor_a_change() {
    let dir = tempfile::tempdir().unwrap();
    let leader = join(dir.path(), "a");
    let standby = join(dir.path(), "b");
    let vectors = json!({"size": 8, "distance": "Dot"});
    let codes = |kind: &str| json!({"scalar": {"type": kind}});
    leader.create("c", json!({"vectors": vectors, "quantization_config": codes("int8")})).unwrap();
    put(&leader, 0..3000);
    wait("the standby has the points", || count(&standby) == 3000);
    damage(&dir.path().join("cache/b"));
    leader.change_settings("c", &json!({"quantization_config": {"binary": {}}})).unwrap();
    put(&leader, 3000..3001);
    wait("the standby goes on", || count(&standby) == 3001 && bits(&standby).contains("binary"));
    let c = standby.get("c").unwrap();
    let inner = c.parts[0].read();
    let none = Default::default();
    let q = Vector::Dense(vector(7));
    let hits = inner.search("", &q, 3, &inner.allowed(None, &none, None), SearchParams::default()).unwrap();
    assert_eq!(hits.len(), 3);
    for i in 0..3001 {
        let slot = inner.slot(PointId::Num(i)).unwrap();
        assert_eq!(inner.vector(slot, ""), Some(Vector::Dense(vector(i))));
    }
    drop(inner);

    // On the leader, a setting that cannot be carried out is not stored either.
    damage(&dir.path().join("cache/a"));
    let new = json!({"quantization_config": codes("int8")});
    let change = std::panic::AssertUnwindSafe(|| leader.change_settings("c", &new));
    let refused = std::panic::catch_unwind(change).expect("it is an error, not a panic");
    assert!(refused.is_err());
    assert!(bits(&leader).contains("binary"));
    put(&leader, 3001..3002);
    wait("changes go on", || count(&standby) == 3002);
    assert!(bits(&standby).contains("binary"));
}
