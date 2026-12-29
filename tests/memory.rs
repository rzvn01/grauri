//! Settings when memory is short. The limit is one for the whole process.
use grauri::db::{Db, Mode, Update};
use grauri::types::{ApiError, Point, PointId, Vector};
use grauri::{memory, Error};
use serde_json::json;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MB: usize = 1 << 20;
const LIMIT: usize = 240 * MB;

fn trim() {
    // SAFETY: only returns free memory.
    unsafe { libc::malloc_trim(0) };
}

/// One after the other and in one thread: the allocator of the tests keeps an area for each thread,
/// and what is left in one of them would count for the next test.
#[test]
fn settings_and_writes_when_memory_is_short() {
    memory::start(Some(LIMIT), trim);
    only_as_many_payloads_go_to_memory_as_fit();
    trim();
    settings_that_need_nothing_are_always_accepted();
    trim();
    writes_on_their_way_together_do_not_use_up_the_memory();
}

/// Two collections with so many MB of payloads in files, just opened.
fn payloads(dir: &Path, mb: u64) -> Arc<Db> {
    let db = Db::open(dir).unwrap();
    for name in ["a", "b"] {
        db.create(name, json!({"vectors": {}, "on_disk_payload": true})).unwrap();
        for i in 0..mb {
            let payload = serde_json::from_value(json!({"t": format!("{i}").repeat(MB / 2)})).unwrap();
            let points = vec![Point { id: PointId::Num(i), payload, vectors: vec![] }];
            db.update(name, Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
        }
    }
    drop(db);
    trim();
    let db = Db::open(dir).unwrap();
    memory::give_back();
    db
}

fn is_memory(r: &Result<(), ApiError>) -> bool {
    matches!(r, Err(ApiError::Storage(Error::Memory(..))))
}

fn only_as_many_payloads_go_to_memory_as_fit() {
    let here = json!({"on_disk_payload": false});
    for together in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = payloads(dir.path(), 100);
        let done: Vec<_> = if together {
            std::thread::scope(|s| {
                let all = ["a", "b"].map(|n| {
                    let (db, here) = (&db, &here);
                    s.spawn(move || db.change_settings(n, here))
                });
                all.into_iter().map(|t| t.join().unwrap()).collect()
            })
        } else {
            ["a", "b"].iter().map(|n| db.change_settings(n, &here)).collect()
        };
        assert_eq!(done.iter().filter(|r| r.is_ok()).count(), 1, "{done:?}");
        assert_eq!(done.iter().filter(|r| is_memory(r)).count(), 1, "{done:?}");
        drop(db);
        trim();
        // A start has to work with what was stored.
        let db = Db::open(dir.path()).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(memory::used() < LIMIT - memory::reserve(LIMIT) + 10 * MB, "{} MB", memory::used() / MB);
        drop(db);
    }
}

fn settings_that_need_nothing_are_always_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create("c", json!({"vectors": {"size": 1024, "distance": "Dot"}, "hnsw_config": {"m": 0}})).unwrap();
    for from in (0..20_000).step_by(1000) {
        let one = |i| Point {
            id: PointId::Num(i),
            payload: Default::default(),
            vectors: vec![(String::new(), Vector::Dense(vec![i as f32; 1024]))],
        };
        let points = (from..from + 1000).map(one).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    }
    memory::give_back();
    // The indexer may give memory back at any time.
    let mut ballast: Vec<Vec<u8>> = Vec::new();
    while !memory::lacks(0) {
        ballast.push(vec![1; 4 * MB]);
        std::thread::sleep(Duration::from_millis(25));
    }
    db.change_settings("c", &json!({"metadata": {"a": 1}})).unwrap();
    db.change_settings("c", &json!({"vectors": {"": {"on_disk": true}}})).unwrap();
    let c = db.get("c").unwrap();
    assert!(c.parts[0].read().compressed(""));
    // The other way round, more is needed.
    let back = json!({"vectors": {"": {"on_disk": false}}});
    while memory::short(0).is_none() {
        ballast.push(vec![1; 4 * MB]);
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(is_memory(&db.change_settings("c", &back)));
    drop(ballast);
}

fn writes_on_their_way_together_do_not_use_up_the_memory() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create("c", json!({"vectors": {}})).unwrap();
    memory::give_back();
    let written = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for client in 0..16u64 {
            let (db, written) = (&db, &written);
            s.spawn(move || {
                for id in (0..1000).map(|n| client * 1000 + n) {
                    let payload = serde_json::from_value(json!({"t": "x".repeat(MB)})).unwrap();
                    let points = vec![Point { id: PointId::Num(id), payload, vectors: vec![] }];
                    let r = db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None });
                    assert!(memory::used() < LIMIT, "{} MB", memory::used() / MB);
                    match r {
                        Ok(_) => written.lock().unwrap().push(id),
                        Err(ApiError::Storage(Error::Memory(..))) => return,
                        Err(e) => panic!("{e:?}"),
                    }
                }
                panic!("never refused");
            });
        }
    });
    let written = written.into_inner().unwrap();
    assert!(written.len() > 20, "refused after {} MB", written.len());
    drop(db);
    trim();
    let db = Db::open(dir.path()).unwrap();
    let c = db.get("c").unwrap();
    let all = c.parts[0].read();
    assert!(all.len() == written.len() && written.iter().all(|id| all.slot(PointId::Num(*id)).is_some()));
}
