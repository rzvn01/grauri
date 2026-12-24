//! Many clients change the same points at the same time. Afterwards the memory of the leader, a
//! standby and a restart agree with each other and with every answer.
use grauri::access::Access;
use grauri::api;
use grauri::db::Db;
use grauri::ha::{Ha, Settings};
use grauri::types::ApiError;
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

mod world;
use world::{until, Client, Direct, Stop, World, OWN};

/// Settings and snapshots need a moment at which no change is on its way.
fn interrupt(world: &World, db: &Arc<Db>) {
    let _stop = Stop(world);
    let mut c = Direct(db.clone());
    let place = tempfile::tempdir().unwrap();
    let copy = Db::open(place.path()).unwrap();
    for n in 0.. {
        if world.stopped() {
            return;
        }
        world.settings(n, &mut c);
        let before: Vec<u64> = world.fields.iter().map(|f| f.load(SeqCst)).collect();
        let mut raw = Vec::new();
        db.export(Some("c"), &mut raw).unwrap();
        copy.import(Some("c"), true, &mut &raw[..]).unwrap();
        for p in Direct(copy.clone()).points(&OWN.collect::<Vec<_>>()).values() {
            for (client, n) in before.iter().enumerate() {
                let found = p["payload"][format!("p{client}")].as_u64().unwrap_or(0);
                assert!(found >= *n, "the snapshot has {found} of client {client}, not {n}");
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn join(dir: &Path, name: &str) -> Arc<Db> {
    let (address, grpc) = (format!("{name}:1"), format!("{name}:2"));
    // Nobody takes over in between.
    let ha = Ha::new(Settings { address, grpc, timeout: Duration::from_secs(120) });
    Db::join(dir, Arc::new(ha), name).unwrap()
}

fn prepare() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // Without a slow storage, hardly any writes would meet.
        std::env::set_var("GRAURI_SYNC_DELAY_MS", "2");
        // New logs, segments and merges all the time.
        std::env::set_var("GRAURI_FLUSH_BYTES", "100000");
        std::env::set_var("GRAURI_DIVIDE", "1");
    });
}

#[test]
fn leader_standby_and_restart_agree_with_every_answer() {
    prepare();
    // The instances go on until the process ends, so the directories stay as long.
    let dirs = [0, 1, 2].map(|_| tempfile::tempdir().unwrap());
    for (dir, (seed, parts)) in dirs.iter().zip([(1, 1), (2, 1), (3, 8)]) {
        let (leader, standby) = (join(dir.path(), "a"), join(dir.path(), "b"));
        let clients = 12;
        let world = World::new(clients, parts, &mut Direct(leader.clone()));
        std::thread::scope(|s| {
            let (world, leader) = (&world, &leader);
            for me in 0..clients {
                s.spawn(move || world.work(me, seed, &mut Direct(leader.clone())));
            }
            s.spawn(move || world.watch(&mut Direct(leader.clone())));
            s.spawn(move || interrupt(world, leader));
            let end = Instant::now() + Duration::from_secs(6);
            while Instant::now() < end && !world.stopped() {
                std::thread::sleep(Duration::from_millis(20));
            }
            world.stop.store(true, SeqCst);
        });
        let all = Direct(leader.clone()).dump();
        world.judge(&all);
        let mut follows = Direct(standby.clone());
        until("the standby has something else", 20, || {
            standby.get("c").is_ok() && follows.dump() == all
        });
        let again = Db::open(dir.path()).unwrap();
        assert!(Direct(again).dump() == all, "a restart finds something else");
    }
}

/// Whoever writes before the replacement is lost with the old points, whoever writes after it is
/// in the new collection, and nothing is in between.
#[test]
fn a_collection_is_replaced_while_others_write_to_it() {
    prepare();
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let mut c = Direct(db.clone());
    c.send("PUT", "collections/c", &json!({"vectors": {}}));
    let kept: Vec<u64> = (1..=10).collect();
    c.put(json!({}), &kept, &json!({"kept": true}), &json!({}));
    let mut raw = Vec::new();
    db.export(Some("c"), &mut raw).unwrap();
    let (clock, next, stop) = (AtomicU64::new(1), AtomicU64::new(100), AtomicBool::new(false));
    let written = Mutex::new(Vec::new());
    let now = || clock.fetch_add(1, SeqCst);
    let last = std::thread::scope(|s| {
        for _ in 0..6 {
            s.spawn(|| {
                while !stop.load(SeqCst) {
                    let (id, start) = (next.fetch_add(1, SeqCst), now());
                    let body = json!({"points": [{"id": id, "vector": {}, "payload": {"n": id}}]});
                    match api::handle(&db, &Access::Full, "PUT", &["collections", "c", "points"], &[], body) {
                        Ok(_) => written.lock().unwrap().push((id, start, now())),
                        // It waited for the old collection.
                        Err(ApiError::NotFound(_)) => {}
                        Err(e) => panic!("{e:?}"),
                    }
                }
            });
        }
        let mut last = (0, 0);
        for _ in 0..30 {
            std::thread::sleep(Duration::from_millis(15));
            let start = now();
            let done = db.import(Some("c"), true, &mut &raw[..]);
            last = (start, now());
            if done.is_err() {
                stop.store(true, SeqCst);
                done.unwrap();
            }
        }
        std::thread::sleep(Duration::from_millis(100));
        stop.store(true, SeqCst);
        last
    });
    let all = c.dump();
    assert!(kept.iter().all(|id| all.contains_key(id)));
    let written = written.into_inner().unwrap();
    let (mut before, mut after) = (0, 0);
    for (id, start, end) in &written {
        if *end < last.0 {
            assert!(!all.contains_key(id), "{id} belongs to a collection that was replaced");
            before += 1;
        } else if *start > last.1 {
            assert!(all.contains_key(id), "{id} is lost");
            after += 1;
        }
    }
    assert!(before > 0 && after > 0, "{before} before, {after} after");
    assert!(all.keys().filter(|id| **id >= 100).all(|id| written.iter().any(|w| w.0 == *id)));
    drop((c, db));
    let again = Db::open(dir.path()).unwrap();
    assert!(Direct(again).dump() == all, "a restart finds something else");
}
