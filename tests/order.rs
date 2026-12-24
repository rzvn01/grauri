//! Many clients change the same points at the same time. Afterwards the memory of the leader, a
//! standby and a restart agree with each other and with every answer.
use grauri::db::Db;
use grauri::ha::{Ha, Settings};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::atomic::Ordering::SeqCst;
use std::sync::Arc;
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
        let index = json!({"field_name": "g", "field_schema": "integer"});
        c.send("PUT", "collections/c/index", &index);
        c.send("PATCH", "collections/c", &json!({"metadata": {"n": n}, "hnsw_config": {"m": 8 + n % 2}}));
        c.send("DELETE", "collections/c/index/g", &Value::Null);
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

#[test]
fn leader_standby_and_restart_agree_with_every_answer() {
    // Without a slow storage, hardly any writes would meet.
    std::env::set_var("GRAURI_SYNC_DELAY_MS", "2");
    std::env::set_var("GRAURI_DIVIDE", "1");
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
