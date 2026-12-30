//! A standby whose cache is damaged, or that reads what it cannot apply.
use grauri::collection::SearchParams;
use grauri::db::{Db, Mode, Update};
use grauri::follow::Beat;
use grauri::ha::{Ha, Settings};
use grauri::types::{Point, PointId, Vector};
use grauri::{Engine, Op, Options};
use serde_json::json;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn join(dir: &Path, name: &str) -> Arc<Db> {
    // Long enough that nobody takes over in between.
    join_for(dir, name, Duration::from_secs(60))
}

/// `timeout` is the silence after which it takes over.
fn join_for(dir: &Path, name: &str, timeout: Duration) -> Arc<Db> {
    let (address, grpc) = (format!("{name}:1"), format!("{name}:2"));
    let ha = Ha::new(Settings { address, grpc, timeout });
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

/// The key of a point in the collection with this number.
fn key(number: u64, i: u64) -> Vec<u8> {
    let mut k = b"p/".to_vec();
    k.extend_from_slice(&number.to_be_bytes());
    PointId::Num(i).key(&mut k);
    k
}

/// A point as it is in the log.
fn stored(number: u64, i: u64) -> Op {
    let p = Point {
        id: PointId::Num(i),
        payload: Default::default(),
        vectors: vec![(String::new(), Vector::Dense(vector(i)))],
    };
    Op::Put(key(number, i), p.encode())
}

/// Settings as they are in the log.
fn settings(name: &str, number: u64, distance: &str) -> Op {
    let meta = json!({"number": number, "config": {"vectors": {"size": 8, "distance": distance}}});
    Op::Put(format!("m/collection/{name}").into(), meta.to_string().into())
}

/// Ends the signs of life, also when the test fails.
struct Ends<'a>(&'a AtomicBool);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// The leader writes `what`, which this version cannot apply, and is silent then. Later it writes
/// `undo`, which removes that.
fn refuses(what: Vec<Op>, undo: Op) {
    let is_point = |k: &[u8]| k.starts_with(b"p/");
    let points = what.iter().filter(|op| matches!(op, Op::Put(k, _) if is_point(k))).count();
    let dir = tempfile::tempdir().unwrap();
    // A leader of another version: it writes its log without asking this one.
    let leader = Engine::open(dir.path(), Options::default()).unwrap();
    leader.write(vec![settings("c", 1, "Dot"), stored(1, 0)]).unwrap();
    let (silent, over) = (AtomicBool::new(false), AtomicBool::new(false));
    std::thread::scope(|s| {
        let _ends = Ends(&over);
        s.spawn(|| {
            for count in 1.. {
                if over.load(SeqCst) {
                    return;
                }
                if !silent.load(SeqCst) {
                    Beat { count, ..Beat::default() }.write(dir.path()).unwrap();
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        let silence = Duration::from_secs(2);
        let standby = join_for(dir.path(), "b", silence);
        let state = || standby.ha.as_ref().unwrap().state();
        leader.write(vec![stored(1, 1)]).unwrap();
        wait("the standby follows", || count(&standby) == 2);
        assert!(state().ready && !state().leading);
        what.into_iter().for_each(|op| leader.write(vec![op]).unwrap());
        // The leader is silent for longer than the standby waits.
        silent.store(true, SeqCst);
        std::thread::sleep(silence * 3);
        let now = state();
        assert!(!now.ready && !now.leading, "ready: {}, leading: {}", now.ready, now.leading);
        // Nobody has taken the directory away, and every point is still in it.
        leader.write(vec![stored(1, 2)]).unwrap();
        assert_eq!(leader.take_values().keys().filter(|k| is_point(k)).count(), 3 + points);
        // It loads and follows again once that is possible.
        silent.store(false, SeqCst);
        leader.write(vec![undo]).unwrap();
        wait("the standby does not come back", || state().ready && count(&standby) == 3);
        assert!(!state().leading);
    });
}

#[test]
fn a_standby_that_refuses_settings_is_not_ready_and_never_leads() {
    // As the next leader, it would remove the points that belong to them.
    let what = [settings("later", 2, "Nearness")].into_iter().chain((0..5).map(|i| stored(2, i)));
    refuses(what.collect(), Op::Delete(b"m/collection/later".to_vec()));
}

#[test]
fn a_standby_that_cannot_read_a_point_is_not_ready_and_never_leads() {
    refuses(vec![Op::Put(key(1, 7), b"no point".to_vec())], Op::Delete(key(1, 7)));
}

/// Every try reads from the storage that the leader writes to.
#[test]
fn a_standby_that_cannot_load_waits_longer_after_every_try() {
    let dir = tempfile::tempdir().unwrap();
    let (data, log) = (dir.path().join("data"), dir.path().join("log"));
    let leader = Engine::open(&data, Options::default()).unwrap();
    leader.write(vec![settings("c", 1, "Nearness")]).unwrap();
    let mut standby = Command::new(env!("CARGO_BIN_EXE_grauri"))
        .env("GRAURI_DATA", &data)
        .env("GRAURI_ADDRESS", "127.0.0.1:0")
        .env("GRAURI_GRPC_ADDRESS", "127.0.0.1:0")
        .env("GRAURI_ADVERTISE", "127.0.0.1")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_secs(6));
    let runs = standby.try_wait().unwrap().is_none();
    standby.kill().unwrap();
    standby.wait().unwrap();
    let text = std::fs::read_to_string(&log).unwrap();
    // At 0, 0.3, 0.9, 2.1 and 4.5 seconds.
    let tries = text.matches("trying again").count();
    assert!(runs && (3..=5).contains(&tries), "{tries} tries: {text}");
}

/// Hands out a snapshot and waits before the last part until it is told to go on.
struct Slow<'a> {
    rest: &'a [u8],
    last: usize,
    reached: Sender<()>,
    go: Receiver<()>,
}

impl std::io::Read for Slow<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.last > 0 && self.rest.len() == self.last {
            self.last = 0;
            let _ = self.reached.send(());
            let _ = self.go.recv();
        }
        let n = buf.len().min(self.rest.len() - self.last);
        let (now, rest) = self.rest.split_at(n);
        buf[..n].copy_from_slice(now);
        self.rest = rest;
        Ok(n)
    }
}

#[test]
fn points_that_come_before_their_settings_do_not_make_a_standby_load_again() {
    let dir = tempfile::tempdir().unwrap();
    let leader = join(dir.path(), "a");
    let standby = join(dir.path(), "b");
    leader.create("c", json!({"vectors": {"size": 8, "distance": "Dot"}})).unwrap();
    put(&leader, 0..2500);
    wait("the standby has the points", || count(&standby) == 2500);
    let mut snapshot = Vec::new();
    leader.export(Some("c"), &mut snapshot).unwrap();
    // Loading again would make a new one.
    let before = standby.get("c").unwrap();
    let same = || Arc::ptr_eq(&before, &standby.get("c").unwrap());
    let ready = || standby.ha.as_ref().unwrap().state().ready;
    let points = |name: &str| standby.get(name).map_or(0, |c| c.parts[0].read().len());
    // A restore writes the points first, and the settings when it is complete.
    std::thread::scope(|s| {
        let ((reached, here), (go, went)) = (channel(), channel());
        let mut slow = Slow { rest: &snapshot, last: snapshot.len() / 10, reached, go: went };
        let leader = &leader;
        let running = s.spawn(move || leader.import(Some("d"), false, &mut slow));
        here.recv().unwrap();
        // By now the standby has read points of a collection that it does not know.
        std::thread::sleep(Duration::from_millis(500));
        assert!(standby.get("d").is_err() && ready() && same());
        go.send(()).unwrap();
        assert_eq!(running.join().unwrap().unwrap(), ["d"]);
    });
    wait("the standby has the restored collection", || points("d") == 2500);
    // The same over a collection that exists: its old points are removed after the new settings.
    assert_eq!(leader.import(Some("d"), true, &mut &snapshot[..]).unwrap(), ["d"]);
    // One that fails in the middle removes what it has written.
    assert!(leader.import(Some("e"), false, &mut &snapshot[..snapshot.len() * 9 / 10]).is_err());
    assert!(leader.delete("d").unwrap());
    put(&leader, 2500..2501);
    wait("the standby goes on", || count(&standby) == 2501 && standby.get("d").is_err());
    assert!(ready() && same(), "the standby has loaded again");
    assert!(standby.get("e").is_err());
}
