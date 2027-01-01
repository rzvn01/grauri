use super::indexer::{index_all_parts, payloads, Tried};
use super::*;
use crate::access::Access;
use crate::fsio;
use crate::ha::Settings;
use std::os::unix::fs::FileExt;
use std::sync::atomic::Ordering::SeqCst;

/// The file comes from a client. If it names the parts of another collection, nothing happens
/// to them.
#[test]
fn a_snapshot_gets_parts_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let _ = db.cells.set(Cells::here(&db, 3));
    db.create("c", json!({"vectors": {}, "shard_number": 3})).unwrap();
    let point = |n| Point { id: PointId::Num(n), payload: Default::default(), vectors: Vec::new() };
    let points = (0..50).map(point).collect();
    db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    let mut raw = Vec::new();
    db.export(Some("c"), &mut raw).unwrap();
    let mut rest = &raw[..];
    let (kind, settings) = frame::read(&mut rest).unwrap().unwrap();
    let mut settings: Value = serde_json::from_slice(&settings).unwrap();
    assert!(settings["placed"].is_null());
    let placed = db.find("c").unwrap().placed.clone().unwrap();
    settings["placed"] = placed.json(&placed.cells());
    let forged = |settings: &Value| {
        let mut raw = Vec::new();
        frame::encode(&mut raw, kind, &serde_json::to_vec(settings).unwrap()).unwrap();
        raw.extend(rest);
        raw
    };
    let count = |name: &str| db.find(name).unwrap().read().count(None);
    db.import(Some("x"), false, &mut &forged(&settings)[..]).unwrap();
    assert_eq!((count("x"), db.parts_held()), (50, 6));
    assert!(db.delete("x").unwrap());
    assert_eq!((count("c"), db.parts_held()), (50, 3));
    // If the file asks for more parts than there can be, the settings say how many there are.
    settings["config"]["shard_number"] = json!(64);
    db.import(Some("y"), false, &mut &forged(&settings)[..]).unwrap();
    let y = db.find("y").unwrap();
    let meta: Value = read_json(&y.meta()).unwrap();
    assert_eq!((count("y"), y.placed.as_ref().unwrap().count()), (50, parts::MOST));
    assert_eq!(meta["config"]["shard_number"], json!(parts::MOST));
}

/// Changes of a part wait while a page for a snapshot is read, so one from files is short.
#[test]
fn pages_from_files_are_short() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let _ = db.cells.set(Cells::here(&db, 2));
    db.create("c", json!({"vectors": {}, "shard_number": 2, "on_disk_payload": true})).unwrap();
    let fill = json!({"fill": "x".repeat(1000)});
    let payload = fill.as_object().unwrap();
    let point = |n| Point { id: PointId::Num(n), payload: payload.clone(), vectors: Vec::new() };
    let points = (0..1500).map(point).collect();
    db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    let placed = db.find("c").unwrap().placed.clone().unwrap();
    let (cells, mut found) = (db.cells.get().unwrap(), Vec::new());
    for i in 0..2 {
        let part = db.hidden(&placed.name(i)).unwrap();
        payloads(&part.parts[0]);
        assert!(part.parts[0].read().in_files());
        let mut after = None;
        loop {
            let rows = cells.rows(&placed, i, after, 1000).unwrap();
            assert!(rows.len() <= 200, "{}", rows.len());
            let Some((last, _)) = rows.last() else { break };
            after = Some(*last);
            found.extend(rows.into_iter().map(|r| r.0));
        }
    }
    found.sort_unstable();
    assert!(found == (0..1500).map(PointId::Num).collect::<Vec<_>>());
}

/// A second snapshot of a collection in parts does not wait for ever, and one of everything
/// is complete also if such a collection goes away before it is read.
#[test]
fn a_snapshot_waits_for_its_turn_and_begins_again() {
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let [db, other] = [0, 1].map(|i| Db::open(dirs[i].path()).unwrap());
    let _ = db.cells.set(Cells::here(&db, 3));
    db.create("c", json!({"vectors": {}, "shard_number": 3})).unwrap();
    db.create("one", json!({"vectors": {}, "shard_number": 1})).unwrap();
    let placed = db.find("c").unwrap().placed.clone().unwrap();
    let held = placed.settings.lock();
    let late = db.export(Some("c"), &mut std::io::sink());
    assert!(matches!(late, Err(ApiError::Conflict(m)) if m.contains("`c`")));
    let files = || std::fs::read_dir(&db.snapshots).into_iter().flatten().flatten().count();
    let made = std::thread::scope(|s| {
        let made = s.spawn(|| crate::snapshot::create(&db, None));
        until("the file has begun", || files() > 0);
        // By now, it waits for the collection.
        std::thread::sleep(Duration::from_millis(300));
        assert!(db.delete("c").unwrap());
        drop(held);
        made.join().unwrap().unwrap()
    });
    assert_eq!(files(), 1, "nothing is left of the first try");
    let raw = std::fs::read(db.snapshots.join(made["name"].as_str().unwrap())).unwrap();
    assert_eq!(other.import(None, false, &mut &raw[..]).unwrap(), ["one"]);
}

fn until(what: &str, done: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

type Fault = Box<dyn FnOnce() -> std::io::Result<()> + Send>;

/// Holds up every sync of the log until the test lets it go.
#[derive(Default)]
struct Storage {
    begun: AtomicUsize,
    allowed: AtomicUsize,
    /// What happens at the next sync that goes on.
    fault: Mutex<Option<Fault>>,
}

impl Storage {
    fn of(db: &Db) -> Arc<Storage> {
        let storage = Arc::new(Storage::default());
        let own = storage.clone();
        fsio::tests::on_sync(db.dir(), move || {
            let number = own.begun.fetch_add(1, SeqCst) + 1;
            until("nobody lets the sync go on", || own.allowed.load(SeqCst) >= number);
            own.fault.lock().take().map_or(Ok(()), |f| f())
        });
        storage
    }

    /// Waits until so many syncs have begun.
    fn begins(&self, number: usize) {
        until("no sync begins", || self.begun.load(SeqCst) >= number);
    }

    fn allow(&self, more: usize) {
        self.allowed.fetch_add(more, SeqCst);
    }
}

/// Many clients fill the disk together. Nothing is lost, and there is room again after some
/// points were deleted.
#[test]
fn a_full_disk_is_noticed_before_many_writers_fill_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let total = 400 << 20;
    let most = Arc::new(AtomicU64::new(0));
    let seen = most.clone();
    fsio::tests::pretend_room(dir.path(), move |dir| {
        let used = fsio::tests::size(dir);
        seen.fetch_max(used, SeqCst);
        (total - used.min(total), total)
    });
    let write = |db: &Db, id: u64| {
        let points = json!([{"id": id, "vector": {}, "payload": {"by": id, "t": "x".repeat(1 << 20)}}]);
        send(db, "PUT", "collections/c/points", json!({"points": points}))
    };
    let written = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for client in 0..16 {
            let (db, write, written) = (&db, &write, &written);
            s.spawn(move || {
                for id in (0..1000).map(|n| client * 1000 + n) {
                    match write(db, id) {
                        Ok(_) => written.lock().push(id),
                        Err(ApiError::Storage(Error::Full(_))) => return,
                        Err(e) => panic!("{e:?}"),
                    }
                }
                panic!("never refused");
            });
        }
    });
    let used = most.load(SeqCst);
    assert!(used < total, "{} MB were written", used >> 20);
    let written = written.into_inner();
    assert!(written.len() > 60, "refused after {} MB", written.len());
    drop(db);
    let db = opened(dir.path());
    let there: Vec<u64> = {
        let c = db.find("c").unwrap();
        let parts = c.read();
        written.iter().copied().filter(|id| parts.settings().slot(PointId::Num(*id)).is_some()).collect()
    };
    assert_eq!(there, written);
    let gone = &written[..written.len() / 10 * 9];
    send(&db, "POST", "collections/c/points/delete", json!({"points": gone})).unwrap();
    until("there is no room again", || write(&db, 1 << 40).is_ok());
}

/// The disk is full in the middle of a collection. What was written of it goes again.
#[test]
fn a_restore_that_fails_leaves_no_points_behind() {
    let (from, to) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let source = opened(from.path());
    let point = |id: u64| json!({"id": id, "vector": {}, "payload": {"t": "x".repeat(2000)}});
    let points: Vec<Value> = (0..3000).map(point).collect();
    send(&source, "PUT", "collections/c/points", json!({"points": points})).unwrap();
    let backup = source.freeze().unwrap();
    let db = Db::open(to.path()).unwrap();
    let total = 10 << 30;
    let most = fsio::reserve(total) + (3 << 20);
    fsio::tests::pretend_room(to.path(), move |dir| (most - fsio::tests::size(dir).min(most), total));
    let r = db.restore(source.dir(), &backup.segments, None, None, false, false);
    assert!(matches!(r, Err(ApiError::Storage(Error::Full(_)))), "{r:?}");
    let (now, mut left) = (db.freeze().unwrap(), 0);
    let mut count = |k: Vec<u8>, v: Option<Vec<u8>>| {
        left += usize::from(k.starts_with(b"p/") && v.is_some());
        Ok(())
    };
    merged(db.dir(), &now.segments, &Default::default(), &mut count).unwrap();
    assert_eq!((left, db.names().len()), (0, 0));
}

/// Two collections share what is left of the memory. Each write fits, but not both.
#[test]
fn a_write_waits_for_memory_that_is_used_for_a_moment() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    db.create("d", json!({"vectors": {}})).unwrap();
    let storage = Storage::of(&db);
    let limit = 1 << 30;
    let used = limit - memory::reserve(limit) - (3 << 20);
    let write = |name: &'static str| {
        let db = db.clone();
        move || {
            memory::tests::PRETENDED.set(Some((used, limit)));
            // It needs 2 MB on its way.
            let body = json!({"points": [{"id": 1, "vector": {}, "payload": {"t": "x".repeat(1 << 20)}}]});
            send(&db, "PUT", &format!("collections/{name}/points"), body)
        }
    };
    std::thread::scope(|s| {
        let first = s.spawn(write("c"));
        storage.begins(1);
        let others = ["c", "d"].map(|name| s.spawn(write(name)));
        std::thread::sleep(Duration::from_millis(100));
        assert!(others.iter().all(|t| !t.is_finished()), "refused, or accepted without room");
        assert!(on_the_way(&db) < 3 << 20);
        storage.allow(3);
        first.join().unwrap().unwrap();
        others.into_iter().for_each(|t| drop(t.join().unwrap().unwrap()));
    });
    assert_eq!(on_the_way(&db), 0);
}

/// A change that names very many points of several cells. What is in the way is the memory, and
/// a client that is told of a mistake would drop it.
#[test]
fn a_change_of_many_points_is_no_mistake_when_memory_is_in_the_way() {
    use crate::limits::{borrow, run, run_patiently, ALONE};
    let _alone = ALONE.lock();
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let _ = db.cells.set(Cells::here(&db, 2));
    db.create("far", json!({"vectors": {"v": {"size": 1, "distance": "Dot"}}, "shard_number": 2})).unwrap();
    // The question to each part has more than 1 MB.
    let points: Vec<Value> = (0..260_000).map(|i| json!({"id": i, "vector": {"v": [1.0]}})).collect();
    let points = json!({"points": points});
    // As a server does it: the first try uses up the body.
    let change = || {
        let mut body = Some(points.clone());
        let once = || send(&db, "PUT", "collections/far/points/vectors", body.take().unwrap_or_default());
        run_patiently(false, None, once).0
    };
    // Others have nearly all the memory for answers.
    let (busy, held) = run(true, || {
        let _kept = (borrow(200 << 20), borrow(100 << 20));
        Ok(std::thread::scope(|s| s.spawn(change).join().unwrap()))
    });
    let busy = busy.unwrap();
    assert!(matches!(busy, Err(ApiError::Busy(_))), "{busy:?}");
    drop(held);
    // The process has no more memory to give.
    memory::tests::PRETENDED.set(Some((500 << 20, 512 << 20)));
    let short = change();
    memory::tests::PRETENDED.set(None);
    assert!(matches!(short, Err(ApiError::Storage(Error::Memory(..)))), "{short:?}");
    // The request itself is understood.
    let r = change();
    assert!(matches!(&r, Err(ApiError::NotFound(m)) if m.contains("No point with id")), "{r:?}");
}

/// The second write waits for the sync of the first one and is not in the file yet when the
/// third one asks for room.
#[test]
fn writes_on_their_way_take_up_room_on_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
    let total = 10 << 30;
    let most = fsio::reserve(total) + (5 << 19);
    fsio::tests::pretend_room(dir.path(), move |dir| (most - fsio::tests::size(dir), total));
    let write = |id: u64| {
        let db = db.clone();
        move || {
            let body = json!({"points": [{"id": id, "vector": {}, "payload": {"t": "x".repeat(1 << 20)}}]});
            send(&db, "PUT", "collections/c/points", body)
        }
    };
    std::thread::scope(|s| {
        let first = s.spawn(write(1));
        storage.begins(1);
        let second = s.spawn(write(2));
        until("it is not on its way", || c.gate.handed() == 2);
        // It tidies up first, which waits for the others.
        let third = s.spawn(write(3));
        std::thread::sleep(Duration::from_millis(50));
        storage.allow(10);
        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        let third = third.join().unwrap();
        assert!(matches!(third, Err(ApiError::Storage(Error::Full(_)))), "{third:?}");
    });
}

fn send(db: &Db, method: &str, path: &str, body: Value) -> ApiResult<Value> {
    let path: Vec<&str> = path.split('/').collect();
    crate::api::handle(db, &Access::Full, method, &path, &[], body)
}

/// Writes points that say who wrote them.
fn put(db: &Db, ids: &[u64], by: u64) -> ApiResult<Value> {
    let points: Vec<Value> =
        ids.iter().map(|id| json!({"id": id, "vector": {}, "payload": {"by": by}})).collect();
    send(db, "PUT", "collections/c/points", json!({"points": points}))
}

fn opened(dir: &Path) -> Arc<Db> {
    let db = Db::open(dir).unwrap();
    if db.find("c").is_err() {
        db.create("c", json!({"vectors": {"v": {"size": 1, "distance": "Dot"}}})).unwrap();
    }
    db
}

type Stored = (Map<String, Value>, Vec<(String, Vector)>);

fn contents(db: &Db) -> BTreeMap<PointId, Stored> {
    let c = db.find("c").unwrap();
    let parts = c.read();
    let inner = parts.settings();
    let all = inner.scan(None, None).map(|s| inner.point(s));
    all.map(|p| (p.id, (p.payload, p.vectors))).collect()
}

fn by(db: &Db, id: u64) -> Option<u64> {
    contents(db).get(&PointId::Num(id)).map(|p| p.0["by"].as_u64().unwrap())
}

fn on_the_way(db: &Db) -> usize {
    db.on_the_way.load(SeqCst)
}

#[test]
fn writes_of_one_collection_share_a_sync() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
    std::thread::scope(|s| {
        let db = &db;
        let mut all = vec![s.spawn(move || put(db, &[0], 0))];
        storage.begins(1);
        all.extend((1..=20).map(|n| s.spawn(move || put(db, &[n % 4, 100 + n], n))));
        until("they wait for each other", || c.gate.handed() == 21);
        assert!(contents(db).is_empty(), "nothing is durable yet");
        assert!(on_the_way(db) > 21 * 100);
        storage.allow(2);
        let number = |v: Value| v["operation_id"].as_u64().unwrap();
        let numbers: Vec<u64> = all.into_iter().map(|t| number(t.join().unwrap().unwrap())).collect();
        for id in 0..4u64 {
            // The numbers follow the log: the highest one has written last.
            let last = (0..=20).filter(|n| n % 4 == id).max_by_key(|n| numbers[*n as usize]);
            assert_eq!(by(db, id), last);
        }
    });
    assert_eq!((storage.begun.load(SeqCst), on_the_way(&db)), (2, 0));
    let seen = contents(&db);
    assert_eq!(seen.len(), 24);
    drop((c, db));
    assert_eq!(contents(&opened(dir.path())), seen);
}

/// Each of these changes finds a point that is not visible yet when it arrives.
#[test]
fn a_change_that_depends_on_others_sees_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let storage = Storage::of(&db);
    let old = json!({"must": [{"key": "by", "match": {"value": 1}}]});
    let point = |by: u64| json!([{"id": 7, "vector": {}, "payload": {"by": by}}]);
    let ids = json!([7]);
    let cases = [
        ("POST", "/payload", json!({"payload": {"x": 1}, "points": ids}), Some(json!({"by": 1, "x": 1}))),
        ("POST", "/payload", json!({"payload": {"x": 1}, "filter": old}), Some(json!({"by": 1, "x": 1}))),
        ("PUT", "/payload", json!({"payload": {"x": 1}, "points": ids}), Some(json!({"x": 1}))),
        ("POST", "/payload/delete", json!({"keys": ["by"], "points": ids}), Some(json!({}))),
        ("POST", "/payload/clear", json!({"points": ids}), Some(json!({}))),
        ("POST", "/delete", json!({"points": ids}), None),
        ("POST", "/delete", json!({"filter": old}), None),
        ("PUT", "/vectors", json!({"points": [{"id": 7, "vector": {"v": [5.0]}}]}), Some(json!({"by": 1}))),
        ("PUT", "", json!({"points": point(2), "update_mode": "update_only"}), Some(json!({"by": 2}))),
        ("PUT", "", json!({"points": point(2), "update_filter": old}), Some(json!({"by": 2}))),
        ("PUT", "", json!({"points": point(2), "update_mode": "insert_only"}), Some(json!({"by": 1}))),
    ];
    let mut syncs = 0;
    for (method, path, body, want) in cases {
        let name = format!("{method} {path} {body}");
        std::thread::scope(|s| {
            let db = &db;
            let first = s.spawn(move || put(db, &[7], 1));
            storage.begins(syncs + 1);
            let second = s.spawn(move || send(db, method, &format!("collections/c/points{path}"), body));
            std::thread::sleep(Duration::from_millis(50));
            assert!(!second.is_finished(), "{name}: the answer came before the point was there");
            // The first one, and the second one if it changes something.
            storage.allow(2);
            first.join().unwrap().unwrap();
            second.join().unwrap().unwrap();
        });
        let found = contents(&db).remove(&PointId::Num(7));
        assert_eq!(found.as_ref().map(|p| Value::Object(p.0.clone())), want, "{name}");
        assert_eq!(found.is_some_and(|p| !p.1.is_empty()), path == "/vectors", "{name}");
        // The next case begins without the point.
        storage.allow(100);
        send(&db, "POST", "collections/c/points/delete", json!({"points": ids})).unwrap();
        syncs = storage.begun.load(SeqCst);
        storage.allowed.store(syncs, SeqCst);
    }
}

/// Ten writes share a sync that fails, and only so many of them are in the file. With a
/// `hole`, those after the next one are there as well.
fn fails_together(part: usize, hole: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
    storage.allow(1);
    put(&db, &[0], 100).unwrap();
    std::thread::scope(|s| {
        let db = &db;
        let durable = s.spawn(move || put(db, &[1], 101));
        storage.begins(2);
        let all: Vec<_> = (0..10).map(|n| s.spawn(move || put(db, &[0, 10 + n], n))).collect();
        until("they wait for each other", || c.gate.handed() == 12);
        storage.allow(1);
        storage.begins(3);
        durable.join().unwrap().unwrap();
        let (log, start) = db.status().unwrap().at();
        let log = dir.path().join(log);
        *storage.fault.lock() = Some(Box::new(move || {
            let log = std::fs::OpenOptions::new().write(true).open(log)?;
            let added = log.metadata()?.len() - start;
            // They all have the same size.
            let at = start + added / 10 * part as u64;
            if hole {
                log.write_all_at(&vec![0; added as usize / 10], at)?;
            } else {
                log.set_len(at)?;
            }
            Err(std::io::Error::other("on purpose"))
        }));
        storage.allow(100);
        for t in all {
            let r = t.join().unwrap();
            assert!(matches!(r, Err(ApiError::Storage(Error::Io(_)))), "{r:?}");
        }
    });
    assert!(matches!(put(&db, &[2], 102), Err(ApiError::Storage(Error::Stopped(_)))));
    assert_eq!((contents(&db).len(), by(&db, 0), by(&db, 1)), (2, Some(100), Some(101)));
    assert_eq!(on_the_way(&db), 0);
    // Nobody waits for ever after a failure.
    drop(c.gate.quiet());
    drop((c, db));
    let db = opened(dir.path());
    let there: Vec<u64> = (0..10).filter(|n| by(&db, 10 + n) == Some(*n)).collect();
    assert_eq!(there.len(), part);
    assert_eq!(by(&db, 1), Some(101));
    let last = by(&db, 0).unwrap();
    assert!(if there.is_empty() { last == 100 } else { there.contains(&last) }, "{last}: {there:?}");
}

#[test]
fn a_sync_that_fails_takes_all_of_its_writes_with_it() {
    for part in [0, 1, 4, 9, 10] {
        fails_together(part, false);
    }
    for part in [0, 1, 4, 9] {
        fails_together(part, true);
    }
}

#[test]
fn a_new_leader_during_a_sync_ends_all_of_its_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
    storage.allow(1);
    put(&db, &[0], 100).unwrap();
    let next = Arc::new(Mutex::new(None));
    std::thread::scope(|s| {
        let db = &db;
        let mut all = vec![s.spawn(move || put(db, &[0, 10], 0))];
        storage.begins(2);
        all.extend((1..5).map(|n| s.spawn(move || put(db, &[0, 10 + n], n))));
        until("they wait for each other", || c.gate.handed() == 6);
        let (dir, next) = (dir.path().to_path_buf(), next.clone());
        *storage.fault.lock() = Some(Box::new(move || {
            *next.lock() = Some(Engine::open(dir, Options::default()));
            Ok(())
        }));
        storage.allow(100);
        for t in all {
            let r = t.join().unwrap();
            assert!(matches!(r, Err(ApiError::Storage(Error::Fenced))), "{r:?}");
        }
    });
    assert_eq!((contents(&db).len(), by(&db, 0)), (1, Some(100)));
    // The first of them was in the log when the next leader read it, the others came later.
    let next = next.lock().take().unwrap().unwrap();
    let there = |id| next.get(&point_key(c.number, PointId::Num(id))).is_some();
    assert_eq!([0, 10, 11, 12, 13, 14].map(there), [true, true, false, false, false, false]);
}

#[test]
fn only_what_does_the_same_again_is_repeated() {
    let filter = || Filter::parse(Some(&json!({"must": [{"key": "a", "match": {"value": 1}}]}))).unwrap();
    let (some, few) = (|| Selector::Filter(filter().unwrap()), || Selector::Ids(vec![PointId::Num(1)]));
    let put = |mode, only| Update::Upsert { points: Vec::new(), mode, only };
    let set = |to| Update::SetPayload { payload: Map::new(), at: None, replace: false, to };
    for (update, again) in [
        (put(Mode::Upsert, None), true),
        (put(Mode::InsertOnly, None), true),
        (put(Mode::UpdateOnly, None), true),
        (put(Mode::Upsert, filter()), false),
        (Update::Delete(few()), true),
        (Update::Delete(some()), false),
        (set(few()), true),
        (set(some()), false),
        (Update::DeletePayload(Vec::new(), few()), true),
        (Update::ClearPayload(some()), false),
        (Update::SetVectors(Vec::new(), None), true),
        (Update::SetVectors(Vec::new(), filter()), false),
        (Update::DeleteVectors(Vec::new(), some()), false),
    ] {
        assert_eq!(update.repeats(), again);
        assert_eq!(Update::all_repeat(&[update]), again);
    }
    assert!(Update::all_repeat(&[put(Mode::Upsert, None), Update::Delete(few())]));
    assert!(!Update::all_repeat(&[set(few()), put(Mode::InsertOnly, None)]));
}

/// With standbys, the relay repeats what fails with `Stopped`. Nothing is called a success.
#[test]
fn a_failed_sync_is_repeated_only_where_that_is_right() {
    let dir = tempfile::tempdir().unwrap();
    let (address, grpc) = ("a:1".to_string(), "a:2".to_string());
    let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(1) }));
    let db = Db::join(dir.path(), ha, "a").unwrap();
    until("it does not lead", || db.leads_now());
    db.create("c", json!({"vectors": {}})).unwrap();
    put(&db, &[1], 1).unwrap();
    let storage = Storage::of(&db);
    storage.allow(1000);
    let body = json!({"filter": {"must": [{"key": "by", "match": {"value": 1}}]}, "payload": {"x": 1}});
    for repeats in [true, false] {
        *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
        let failed = if repeats {
            put(&db, &[2], 2)
        } else {
            send(&db, "POST", "collections/c/points/payload", body.clone())
        };
        let error = failed.unwrap_err();
        let maybe = matches!(error, ApiError::Storage(Error::Stopped(_)));
        assert!(maybe == repeats && (maybe || matches!(error, ApiError::Storage(Error::Io(_)))), "{error:?}");
        // It reads the data again and leads again.
        until("it goes on leading", || !db.still_leads());
        until("it does not lead again", || db.still_leads() && put(&db, &[2], 2).is_ok());
    }
    assert_eq!((by(&db, 1), by(&db, 2)), (Some(1), Some(2)));
}

/// A single instance has nobody who takes over, so a writer that failed is a reason to start
/// it again. Searches go on until then.
#[test]
fn a_single_instance_whose_writer_failed_needs_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1], 100).unwrap();
    assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
    let storage = Storage::of(&db);
    storage.allow(1000);
    *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
    assert!(matches!(put(&db, &[2], 101), Err(ApiError::Storage(Error::Io(_)))));
    assert!(db.writes_stopped().is_some() && !db.found_damage());
    until("no restart is wanted", || db.needs_restart(Duration::ZERO));
    assert!(!db.needs_restart(Duration::from_secs(60)));
    assert!(matches!(put(&db, &[3], 102), Err(ApiError::Storage(Error::Stopped(_)))));
    assert_eq!((by(&db, 1), by(&db, 2)), (Some(100), None));
    assert_eq!(db.what_now(), "Reads still work; restart after fixing the storage");
}

/// With standbys nothing asks for a restart: the instance reads the data again and leads on.
#[test]
fn an_instance_with_standbys_needs_no_restart_after_a_failed_write() {
    let dir = tempfile::tempdir().unwrap();
    let (address, grpc) = ("a:1".to_string(), "a:2".to_string());
    let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(1) }));
    let db = Db::join(dir.path(), ha, "a").unwrap();
    until("it does not lead", || db.leads_now());
    db.create("c", json!({"vectors": {}})).unwrap();
    put(&db, &[1], 1).unwrap();
    let storage = Storage::of(&db);
    storage.allow(1000);
    *storage.fault.lock() = Some(Box::new(|| Err(std::io::Error::other("on purpose"))));
    assert!(put(&db, &[2], 2).is_err());
    assert!(!db.needs_restart(Duration::ZERO));
    until("it does not lead again", || db.still_leads() && put(&db, &[2], 2).is_ok());
    assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
    assert_eq!(db.what_now(), "It is unknown whether the request was carried out");
    assert_eq!((by(&db, 1), by(&db, 2)), (Some(1), Some(2)));
}

fn names(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut all: Vec<_> = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().file_name()).collect();
    all.sort();
    all
}

/// A start empties the cache. One that is the data directory, or the copy of one, stops the
/// start instead, and nothing is removed.
#[test]
fn a_cache_that_holds_data_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let db = opened(&data);
    put(&db, &[1], 100).unwrap();
    drop(db);
    std::fs::create_dir_all(data.join("cache")).unwrap();
    let before = names(&data);
    let manifest = before.iter().rfind(|n| n.to_string_lossy().starts_with("manifest-")).unwrap();
    let refused = |cache: &Path| {
        let all = names(cache);
        let e = Db::with_cache(&data, None, "", cache.to_path_buf()).err().expect("it is refused");
        assert!(matches!(&e, Error::Setting(m) if m.contains("GRAURI_CACHE")), "{e}");
        assert_eq!(names(cache), all);
    };
    refused(&data);
    refused(&data.join("cache/.."));
    for name in [manifest.as_os_str(), "OWNER".as_ref()] {
        let copy = tempfile::tempdir().unwrap();
        std::fs::copy(data.join(name), copy.path().join(name)).unwrap();
        std::fs::write(copy.path().join("seg-1"), b"points").unwrap();
        refused(copy.path());
    }
    assert_eq!(names(&data), before);
    let snapshots = tempfile::tempdir().unwrap();
    std::fs::write(snapshots.path().join("full-snapshot-1.snapshot"), b"points").unwrap();
    refused(snapshots.path());
    // A cache of its own is emptied as before.
    let own = tempfile::tempdir().unwrap();
    std::fs::write(own.path().join("old"), b"x").unwrap();
    assert!(Db::with_cache(&data, None, "", own.path().to_path_buf()).is_ok());
    assert!(names(own.path()).is_empty());
    assert_eq!(by(&opened(&data), 1), Some(100));
}

/// Changes one bit in the middle of the newest segment.
fn damage(dir: &Path) {
    let segment = read_manifest(dir, None).unwrap().unwrap().segments.pop().unwrap();
    let file = std::fs::OpenOptions::new().read(true).write(true).open(dir.join(segment)).unwrap();
    let (mut byte, at) = ([0], file.metadata().unwrap().len() / 2);
    file.read_exact_at(&mut byte, at).unwrap();
    file.write_all_at(&[byte[0] ^ 1], at).unwrap();
}

/// Damage that a running single instance finds stops its writes, while every point is still
/// in memory. A start would fail, so nothing asks for one, and the advice is to copy.
#[test]
fn damage_found_while_running_asks_for_a_copy_and_for_no_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1, 2, 3], 100).unwrap();
    let engine = db.engine.read().clone().unwrap();
    engine.flush().unwrap();
    damage(dir.path());
    assert!(matches!(engine.tidy(), Err(Error::Corrupt(_))));
    drop(engine);
    assert!(db.found_damage() && db.writes_stopped().is_some());
    assert!(!db.needs_restart(Duration::ZERO));
    let refused = put(&db, &[4], 101).unwrap_err();
    assert!(matches!(&refused, ApiError::Storage(Error::Stopped(m)) if m.contains("damaged data")));
    assert!(db.what_now().contains("`grauri copy`") && db.what_now().contains("before any restart"));
    // What the advice says: every point can be read, no snapshot can be made, no start works.
    assert_eq!(contents(&db).len(), 3);
    assert!(crate::snapshot::create(&db, None).is_err());
    assert!(crate::snapshot::create(&db, Some("c")).is_err());
    drop(db);
    assert!(matches!(Db::open(dir.path()), Err(Error::Corrupt(_))));
}

/// A segment or the whole contents of the directory are gone. A start would fail or begin with
/// nothing, so a failed write asks for no restart, and the advice is to copy.
#[test]
fn missing_files_ask_for_a_copy_and_for_no_restart() {
    for all in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1, 2, 3], 100).unwrap();
        let engine = db.engine.read().clone().unwrap();
        engine.flush().unwrap();
        let segment = |n: &std::ffi::OsString| n.to_string_lossy().starts_with("seg-");
        let gone: Vec<_> = names(dir.path())
            .into_iter()
            .filter(|n| dir.path().join(n).is_file() && (all || segment(n)))
            .collect();
        assert!(!gone.is_empty());
        gone.iter().for_each(|n| std::fs::remove_file(dir.path().join(n)).unwrap());
        let failed = if all { put(&db, &[4], 101).unwrap_err() } else { engine.tidy().unwrap_err().into() };
        assert!(matches!(&failed, ApiError::Storage(Error::Io(_) | Error::Corrupt(_))), "{failed:?}");
        drop(engine);
        assert!(db.found_damage() && db.what_now().contains("`grauri copy` before any restart"));
        let end = Instant::now() + Duration::from_secs(2);
        while Instant::now() < end {
            assert!(!db.needs_restart(Duration::ZERO) && db.found_damage());
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(contents(&db).len(), 3);
    }
}

/// The writer ends by a panic. That is seen, and only a restart helps.
#[test]
fn a_writer_that_ended_by_a_panic_needs_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1], 100).unwrap();
    let storage = Storage::of(&db);
    storage.allow(1000);
    *storage.fault.lock() = Some(Box::new(|| panic!("on purpose")));
    assert!(put(&db, &[2], 101).is_err());
    until("nobody sees it", || db.writes_stopped().is_some());
    until("no restart is wanted", || db.needs_restart(Duration::ZERO));
    assert_eq!(by(&db, 1), Some(100));
}

/// A snapshot reads all files, so it can find the damage before a merge does. Writes go on,
/// but the advice is the same.
#[test]
fn damage_found_by_a_snapshot_asks_for_a_copy_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1, 2, 3], 100).unwrap();
    db.engine.read().clone().unwrap().flush().unwrap();
    assert!(crate::snapshot::create(&db, None).is_ok() && !db.found_damage());
    damage(dir.path());
    let failed = crate::snapshot::create(&db, None).unwrap_err();
    assert!(matches!(failed, ApiError::Storage(Error::Corrupt(_))));
    assert!(db.found_damage() && db.what_now().contains("`grauri copy`"));
    assert!(db.writes_stopped().is_none() && !db.needs_restart(Duration::ZERO));
    put(&db, &[4], 101).unwrap();
    assert_eq!(contents(&db).len(), 4);
    // No unfinished file stays.
    assert_eq!(names(&dir.path().join("snapshots")).len(), 1);
    drop(db);
    assert!(matches!(Db::open(dir.path()), Err(Error::Corrupt(_))));
}

/// Everything that is in the files, as the engine sees it.
fn entries(dir: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    Engine::open(dir, Options::default()).unwrap().take_values()
}

/// Data with an entry of every kind that is ever written can be opened, and is the same
/// afterwards.
#[test]
fn a_start_knows_every_kind_of_entry() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1, 2], 100).unwrap();
    db.change_aliases(&json!([{"create_alias": {"alias_name": "a", "collection_name": "c"}}])).unwrap();
    db.change_accounts(|a| Ok(((), a.need_secret().unwrap()))).unwrap();
    let anna = json!({"action": "create", "username": "anna", "role": "reader"});
    db.change_accounts(|a| a.change_user(&anna, "")).unwrap();
    db.change_accounts(|a| a.create_key(&json!({"name": "k", "role": "reader"}), "anna")).unwrap();
    let session = db.accounts.read().start("anna").unwrap();
    db.change_accounts(|a| Ok(((), a.end(&session)))).unwrap();
    // This server is also a cell of another one, and keeps a part of a collection for it.
    drop(db.accept("front", (1, 0, 0), 1).unwrap());
    db.create_part(&format!("{HIDDEN}x/1"), json!({"vectors": {}}), 2).unwrap();
    db.engine.read().clone().unwrap().write(vec![At::default().write()]).unwrap();
    drop(db);
    let before = entries(dir.path());
    let kinds = [
        "m/account/ended/",
        "m/account/key/",
        "m/account/secret/",
        "m/account/user/",
        "m/aliases",
        "m/collection/c",
        "m/collection/part/",
        "m/front",
        "m/group",
        "p/",
    ];
    for kind in kinds {
        assert!(before.keys().any(|k| k.starts_with(kind.as_bytes())), "{kind} is not in the test");
    }
    let other = |k: &&Vec<u8>| !kinds.iter().any(|kind| k.starts_with(kind.as_bytes()));
    assert_eq!(before.keys().find(other), None);
    for _ in 0..2 {
        let db = Db::open(dir.path()).unwrap();
        assert_eq!((contents(&db).len(), db.parts_held()), (2, 1));
        assert_eq!(db.aliases().len(), 1);
        assert_eq!(db.accounts.read().users.len(), 1);
        assert!(db.accounts.read().session(&session).is_none());
        assert_eq!(db.front.read().front, "front");
    }
    assert_eq!(entries(dir.path()), before);
}

/// An entry of any other kind comes from a later version. The start is refused, and that
/// version still finds everything.
#[test]
fn a_start_refuses_entries_it_does_not_know_and_deletes_none() {
    for unknown in ["m/roles/reader", "m/account/team/anna", "m/x", "x", "q/12345678-and-more"] {
        let dir = tempfile::tempdir().unwrap();
        let db = opened(dir.path());
        put(&db, &[1, 2], 100).unwrap();
        db.engine.read().clone().unwrap().write(vec![Op::Put(unknown.into(), b"new".to_vec())]).unwrap();
        drop(db);
        // It comes from the log first, and from a segment the second time.
        for _ in 0..2 {
            let e = Db::open(dir.path()).err().expect("it is refused");
            assert!(matches!(&e, Error::Unknown(k) if k == unknown), "{e}");
            let said = e.to_string();
            assert!(said.contains("a newer version") && said.contains(unknown), "{said}");
            let all = entries(dir.path());
            assert_eq!(all.get(unknown.as_bytes()), Some(&b"new".to_vec()));
            assert_eq!(all.keys().filter(|k| k.starts_with(POINTS)).count(), 2);
        }
    }
}

/// A crash while a snapshot is written leaves a file that is none. The next start removes
/// it, and a standby that starts leaves alone what the leader may be writing.
#[test]
fn unfinished_snapshots_are_removed_at_a_start() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    put(&db, &[1], 100).unwrap();
    let one = crate::snapshot::create(&db, Some("c")).unwrap();
    let all = crate::snapshot::create(&db, None).unwrap();
    drop(db);
    let folder = dir.path().join("snapshots");
    let unfinished = ["full-snapshot-1.partial", "c/c-1.partial", "c/.earlier.partial"];
    let left = unfinished.map(|n| folder.join(n));
    left.iter().for_each(|p| std::fs::write(p, b"half").unwrap());
    let db = opened(dir.path());
    assert!(left.iter().all(|p| !p.exists()));
    assert!(folder.join("c").join(one["name"].as_str().unwrap()).exists());
    assert!(folder.join(all["name"].as_str().unwrap()).exists());
    drop(db);

    let dir = tempfile::tempdir().unwrap();
    let (leader, first) = joined(dir.path(), "a");
    until("it does not lead", || leader.leads_now());
    let folder = dir.path().join("snapshots");
    let left = ["full-snapshot-1.partial", "c/c-1.partial"].map(|n| folder.join(n));
    std::fs::create_dir_all(folder.join("c")).unwrap();
    left.iter().for_each(|p| std::fs::write(p, b"half").unwrap());
    let (standby, _b) = joined(dir.path(), "b");
    assert!(!standby.leads_now() && left.iter().all(|p| p.exists()));
    // It takes over. The former leader may still finish one, but not for a day.
    let long_ago = std::time::SystemTime::now() - Duration::from_secs(25 * 3600);
    std::fs::File::options().write(true).open(&left[1]).unwrap().set_modified(long_ago).unwrap();
    first.step_down();
    until("the standby does not lead", || standby.leads_now());
    until("the old one stays", || !left[1].exists());
    assert!(left[0].exists());
}

fn joined(dir: &Path, name: &str) -> (Arc<Db>, Arc<Ha>) {
    let (address, grpc) = (format!("{name}:1"), format!("{name}:2"));
    // Only a planned handover changes the leader.
    let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(60) }));
    (Db::join(dir, ha.clone(), name).unwrap(), ha)
}

/// New aliases are durable, but their thread stands still. Meanwhile the lead is handed over,
/// and the next leader stores more of them.
#[test]
fn a_late_change_does_not_undo_what_the_next_leader_stored() {
    let dir = tempfile::tempdir().unwrap();
    let ((a, first), (b, second)) = (joined(dir.path(), "a"), joined(dir.path(), "b"));
    a.create("c", json!({"vectors": {}})).unwrap();
    let add = |db: &Db, name: &str| {
        db.change_aliases(&json!([{"create_alias": {"alias_name": name, "collection_name": "c"}}])).unwrap()
    };
    let (reached, go) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let (db, here, on) = (a.clone(), reached.clone(), go.clone());
    let late = std::thread::spawn(move || {
        fsio::tests::stand_still("aliases-before-visible", move || {
            here.store(true, SeqCst);
            until("nobody goes on", || on.load(SeqCst));
        });
        add(&db, "one")
    });
    until("nothing is stored", || reached.load(SeqCst));
    first.step_down();
    std::thread::sleep(Duration::from_millis(500));
    let next = || {
        until("the other one does not lead", || b.leads_now() && b.aliases().contains_key("one"));
        add(&b, "two");
        std::thread::sleep(Duration::from_millis(200));
    };
    // It must not lead yet. If it does, the rest of the test shows what gets lost.
    let early = b.leads_now();
    if early {
        next();
    }
    go.store(true, SeqCst);
    late.join().unwrap();
    if !early {
        next();
    }
    first.step_up();
    second.step_down();
    until("the first one does not lead again", || a.leads_now());
    add(&a, "three");
    let last = Db::open(dir.path()).unwrap();
    assert_eq!(last.aliases().into_keys().collect::<Vec<_>>(), ["one", "three", "two"]);
}

#[test]
fn a_collection_is_deleted_with_the_writes_on_their_way() {
    let dir = tempfile::tempdir().unwrap();
    let db = opened(dir.path());
    let (storage, c) = (Storage::of(&db), db.find("c").unwrap());
    std::thread::scope(|s| {
        let db = &db;
        let all: Vec<_> = (0..5).map(|n| s.spawn(move || put(db, &[n], n))).collect();
        until("they wait for each other", || c.gate.handed() == 5);
        let gone = s.spawn(move || db.delete("c"));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!gone.is_finished() && db.find("c").is_ok());
        storage.allow(100);
        all.into_iter().for_each(|t| drop(t.join().unwrap().unwrap()));
        assert!(gone.join().unwrap().unwrap());
    });
    // Somebody who found the collection before.
    assert!(c.gate.is_closed() && matches!(db.lock(&c, "c"), Err(ApiError::NotFound(_))));
    drop((c, db));
    let engine = Engine::open(dir.path(), Options::default()).unwrap();
    let left: Vec<_> = engine.take_values().into_keys().filter(|k| k.starts_with(b"p/")).collect();
    assert!(left.is_empty(), "{} points stay in the files", left.len());
}

/// A change of settings holds its collection and asks for the name while the lead is lost.
#[test]
fn losing_the_lead_waits_for_changes_without_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create("c", json!({"vectors": {"size": 2, "distance": "Dot"}})).unwrap();
    let c = db.get("c").unwrap();
    std::thread::scope(|s| {
        let change = c.gate.quiet();
        s.spawn(|| db.clear());
        std::thread::sleep(Duration::from_millis(200));
        let free = db.collections.try_read_for(Duration::from_secs(2)).is_some();
        drop(change);
        assert!(free, "the list of collections is locked");
    });
    assert!(c.gate.is_closed());
}

/// A request can wait in an instance while that loses the lead and wins it again.
#[test]
fn a_change_for_an_earlier_time_of_leading_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (address, grpc) = ("a:1".to_string(), "a:2".to_string());
    let ha = Arc::new(Ha::new(Settings { address, grpc, timeout: Duration::from_secs(1) }));
    let db = Db::join(dir.path(), ha, "a").unwrap();
    until("it does not lead", || db.leads_now());
    db.create("c", json!({"vectors": {}})).unwrap();
    let now = db.engine.read().clone().unwrap().term().unwrap().0;
    assert_eq!(db.ha.as_ref().unwrap().term().unwrap().number(), now);
    {
        let _meant = meant_for(Some(now));
        put(&db, &[1], 1).unwrap();
        let _earlier = meant_for(Some(now - 1));
        assert!(matches!(put(&db, &[1], 2), Err(ApiError::Standby)));
    }
    assert_eq!(by(&db, 1), Some(1));
    put(&db, &[1], 3).unwrap();
}

/// While everything is loaded again, all collections seem to be missing.
#[test]
fn collections_that_are_loaded_are_not_listed_as_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create("c", json!({"vectors": {}})).unwrap();
    let c = db.get("c").unwrap();
    let all: BTreeMap<String, _> = (0..500).map(|n| (format!("c{n}"), c.clone())).collect();
    for name in all.keys().map(String::as_str).chain(["gone"]) {
        std::fs::create_dir_all(db.snapshots.join(name)).unwrap();
        std::fs::write(db.snapshots.join(name).join("x.snapshot"), "").unwrap();
    }
    let (mut refused, end) = (0, Instant::now() + Duration::from_secs(60));
    for round in (0..200).cycle() {
        *db.collections.write() = all.clone();
        let found = std::thread::scope(|s| {
            let list = s.spawn(|| crate::snapshot::deleted(&db));
            std::thread::sleep(Duration::from_micros(round * 10));
            db.clear();
            list.join().unwrap()
        });
        // One that begins only now finds nothing. With standbys, it is refused because not all is loaded.
        refused += usize::from(matches!(found, Err(ApiError::Standby)));
        if refused == 20 {
            break;
        }
        assert!(Instant::now() < end, "only {refused} lists were refused");
    }
}

/// Searches that begin while the indexer waits behind a long one.
#[test]
fn work_in_the_background_holds_up_no_searches() {
    let meta = json!({"number": 1, "config": {"vectors": {}}, "schema": {}});
    let c = Collection::new(&meta, Path::new("")).unwrap();
    std::thread::scope(|s| {
        let long = c.parts[0].read();
        s.spawn(|| drop(write_soon(&c.parts[0])));
        for _ in 0..50 {
            std::thread::sleep(Duration::from_millis(3));
            let start = Instant::now();
            assert_eq!(s.spawn(|| c.parts[0].read().len()).join().unwrap(), 0);
            assert!(start.elapsed() < Duration::from_millis(500));
        }
        drop(long);
    });
    // Short searches that overlap all the time do not keep it waiting for long.
    let end = AtomicBool::new(false);
    std::thread::scope(|s| {
        for i in 0..6 {
            let (c, end) = (&c, &end);
            s.spawn(move || {
                std::thread::sleep(Duration::from_millis(3 * i));
                while !end.load(Ordering::SeqCst) {
                    let _one = c.parts[0].read();
                    std::thread::sleep(Duration::from_millis(20));
                }
            });
        }
        std::thread::sleep(Duration::from_millis(50));
        let start = Instant::now();
        (0..5).for_each(|_| drop(write_soon(&c.parts[0])));
        end.store(true, Ordering::SeqCst);
        assert!(start.elapsed() < Duration::from_secs(5));
    });
}

/// A collection without a server around it, for the work of the indexer alone.
fn bare(number: u64) -> Arc<Collection> {
    let config = json!({"vectors": {"size": 8, "distance": "Dot"}});
    let meta = json!({"number": number, "config": config, "schema": {}});
    Arc::new(Collection::new(&meta, Path::new("")).unwrap())
}

fn fill(c: &Collection, ids: std::ops::Range<u64>) {
    let mut inner = c.parts[0].write();
    for id in ids {
        let v = (0..8).map(|d| ((id * 31 + d * 17) % 101) as f32).collect();
        let vectors = vec![(String::new(), Vector::Dense(v))];
        inner.apply(Change::Put(Point { id: PointId::Num(id), payload: Default::default(), vectors }));
    }
}

fn indexed(c: &Collection) -> usize {
    c.parts[0].read().indexed()
}

/// Searches that overlap all the time leave no moment without a reader. New points are
/// indexed all the same, within 20 seconds here.
#[test]
fn new_points_are_indexed_while_searches_overlap() {
    let (c, dir) = (bare(1), tempfile::tempdir().unwrap());
    let (end, mut took) = (AtomicBool::new(false), None);
    std::thread::scope(|s| {
        for n in 0..6 {
            let (c, end) = (&c, &end);
            s.spawn(move || {
                let (none, q) = (HashSet::new(), Vector::Dense(vec![n as f32; 8]));
                while !end.load(SeqCst) {
                    let inner = c.parts[0].read();
                    let allowed = inner.allowed(None, &none, None);
                    inner.search("", &q, 10, &allowed, Default::default()).unwrap();
                }
            });
        }
        s.spawn(|| {
            let (all, mut tried) = ([c.clone()], Tried::new());
            while !end.load(SeqCst) {
                assert!(index_all_parts(&Weak::new(), &all, dir.path(), &mut tried, 2).is_some());
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        for from in (0..6000).step_by(500) {
            fill(&c, from..from + 500);
            std::thread::sleep(Duration::from_millis(20));
        }
        let start = Instant::now();
        while took.is_none() && start.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(10));
            took = (indexed(&c) == 6000).then(|| start.elapsed());
        }
        end.store(true, SeqCst);
    });
    println!("all points are indexed after {took:?}");
    assert!(took.is_some(), "{} of 6000 points are indexed after 20 seconds", indexed(&c));
}

/// The indexer goes from one collection to the next after some steps.
#[test]
fn a_small_collection_is_indexed_long_before_a_large_one() {
    let (all, dir) = ([bare(1), bare(2)], tempfile::tempdir().unwrap());
    let ([large, small], mut tried) = (&all, Tried::new());
    fill(large, 0..9000);
    fill(small, 0..2000);
    let mut turn = |all: &[_]| index_all_parts(&Weak::new(), all, dir.path(), &mut tried, 1).unwrap();
    for _ in 0..100 {
        if indexed(small) < 2000 {
            turn(&all);
        }
    }
    assert_eq!(indexed(small), 2000);
    assert!(indexed(large) < 4500, "{} of 9000 points of the large one are indexed", indexed(large));
    assert!((0..100).any(|_| !turn(&all)), "the work has no end");
    assert_eq!(indexed(large), 9000);
}

/// The index can be stored only when no steps are left, so that has to happen also while
/// points are added all the time.
#[test]
fn an_index_is_complete_from_time_to_time_while_points_are_added() {
    let (all, dir, mut tried) = ([bare(1)], tempfile::tempdir().unwrap(), Tried::new());
    fill(&all[0], 0..3000);
    for more in 0..6 {
        index_all_parts(&Weak::new(), &all, dir.path(), &mut tried, 1).unwrap();
        fill(&all[0], 3000 + more * 1000..4000 + more * 1000);
    }
    assert_eq!(indexed(&all[0]), 3000);
    assert!(!all[0].parts[0].read().index_begun());
    assert!((0..100).any(|_| !index_all_parts(&Weak::new(), &all, dir.path(), &mut tried, 1).unwrap()));
    assert_eq!(indexed(&all[0]), 9000);
}

/// After a start, stored indexes are read before others are built.
#[test]
fn a_stored_index_does_not_wait_for_others() {
    let (dir, mut tried) = (tempfile::tempdir().unwrap(), Tried::new());
    let before = [bare(2)];
    fill(&before[0], 0..3000);
    assert!((0..100).any(|_| !index_all_parts(&Weak::new(), &before, dir.path(), &mut tried, 1).unwrap()));
    let (part, owner) = (&before[0].parts[0], before[0].owner(0));
    assert!(stored::save(dir.path(), &owner, part, "", &|| true).unwrap());
    let (all, seen) = ([bare(1), bare(2)], Arc::new(AtomicUsize::new(usize::MAX)));
    all.iter().for_each(|c| fill(c, 0..3000));
    let (other, at) = (all[0].clone(), seen.clone());
    stored::BETWEEN.set(Some(Box::new(move || at.store(indexed(&other), SeqCst))));
    index_all_parts(&Weak::new(), &all, dir.path(), &mut Tried::new(), 1).unwrap();
    assert_eq!(seen.load(SeqCst), 0, "points of another collection were indexed first");
    assert_eq!(indexed(&all[1]), 3000);
    assert!(indexed(&all[0]) < 3000);
}
