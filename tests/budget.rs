//! What requests take while they run, measured where memory is given out.
use grauri::access::Access;
use grauri::collection::{Change, Inner};
use grauri::db::{Db, Mode, Update};
use grauri::parts::Parts;
use grauri::types::{ApiResult, Point, PointId, Vector};
use grauri::{api, limits};
use parking_lot::RwLock;
use serde_json::{json, Value};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Once};

const MB: usize = 1 << 20;

thread_local! {
    /// Bytes in use by this thread, the most since `measure` began, and the largest piece.
    static NOW: Cell<isize> = const { Cell::new(0) };
    static MOST: Cell<isize> = const { Cell::new(0) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
}

struct Counting;

#[global_allocator]
static COUNTING: Counting = Counting;

// SAFETY: everything is passed on to the allocator of the system. A list that grows uses the
// default of the trait, which is a new piece and a copy, so both are counted.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let _ = NOW.try_with(|n| {
            n.set(n.get() + l.size() as isize);
            MOST.with(|m| m.set(m.get().max(n.get())));
            LARGEST.with(|x| x.set(x.get().max(l.size())));
        });
        System.alloc(l)
    }

    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        let _ = NOW.try_with(|n| n.set(n.get() - l.size() as isize));
        System.dealloc(p, l)
    }
}

/// The most that `f` had in use, and its largest piece.
fn measure<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    let before = NOW.get();
    MOST.set(before);
    LARGEST.set(0);
    let out = f();
    (out, (MOST.get() - before) as usize, LARGEST.get())
}

/// The limits count all requests of the process together.
fn alone() -> std::sync::MutexGuard<'static, ()> {
    static ALONE: Mutex<()> = Mutex::new(());
    static START: Once = Once::new();
    START.call_once(|| std::env::set_var("GRAURI_DIVIDE", "1"));
    ALONE.lock().unwrap_or_else(|e| e.into_inner())
}

fn open(config: Value) -> (tempfile::TempDir, Arc<Db>) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    db.create("c", config).unwrap();
    (dir, db)
}

fn fill(db: &Db, points: u64, vector: impl Fn(u64) -> Vec<(String, Vector)>) {
    for from in (0..points).step_by(50_000) {
        let one = |i| Point { id: PointId::Num(i), payload: Default::default(), vectors: vector(i) };
        let points = (from..points.min(from + 50_000)).map(one).collect();
        db.update("c", Update::Upsert { points, mode: Mode::Upsert, only: None }).unwrap();
    }
}

/// The answer, and how many bytes were counted for it.
fn ask(db: &Db, path: &str, body: &Value) -> (ApiResult<Value>, usize) {
    let path: Vec<&str> = path.split('/').collect();
    let (answer, held) =
        limits::run(true, || api::handle(db, &Access::Full, "POST", &path, &[], body.clone()));
    (answer, held.size())
}

/// Nearly all points are candidates, but each one is in few of the branches.
#[test]
fn a_formula_over_many_branches_needs_little_memory() {
    let _alone = alone();
    for parts in [1, 8] {
        let (_dir, db) = open(json!({"vectors": {}, "shard_number": parts}));
        assert_eq!(db.get("c").unwrap().parts.len(), parts);
        fill(&db, 20_000, |_| Vec::new());
        let branch = json!({"query": {"sample": "random"}, "limit": 100});
        let formula = json!({"sum": [{"mult": [2.0, "$score[7]"]}, 1.0]});
        let body = json!({"prefetch": vec![branch; 1000], "limit": 1,
            "query": {"formula": formula, "defaults": {"$score[7]": 3.0}}});
        let ((answer, _), most, _) = measure(|| ask(&db, "collections/c/points/query", &body));
        // The samples have the score 0, all others the default.
        assert_eq!(answer.unwrap()["points"][0]["score"], json!(7.0));
        println!("{parts} parts: {} MB", most / MB);
        // A place for every candidate in every branch would take 150 MB.
        assert!(most < 40 * MB, "{parts} parts: {} MB", most / MB);
    }
}

#[test]
fn a_huge_limit_makes_no_list_of_all_points() {
    let _alone = alone();
    let (_dir, db) = open(json!({"vectors": {}}));
    fill(&db, 1_100_000, |_| Vec::new());
    for (path, body) in [
        ("scroll", json!({"limit": 1_000_000_000u64, "with_payload": false})),
        ("query", json!({"limit": 1_000_000_000u64})),
    ] {
        let ((answer, _), _, largest) = measure(|| ask(&db, &format!("collections/c/points/{path}"), &body));
        let e = format!("{:?}", answer.unwrap_err());
        assert!(e.contains("too large"), "{path}: {e}");
        println!("{path}: the largest piece has {} MB", largest / MB);
        // The names of all points alone would take 64 MB.
        assert!(largest < 45 * MB, "{path}: {} MB", largest / MB);
    }
    // What fits is still there in full.
    let (answer, _) = ask(&db, "collections/c/points/scroll", &json!({"limit": 300_000, "offset": 900_000}));
    assert_eq!(answer.unwrap()["points"].as_array().unwrap().len(), 200_000);
}

#[test]
fn a_single_part_gives_its_list_away() {
    let _alone = alone();
    let mut inner = Inner::new(&BTreeMap::new(), &BTreeMap::new());
    // Just below a power of two, where a list has the least room to spare.
    for i in 0..260_000 {
        let point = Point { id: PointId::Num(i), payload: Default::default(), vectors: Vec::new() };
        inner.apply(Change::Put(point));
    }
    let part = [RwLock::new(inner)];
    let (keys, most, _) = measure(|| Parts::new(&part).scan(None, None, usize::MAX));
    assert_eq!(keys.len(), 260_000);
    // 8 MB, and 4 more while it grew for the last time. A copy would take 8 instead.
    assert!(most < 14 * MB, "{} MB", most / MB);
}

/// Vectors of points that are named as examples are in memory once, and count once.
#[test]
fn examples_count_once() {
    let _alone = alone();
    for parts in [1, 3] {
        let config = json!({"vectors": {"size": 4096, "distance": "Dot"}, "shard_number": parts});
        let (_dir, db) = open(config);
        fill(&db, 600, |i| vec![(String::new(), Vector::Dense(vec![i as f32; 4096]))]);
        let vectors = 500 * 4096 * 4;
        for strategy in ["best_score", "sum_scores", "average_vector"] {
            let ids: Vec<u64> = (0..500).collect();
            let recommend = json!({"positive": ids[..300], "negative": ids[300..], "strategy": strategy});
            let body = json!({"query": {"recommend": recommend}, "limit": 1});
            let (answer, counted) = ask(&db, "collections/c/points/query", &body);
            assert_eq!(answer.unwrap()["points"].as_array().unwrap().len(), 1);
            assert!(
                (vectors..vectors + vectors / 4).contains(&counted),
                "{strategy}: {counted} of {vectors}"
            );
        }
        // One that is named twice is needed twice.
        let recommend = json!({"positive": [1, 1, 2], "strategy": "best_score"});
        let body = json!({"query": {"recommend": recommend}, "limit": 1});
        let (_, counted) = ask(&db, "collections/c/points/query", &body);
        assert!((3 * 4096 * 4..4 * 4096 * 4).contains(&counted), "{counted}");
    }
}
