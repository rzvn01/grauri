//! Requests while points change all the time, so that slots are given to other points and the
//! index is built again and again. Whatever an answer says about a point has to belong to it.
use grauri::access::Access;
use grauri::db::Db;
use grauri::types::{ApiError, ApiResult};
use grauri::{api, limits};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

/// Ids of points that may exist, most of them do.
const IDS: u64 = 20_000;
/// The group of a point never changes, and a rule shows only two of them.
const GROUPS: u64 = 7;
const SHOWN: [u64; 2] = [1, 2];

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// Every version of a point has another vector, which follows from its id and the version.
fn vector(id: u64, version: u64) -> Vec<f32> {
    let mut r = Random(id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ version.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    r.below(2);
    (0..8).map(|_| r.below(1 << 16) as f32 / 256.0 - 128.0).collect()
}

fn point(id: u64, version: u64) -> Value {
    json!({"id": id, "vector": vector(id, version),
        "payload": {"id": id, "version": version, "g": id % GROUPS, "fill": "x".repeat(400)}})
}

fn send(db: &Db, who: &Access, method: &str, path: &str, body: Value) -> ApiResult<Value> {
    let path: Vec<&str> = path.split('/').collect();
    let reads = grauri::access::only_reads(method, &path);
    let (answer, _held) = limits::run(reads, || api::handle(db, who, method, &path, &[], body));
    answer
}

/// Checks everything that is known about a point in an answer. `q` is what it was compared with.
fn check(p: &Value, q: Option<&[f32]>, group: Option<u64>, limited: bool) -> u64 {
    let (id, own) = (p["id"].as_u64().unwrap(), &p["payload"]);
    assert_eq!(own["id"], id, "the payload of another point: {p}");
    let wanted = vector(id, own["version"].as_u64().unwrap());
    let got: Vec<f32> = p["vector"].as_array().unwrap().iter().map(|x| x.as_f64().unwrap() as f32).collect();
    assert_eq!(got, wanted, "the vector of another point: {p}");
    if let Some(q) = q {
        let far = q.iter().zip(&wanted).map(|(a, b)| (a - b).powi(2)).sum::<f32>().sqrt();
        let score = p["score"].as_f64().unwrap() as f32;
        assert!((far - score).abs() <= 1e-3 * far.max(1.0), "the score of another point: {far} {p}");
    }
    assert!(group.is_none_or(|g| g == id % GROUPS), "the filter is about another point: {p}");
    assert!(!limited || SHOWN.contains(&(id % GROUPS)), "a hidden point: {p}");
    id
}

fn all(answer: &Value) -> &Vec<Value> {
    answer.as_array().expect("a list")
}

fn unique(ids: &[u64]) {
    assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len(), "a point came twice: {ids:?}");
}

/// One request of any kind. Returns how many points it checked.
fn read(db: &Db, who: &Access, limited: bool, r: &mut Random) -> usize {
    let q = vector(r.below(IDS), u64::MAX);
    let g = if limited { SHOWN[r.below(2) as usize] } else { r.below(GROUPS) };
    let (group, filter) = match r.below(2) {
        0 => (None, Value::Null),
        _ => (Some(g), json!({"must": [{"key": "g", "match": {"value": g}}]})),
    };
    let with = |mut body: Value| {
        body["with_payload"] = json!(["id", "version"]);
        body["with_vector"] = json!(true);
        body
    };
    let ask = |path: &str, body: Value| send(db, who, "POST", &format!("collections/c/{path}"), body);
    let limit = 1 + r.below(300);
    let near = |points: &Value| {
        let ids: Vec<u64> = all(points).iter().map(|p| check(p, Some(&q), group, limited)).collect();
        unique(&ids);
        ids.len()
    };
    match r.below(9) {
        0 | 1 => {
            let exact = r.below(3) == 0;
            let body = json!({"query": q, "limit": limit, "filter": filter, "params": {"exact": exact}});
            near(&ask("points/query", with(body)).unwrap()["points"])
        }
        2 => {
            // Two steps, with names from the first one.
            let first = json!({"query": q, "limit": limit, "filter": filter});
            let body = json!({"prefetch": [first, {"query": q, "limit": 50, "filter": filter}], "query": q, "limit": limit});
            near(&ask("points/query", with(body)).unwrap()["points"])
        }
        3 => {
            let from = r.below(IDS);
            let body = with(json!({"limit": limit, "filter": filter, "offset": from}));
            let points = ask("points/scroll", body).unwrap()["points"].take();
            let ids: Vec<u64> = all(&points).iter().map(|p| check(p, None, group, limited)).collect();
            assert!(ids.windows(2).all(|w| w[0] < w[1]) && ids.iter().all(|i| *i >= from), "{ids:?}");
            ids.len()
        }
        4 => {
            let body =
                with(json!({"query": q, "group_by": "g", "limit": 5, "group_size": 6, "filter": filter}));
            let groups = ask("points/query/groups", body).unwrap()["groups"].take();
            let mut n = 0;
            for one in all(&groups) {
                let own = one["id"].as_u64();
                let ids: Vec<u64> =
                    all(&one["hits"]).iter().map(|p| check(p, Some(&q), own, limited)).collect();
                unique(&ids);
                n += ids.len();
            }
            n
        }
        5 => {
            let hits = ask("facet", json!({"key": "g", "filter": filter})).unwrap()["hits"].take();
            let (mut values, mut sum) = (Vec::new(), 0);
            for h in all(&hits) {
                values.push(h["value"].as_u64().unwrap());
                sum += h["count"].as_u64().unwrap();
            }
            unique(&values);
            let fits = |v: &u64| group.is_none_or(|g| g == *v) && (!limited || SHOWN.contains(v));
            assert!(values.iter().all(fits) && sum <= IDS, "{hits}");
            values.len()
        }
        6 => {
            let (a, b) = (r.below(IDS), r.below(IDS));
            let recommend = json!({"positive": [a, b], "strategy": "best_score"});
            let body = with(json!({"query": {"recommend": recommend}, "limit": limit, "filter": filter}));
            match ask("points/query", body) {
                Ok(answer) => {
                    let points = all(&answer["points"]);
                    let ids: Vec<u64> = points.iter().map(|p| check(p, None, group, limited)).collect();
                    unique(&ids);
                    assert!(!ids.contains(&a) && !ids.contains(&b), "an example came back");
                    ids.len()
                }
                // It is deleted at the moment, or hidden.
                Err(ApiError::Query(f)) if f.code == "point_not_found" => 0,
                Err(e) => panic!("{e:?}"),
            }
        }
        7 => {
            let id = r.below(IDS);
            let body = json!({"id": id, "query": q, "limit": limit, "filter": filter});
            let why = ask("points/explain", body).unwrap();
            assert_eq!(why["id"], id);
            if why["exists"] == false {
                return 0;
            }
            assert!(!limited || SHOWN.contains(&(id % GROUPS)), "a hidden point: {why}");
            // The conditions name the values of the point.
            let failed = all(&why["failed"]);
            assert_eq!(failed.is_empty(), group.is_none_or(|g| g == id % GROUPS), "{why}");
            assert!(failed.iter().all(|f| f["values"] == json!([id % GROUPS])), "{why}");
            1
        }
        _ => {
            let ids: Vec<u64> = (0..20).map(|_| r.below(IDS)).collect::<HashSet<_>>().into_iter().collect();
            let points = ask("points", with(json!({"ids": ids}))).unwrap();
            let got: Vec<u64> = all(&points).iter().map(|p| check(p, None, None, limited)).collect();
            unique(&got);
            assert!(got.iter().all(|i| ids.contains(i)));
            got.len()
        }
    }
}

/// How often slots were given to other points, and the index grew.
#[derive(Default)]
struct Work {
    compactions: Vec<AtomicU64>,
    grown: Vec<AtomicUsize>,
}

fn churn(parts: usize, in_files: bool) {
    std::env::set_var("GRAURI_DIVIDE", "1");
    // Many writes are on their way while slots move, and logs become segments.
    std::env::set_var("GRAURI_SYNC_DELAY_MS", "2");
    std::env::set_var("GRAURI_FLUSH_BYTES", "4000000");
    let dir = tempfile::tempdir().unwrap();
    let opened = Db::open(dir.path()).unwrap();
    let db = &*opened;
    let full = &Access::Full;
    let config = json!({"vectors": {"size": 8, "distance": "Euclid"}, "shard_number": parts,
        "on_disk_payload": in_files, "hnsw_config": {"full_scan_threshold": 1, "m": 8, "ef_construct": 40}});
    send(db, full, "PUT", "collections/c", config).unwrap();
    if !in_files {
        // Without it, filters read the payloads, which is another way through files.
        let index = json!({"field_name": "g", "field_schema": "integer"});
        send(db, full, "PUT", "collections/c/index", index).unwrap();
    }
    let version = AtomicU64::new(1);
    for from in (0..IDS).step_by(1000) {
        let points: Vec<Value> = (from..from + 1000).map(|i| point(i, 0)).collect();
        send(db, full, "PUT", "collections/c/points", json!({"points": points})).unwrap();
    }
    let rule = json!({"must": [{"key": "g", "match": {"any": SHOWN}}]});
    let key = json!({"name": "k", "role": "reader", "collections": ["c"], "documents": {"c": rule}});
    let made = send(db, full, "POST", "keys", key).unwrap();
    let some = &Access::Token(db.accounts.read().key(made["key"].as_str().unwrap()).unwrap());

    let c = db.get("c").unwrap();
    assert_eq!(c.parts.len(), parts);
    let end = AtomicBool::new(false);
    let (checked, asked) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let work = Work {
        compactions: (0..parts).map(|_| AtomicU64::new(0)).collect(),
        grown: (0..parts).map(|_| AtomicUsize::new(0)).collect(),
    };
    // Ends the others too if one of them fails, or the test would wait for ever.
    struct Stop<'a>(&'a AtomicBool);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    let start = Instant::now();
    std::thread::scope(|s| {
        for seed in 0..6 {
            let (end, version) = (&end, &version);
            s.spawn(move || {
                let _stop = Stop(end);
                let mut r = Random(seed);
                while !end.load(SeqCst) {
                    let v = version.fetch_add(1, SeqCst);
                    let ids: Vec<u64> = (0..200).map(|_| r.below(IDS)).collect();
                    let (path, body) = match r.below(8) {
                        0 => ("points/delete", json!({"points": ids[..60]})),
                        1 => ("points/payload", json!({"points": ids, "payload": {"more": v}})),
                        _ => {
                            let points: Vec<Value> = ids.iter().map(|i| point(*i, v)).collect();
                            ("points", json!({"points": points}))
                        }
                    };
                    let method = if path == "points" { "PUT" } else { "POST" };
                    send(db, full, method, &format!("collections/c/{path}"), body).unwrap();
                }
            });
        }
        for seed in 0..4 {
            let (end, checked, asked) = (&end, &checked, &asked);
            s.spawn(move || {
                let _stop = Stop(end);
                let mut r = Random(100 + seed);
                while !end.load(SeqCst) {
                    let limited = seed % 2 == 1;
                    let n = read(db, if limited { some } else { full }, limited, &mut r);
                    checked.fetch_add(n, SeqCst);
                    asked.fetch_add(1, SeqCst);
                }
            });
        }
        let _stop = Stop(&end);
        // GRAURI_TEST_LIMIT_S is for looking for the reason.
        let limit = std::env::var("GRAURI_TEST_LIMIT_S").ok().and_then(|v| v.parse().ok()).unwrap_or(1200);
        let mut last = vec![0; parts];
        let done = || {
            // Several parts together have many more.
            let least = if parts == 1 { 4 } else { 2 };
            let often = work.compactions.iter().all(|n| n.load(SeqCst) >= least);
            often && work.grown.iter().all(|n| n.load(SeqCst) >= 10) && asked.load(SeqCst) > 1000
        };
        while !end.load(SeqCst) && !done() {
            assert!(
                start.elapsed() < Duration::from_secs(limit),
                "too little happened: {parts} parts, compactions {:?}, index grown {:?}, {} requests",
                work.compactions,
                work.grown,
                asked.load(SeqCst)
            );
            for (i, part) in c.parts.iter().enumerate() {
                let (generation, indexed) = {
                    let inner = part.read();
                    (inner.generation, inner.indexed())
                };
                work.compactions[i].store(generation, SeqCst);
                if indexed > last[i] {
                    work.grown[i].fetch_add(1, SeqCst);
                }
                last[i] = indexed;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    println!(
        "{parts} parts, payloads in files: {in_files}: {} requests, {} points checked, compactions {:?}, index grown {:?}, {:.1?}",
        asked.load(SeqCst),
        checked.load(SeqCst),
        work.compactions,
        work.grown,
        start.elapsed()
    );
    assert!(checked.load(SeqCst) > 10_000);
    // The index knows every point: a search for its own vector finds it. A step that was mixed up
    // with a change would leave some out.
    let seen = everything(db);
    let start = Instant::now();
    while c.read().state().indexed + 1000 < c.read().slots() {
        assert!(start.elapsed() < Duration::from_secs(60), "the index is not complete");
        std::thread::sleep(Duration::from_millis(50));
    }
    let missed = seen.0.iter().filter(|p| {
        let body = json!({"query": p["vector"], "limit": 1, "params": {"hnsw_ef": 400}});
        let found = send(db, full, "POST", "collections/c/points/query", body).unwrap();
        found["points"][0]["id"] != p["id"]
    });
    let missed = missed.count();
    println!("{missed} of {} points are not found by their own vector", seen.0.len());
    assert!(missed * 1000 <= seen.0.len(), "the index has lost points");
    drop((c, opened));
    let again = Db::open(dir.path()).unwrap();
    let found = everything(&again);
    assert_eq!(found.1, seen.1, "the payload index does not fit the points");
    assert!(found.0 == seen.0, "a restart finds other points");
}

/// All points as they are answered, and how many the filters find in each group.
fn everything(db: &Db) -> (Vec<Value>, Vec<u64>) {
    let full = &Access::Full;
    let (mut points, mut from) = (Vec::new(), Value::Null);
    loop {
        let body = json!({"limit": 1000, "offset": from, "with_payload": true, "with_vector": true});
        let mut page = send(db, full, "POST", "collections/c/points/scroll", body).unwrap();
        for p in all(&page["points"]) {
            check(p, None, None, false);
        }
        points.extend(all(&page["points"]).iter().cloned());
        from = page["next_page_offset"].take();
        if from.is_null() {
            break;
        }
    }
    let groups = |g: u64| {
        let filter = json!({"must": [{"key": "g", "match": {"value": g}}]});
        let body = json!({"filter": filter, "exact": true});
        let count = send(db, full, "POST", "collections/c/points/count", body).unwrap();
        let there = points.iter().filter(|p| p["payload"]["g"] == g).count() as u64;
        assert_eq!(count["count"], there, "group {g}");
        there
    };
    let groups = (0..GROUPS).map(groups).collect();
    (points, groups)
}

#[test]
fn answers_name_the_right_points_while_points_change() {
    for in_files in [false, true] {
        for parts in [1, 8] {
            churn(parts, in_files);
        }
    }
}
