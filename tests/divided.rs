//! A collection in several parts answers every request like an undivided one.
use grauri::access::Access;
use grauri::db::Db;
use grauri::far::Cells;
use grauri::{api, limits};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, LazyLock, Mutex, Once};
use std::time::{Duration, Instant};

/// The first one is undivided, the others have so many parts. The parts of the last ones are
/// collections of their own: first in the same process, asked as if they were in other cells, then
/// in two more servers.
const PARTS: [(usize, bool); 6] = [(1, false), (2, false), (3, false), (8, false), (3, true), (8, true)];

fn open(dir: &Path, far: bool) -> Arc<Db> {
    if far {
        // Rules for documents are read together with everything else.
        grauri::filter::KEEP.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let db = Db::open(dir).unwrap();
    if far {
        let _ = db.cells.set(Cells::here(&db, 3));
    }
    db
}

/// A complete server that has parts of collections.
struct Cell {
    process: Child,
    address: String,
    _dir: tempfile::TempDir,
}

impl Cell {
    fn start() -> Cell {
        let dir = tempfile::tempdir().unwrap();
        // The system may name a port again before its server listens, and tests run side by side.
        static USED: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
        let free = || loop {
            let a = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
            if USED.lock().unwrap().insert(a.port()) {
                break a.to_string();
            }
        };
        let address = free();
        let mut process = Command::new(env!("CARGO_BIN_EXE_grauri"))
            .env("GRAURI_DATA", dir.path())
            .env("GRAURI_ADDRESS", &address)
            .env("GRAURI_GRPC_ADDRESS", free())
            .env("GRAURI_API_KEY", "the key of all cells")
            .env_remove("GRAURI_DIVIDE")
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        // A connection alone says nothing: a program that another test is just starting has the ports
        // that were tried here for a moment, and drops whoever connects then.
        let answers = || {
            use std::io::{Read, Write};
            let mut s = std::net::TcpStream::connect(&address).ok()?;
            s.write_all(b"GET /healthz HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").ok()?;
            let mut all = String::new();
            s.read_to_string(&mut all).ok()?;
            all.starts_with("HTTP/1.1 200").then_some(())
        };
        while answers().is_none() {
            assert!(Instant::now() < end, "the cell does not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(process.try_wait().unwrap().is_none(), "the cell has ended");
        Cell { process, address, _dir: dir }
    }
}

impl Drop for Cell {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn connect(db: &Arc<Db>, cells: &[Cell]) {
    static RUNTIME: LazyLock<tokio::runtime::Runtime> =
        LazyLock::new(|| tokio::runtime::Runtime::new().unwrap());
    let all: Vec<String> = cells.iter().map(|c| c.address.clone()).collect();
    let key = Some("the key of all cells".to_string());
    let _ = db.cells.set(Cells::connect(db, &all, key, None, RUNTIME.handle().clone()));
}

struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % n
    }

    fn one<'a, T>(&mut self, all: &'a [T]) -> &'a T {
        &all[self.below(all.len())]
    }

    fn often(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn list<T>(&mut self, most: usize, mut f: impl FnMut(&mut Random) -> T) -> Vec<T> {
        (0..self.below(most + 1)).map(|_| f(self)).collect()
    }
}

fn divide() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| std::env::set_var("GRAURI_DIVIDE", "1"));
}

fn ask(db: &Db, who: &Access, method: &str, path: &str, body: &Value) -> String {
    let path: Vec<&str> = path.split('/').collect();
    let reads = grauri::access::only_reads(method, &path);
    let (answer, _held) = limits::run(reads, || api::handle(db, who, method, &path, &[], body.clone()));
    match answer {
        Ok(v) => v.to_string(),
        Err(e) => format!("{e:?}"),
    }
}

/// The same data in databases that differ only in the number of parts.
struct Same {
    dirs: Vec<tempfile::TempDir>,
    cells: Vec<Cell>,
    all: Vec<Arc<Db>>,
    /// Requests that were compared, and how many answers were errors.
    asked: usize,
    errors: usize,
}

impl Same {
    fn new() -> Same {
        divide();
        let dirs: Vec<_> = PARTS.iter().map(|_| tempfile::tempdir().unwrap()).collect();
        let cells = vec![Cell::start(), Cell::start()];
        let all = Self::open(&dirs, &cells);
        Same { cells, dirs, all, asked: 0, errors: 0 }
    }

    fn open(dirs: &[tempfile::TempDir], cells: &[Cell]) -> Vec<Arc<Db>> {
        let all = dirs.iter().zip(PARTS).enumerate();
        all.map(|(i, (d, p))| {
            let db = open(d.path(), p.1 && i != PARTS.len() - 1);
            if i == PARTS.len() - 1 {
                grauri::filter::KEEP.store(true, std::sync::atomic::Ordering::Relaxed);
                connect(&db, cells);
            }
            db
        })
        .collect()
    }

    fn create(&mut self, name: &str, config: Value) {
        for (db, (n, far)) in self.all.iter().zip(PARTS) {
            let mut config = config.clone();
            if n > 1 {
                config["shard_number"] = json!(n);
            }
            assert_eq!(ask(db, &Access::Full, "PUT", &format!("collections/{name}"), &config), "true");
            let c = db.get(name).unwrap();
            assert_eq!((c.divided(), c.parts.len() < n), (n, far));
        }
    }

    /// Sends a request to all of them. The answers have to be the same, to the last digit.
    fn ask(&mut self, method: &str, path: &str, body: Value) -> String {
        self.ask_as(None, method, path, body)
    }

    fn ask_as(&mut self, key: Option<&[Access]>, method: &str, path: &str, body: Value) -> String {
        let who = |i: usize| key.map_or(&Access::Full, |k| &k[i]);
        let right = ask(&self.all[0], who(0), method, path, &body);
        for (i, n) in PARTS.iter().enumerate().skip(1) {
            let got = ask(&self.all[i], who(i), method, path, &body);
            assert_eq!(got, right, "{n:?} parts: {method} {path} {body}");
        }
        self.asked += 1;
        self.errors += usize::from(!right.starts_with(['{', '[', 't', 'f']));
        right
    }

    /// Slots are in the order of the ids after a start, and equal scores in that of the slots.
    fn restart(&mut self) {
        self.all.clear();
        self.all = Self::open(&self.dirs, &self.cells);
    }
}

const WORDS: [&str; 8] = ["red", "green", "blue", "robot", "arm", "belt", "motor", "the"];

fn id(i: usize) -> Value {
    if i.is_multiple_of(3) {
        return json!(uuid::Uuid::from_u128(i as u128 * 7919 + 1).to_string());
    }
    json!(i)
}

/// Few different numbers, so that many scores are equal.
fn dense(r: &mut Random, size: usize) -> Value {
    (0..size).map(|_| json!(r.below(4) as f64 - 1.5)).collect()
}

fn rows(r: &mut Random) -> Value {
    (0..1 + r.below(3)).map(|_| dense(r, 3)).collect()
}

fn sparse(r: &mut Random) -> Value {
    let mut ids: Vec<usize> = (0..r.below(6)).map(|_| r.below(12)).collect();
    ids.sort_unstable();
    ids.dedup();
    let values: Vec<f64> = ids.iter().map(|_| (1 + r.below(3)) as f64 / 2.0).collect();
    json!({"indices": ids, "values": values})
}

fn vector(r: &mut Random, name: &str) -> Value {
    match name {
        "words" | "plain" | "late" => sparse(r),
        "rows" => rows(r),
        "new" => dense(r, 2),
        _ => dense(r, 4),
    }
}

const NAMES: [&str; 9] = ["cos", "dot", "eu", "man", "half", "codes", "rows", "words", "plain"];

fn vectors(r: &mut Random) -> Value {
    let mut out = Map::new();
    for n in NAMES {
        if r.often(85) {
            out.insert(n.into(), vector(r, n));
        }
    }
    Value::Object(out)
}

fn payload(r: &mut Random) -> Value {
    let mut p = json!({"n": r.below(9), "city": r.one(&["Cluj", "Bonn", "Ulm"]),
        "text": r.list(6, |r| *r.one(&WORDS)).join(" "), "tags": r.list(3, |r| *r.one(&WORDS)),
        "price": r.below(6) as f64 / 4.0, "day": format!("2026-01-0{}", 1 + r.below(5)),
        "other": id(r.below(30)), "deep": {"a": [{"b": r.below(3)}, {"b": r.below(3)}]}});
    if r.often(20) {
        p["note"] = Value::Null;
    }
    if r.often(20) {
        p["n"] = json!([r.below(9), r.below(9)]);
    }
    p
}

fn point(r: &mut Random, i: usize) -> Value {
    json!({"id": id(i), "vector": vectors(r), "payload": payload(r)})
}

fn condition(r: &mut Random, depth: usize) -> Value {
    match r.below(if depth > 0 { 13 } else { 11 }) {
        0 => json!({"key": "city", "match": {"value": r.one(&["Cluj", "Bonn", "Rome"])}}),
        1 => json!({"key": "n", "range": {"gte": r.below(5), "lt": 3 + r.below(6)}}),
        2 => json!({"key": "tags", "match": {"any": [r.one(&WORDS), r.one(&WORDS)]}}),
        3 => json!({"key": "text", "match": {"text": r.one(&WORDS)}}),
        4 => json!({"has_id": r.list(40, |r| id(r.below(300)))}),
        5 => json!({"has_vector": r.one(&NAMES)}),
        6 => json!({"is_empty": {"key": "tags"}}),
        7 => json!({"slice": {"total": 3, "index": r.below(3)}}),
        8 => json!({"key": "price", "range": {"gt": r.below(6) as f64 / 4.0}}),
        9 => {
            json!({"nested": {"key": "deep.a", "filter": {"must": [{"key": "b", "match": {"value": r.below(3)}}]}}})
        }
        10 => json!({"key": "day", "range": {"gte": format!("2026-01-0{}", 1 + r.below(5))}}),
        _ => filter(r, depth - 1),
    }
}

fn filter(r: &mut Random, depth: usize) -> Value {
    let mut f = json!({});
    for k in ["must", "should", "must_not"] {
        if r.often(if k == "must_not" { 20 } else { 50 }) {
            f[k] = json!(r.list(2, |r| condition(r, depth)));
        }
    }
    if r.often(10) {
        f["min_should"] =
            json!({"min_count": 1 + r.below(2), "conditions": r.list(3, |r| condition(r, depth))});
    }
    f
}

/// A vector, or a point that has one or not, or does not exist.
fn example(r: &mut Random, name: &str) -> Value {
    if r.often(60) {
        let most = if r.often(5) { 400 } else { 280 };
        id(r.below(most))
    } else {
        vector(r, name)
    }
}

/// A query with everything that belongs to it.
fn query(r: &mut Random, depth: usize) -> Value {
    let using = if r.often(1) { "missing" } else { *r.one(&NAMES) };
    let mut q = json!({"using": using, "limit": r.below(25)});
    if r.often(40) {
        q["filter"] = filter(r, 2);
    }
    if r.often(20) {
        q["score_threshold"] = json!(r.below(5) as f64 - 1.0);
    }
    if r.often(30) {
        q["params"]["exact"] = json!(true);
    }
    if using == "codes" {
        // Codes depend on the vectors that came first, so only originals can be compared.
        q["params"]["exact"] = json!(true);
    }
    let pairs = |r: &mut Random| {
        (0..1 + r.below(3))
            .map(|_| json!({"positive": example(r, using), "negative": example(r, using)}))
            .collect::<Value>()
    };
    if depth > 0 && r.often(40) {
        q["prefetch"] = (0..1 + r.below(3)).map(|_| query(r, depth - 1)).collect();
        q["query"] = match r.below(7) {
            0 => json!({"fusion": "rrf"}),
            1 => json!({"rrf": {"k": 1 + r.below(60), "weights": [2.0, 0.5, 1.0]}}),
            2 => json!({"fusion": "dbsf"}),
            3 => json!({"dbsf": {"weights": [0.5, 2.0, 3.0]}}),
            4 => {
                json!({"formula": {"sum": ["$score", {"mult": [0.5, "$score[1]"]}, {"mult": [2.0, {"key": "city", "match": {"value": "Ulm"}}]}, "price"]},
                "defaults": {"$score[1]": 0.25, "$score": 1.0, "price": 0.0}})
            }
            5 => json!({"order_by": {"key": "n", "direction": "desc"}}),
            _ => example(r, using),
        };
        return q;
    }
    if r.often(15) && ["words", "plain"].contains(&using) {
        q["params"]["idf"] = if r.often(80) { json!({"corpus": filter(r, 1)}) } else { json!({}) };
    }
    if r.often(5) {
        q["lookup_from"] = json!({"collection": "o", "vector": using});
    }
    q["query"] = match r.below(14) {
        0 => Value::Null,
        1 => {
            json!({"order_by": {"key": r.one(&["n", "day", "price"]), "direction": r.one(&["asc", "desc"])}})
        }
        2 => json!({"order_by": {"key": "n", "start_from": r.below(9)}}),
        3 => {
            json!({"nearest": example(r, using), "mmr": {"diversity": r.below(5) as f64 / 4.0, "candidates_limit": 40}})
        }
        4..=6 => {
            let some = |r: &mut Random| r.list(3, |r| example(r, using));
            json!({"recommend": {"positive": some(r), "negative": some(r),
                "strategy": r.one(&["average_vector", "best_score", "sum_scores"])}})
        }
        7 => json!({"discover": {"target": example(r, using), "context": pairs(r)}}),
        8 => json!({"context": pairs(r)}),
        9 => json!({"relevance_feedback": {"target": example(r, using),
            "feedback": (0..1 + r.below(3)).map(|_| json!({"example": example(r, using), "score": r.below(4)})).collect::<Value>(),
            "strategy": {"naive": {"a": 1.0, "b": 0.5, "c": 0.25}}}}),
        10 | 11 => {
            q["using"] = json!("text");
            json!({"text": {"query": r.list(4, |r| *r.one(&WORDS)).join(" "), "scoring": {"bm25": {"k": 1.2, "b": 0.75}}}})
        }
        _ => example(r, using),
    };
    q
}

fn show(r: &mut Random, mut q: Value) -> Value {
    if r.often(40) {
        q["offset"] = json!(r.below(20));
    }
    if r.often(40) {
        q["with_payload"] =
            r.one(&[json!(true), json!(["n", "deep.a[].b"]), json!({"exclude": ["text"]})]).clone();
    }
    if r.often(20) {
        q["with_vector"] = r.one(&[json!(true), json!(["eu", "words", "rows"])]).clone();
    }
    q
}

/// Every kind of request that reads.
fn reads(same: &mut Same, r: &mut Random, key: Option<&[Access]>, rounds: usize) {
    let mut ask = |path: &str, body: Value| same.ask_as(key, "POST", path, body);
    for round in 0..rounds {
        let q = query(r, 3);
        let q = show(r, q);
        ask("collections/c/points/query", q.clone());
        if r.often(50) {
            let mut e = q.clone();
            e["id"] = id(r.below(300));
            let name = if key.is_none() && r.often(50) { "live" } else { "c" };
            ask(&format!("collections/{name}/points/explain"), e);
        }
        if r.often(50) {
            let mut g = q;
            g["group_by"] = json!(r.one(&["city", "n", "tags", "other"]));
            g["group_size"] = json!(1 + r.below(4));
            if r.often(50) {
                g["with_lookup"] = json!({"collection": "o", "with_vectors": true});
            }
            ask("collections/c/points/query/groups", g);
        }
        let f = if r.often(80) { filter(r, 2) } else { Value::Null };
        ask("collections/c/points/count", json!({"filter": f}));
        let field = *r.one(&["city", "tags", "n", "deep.a[].b"]);
        ask("collections/c/facet", json!({"key": field, "filter": f, "limit": 1 + r.below(9)}));
        let from = if r.often(50) { id(r.below(300)) } else { Value::Null };
        let body = json!({"filter": f, "limit": 1 + r.below(400), "offset": from});
        ask("collections/c/points/scroll", show(r, body));
        let by = json!({"key": r.one(&["n", "day", "price"]), "direction": r.one(&["asc", "desc"])});
        ask("collections/c/points/scroll", json!({"filter": f, "limit": 1 + r.below(50), "order_by": by}));
        let body = json!({"ids": r.list(30, |r| id(r.below(320)))});
        ask("collections/c/points", show(r, body));
        if round.is_multiple_of(4) {
            // The sample is random, unless it is everything.
            for kind in ["pairs", "offsets"] {
                let using = *r.one(&NAMES);
                let body = json!({"filter": f, "using": using, "sample": 1000, "limit": 1 + r.below(5)});
                ask(&format!("collections/c/points/search/matrix/{kind}"), body);
            }
            let list: Vec<Value> = r.list(4, |r| query(r, 1));
            ask("collections/c/points/query/batch", json!({"searches": list, "on_error": "fail_query"}));
            let old = json!({"vector": {"name": "cos", "vector": dense(r, 4)}, "limit": 7, "offset": 2});
            ask("collections/c/points/search", old);
        }
    }
    for i in 0..5 {
        let one = id(i * 7);
        same.ask_as(
            key,
            "GET",
            &format!("collections/c/points/{}", one.as_str().unwrap_or(&one.to_string())),
            Value::Null,
        );
    }
}

fn change(same: &mut Same, r: &mut Random) {
    let to = |r: &mut Random| {
        if r.often(60) {
            json!({"points": r.list(12, |r| id(r.below(320)))})
        } else {
            json!({"filter": filter(r, 1)})
        }
    };
    let with = |mut a: Value, b: Value| {
        a.as_object_mut().unwrap().extend(b.as_object().unwrap().clone());
        a
    };
    match r.below(10) {
        0 | 1 => {
            let mode = *r.one(&["upsert", "insert_only", "update_only"]);
            let points: Vec<Value> = (0..20)
                .map(|_| {
                    let i = r.below(320);
                    point(r, i)
                })
                .collect();
            let mut body = json!({"points": points, "update_mode": mode});
            if r.often(30) {
                body["update_filter"] = filter(r, 1);
            }
            same.ask("PUT", "collections/c/points", body);
        }
        2 => {
            // Fewer than half are deleted.
            let body = json!({"points": r.list(9, |r| id(r.below(320)))});
            same.ask("POST", "collections/c/points/delete", body);
        }
        3 => {
            let body = with(json!({"payload": {"n": r.below(9), "x": [1, 2]}}), to(r));
            same.ask("POST", "collections/c/points/payload", body);
        }
        4 => {
            let body = with(json!({"payload": {"b": 1}, "key": "deep.c"}), to(r));
            same.ask("POST", "collections/c/points/payload", body);
        }
        5 => {
            let body = with(
                json!({"keys": ["note", "deep.a[].b", "tags"]}),
                json!({"points": r.list(9, |r| id(r.below(320)))}),
            );
            same.ask("POST", "collections/c/points/payload/delete", body);
        }
        6 => {
            let body = json!({"points": r.list(3, |r| id(r.below(320)))});
            same.ask("POST", "collections/c/points/payload/clear", body);
        }
        7 => {
            // Points that do not exist are named in the error, the first one of them.
            let points: Vec<Value> =
                r.list(9, |r| json!({"id": id(r.below(330)), "vector": {"eu": vector(r, "eu"), "words": vector(r, "words")}}));
            same.ask("PUT", "collections/c/points/vectors", json!({"points": points}));
        }
        8 => {
            let body =
                with(json!({"vector": ["dot", "plain"]}), json!({"points": r.list(9, |r| id(r.below(320)))}));
            same.ask("POST", "collections/c/points/vectors/delete", body);
        }
        _ => {
            let i = r.below(320);
            let body = json!({"operations": [{"delete": {"points": [id(i)]}}, {"upsert": {"points": [point(r, i), point(r, 319)]}},
                {"overwrite_payload": {"payload": payload(r), "points": [id(i)]}}]});
            same.ask("POST", "collections/c/points/batch", body);
        }
    }
}

fn config() -> Value {
    let v = |d: &str| json!({"size": 4, "distance": d});
    let mut half = v("Dot");
    half["datatype"] = json!("float16");
    let mut codes = v("Euclid");
    codes["quantization_config"] = json!({"scalar": {"type": "int8"}});
    let rows = json!({"size": 3, "distance": "Cosine", "multivector_config": {"comparator": "max_sim"}});
    json!({"vectors": {"cos": v("Cosine"), "dot": v("Dot"), "eu": v("Euclid"), "man": v("Manhattan"), "half": half, "codes": codes, "rows": rows},
        "sparse_vectors": {"words": {"modifier": "idf"}, "plain": {}}})
}

/// Without `shard_number`, which has to differ.
fn info(db: &Db) -> Value {
    let mut v: Value =
        serde_json::from_str(&ask(db, &Access::Full, "GET", "collections/c", &Value::Null)).unwrap();
    v["config"]["params"]["shard_number"] = Value::Null;
    v
}

fn index(same: &mut Same) {
    for (f, kind) in [
        ("city", json!("keyword")),
        ("n", json!("integer")),
        ("price", json!("float")),
        ("tags", json!("keyword")),
        ("day", json!("datetime")),
        ("text", json!({"type": "text", "scoring": true})),
    ] {
        same.ask("PUT", "collections/c/index", json!({"field_name": f, "field_schema": kind}));
    }
}

fn check(seed: u64, points: usize, on_disk: bool) {
    let (mut same, mut r) = (Same::new(), Random(seed));
    let mut config = config();
    config["on_disk_payload"] = json!(on_disk);
    same.create("c", config.clone());
    same.create("o", config);
    let alias = json!({"actions": [{"create_alias": {"collection_name": "c", "alias_name": "live"}}]});
    same.ask("POST", "collections/aliases", alias);
    reads(&mut same, &mut r, None, 3);
    // Slots come in the order of the ids: numbers first.
    let mut order: Vec<usize> = (0..points).collect();
    order.sort_by_key(|i| (i.is_multiple_of(3), *i));
    for some in order.chunks(97) {
        let list: Vec<Value> = some.iter().map(|i| point(&mut r, *i)).collect();
        same.ask("PUT", "collections/c/points", json!({"points": list}));
        let list: Vec<Value> = some.iter().step_by(4).map(|i| point(&mut r, *i)).collect();
        same.ask("PUT", "collections/o/points", json!({"points": list}));
    }
    reads(&mut same, &mut r, None, 40);
    index(&mut same);
    reads(&mut same, &mut r, None, 60);
    for step in 0..3 {
        for _ in 0..15 {
            change(&mut same, &mut r);
        }
        if step == 1 {
            let add = json!({"dense": {"size": 2, "distance": "Dot"}});
            same.ask("PUT", "collections/c/vectors/new", add);
            same.ask("PUT", "collections/c/vectors/late", json!({"sparse": {"modifier": "idf"}}));
            let list: Vec<Value> = (0..60)
                .map(|i| json!({"id": id(i), "payload": {"n": i % 4}, "vector": {"new": dense(&mut r, 2), "late": sparse(&mut r)}}))
                .collect();
            same.ask("PUT", "collections/c/points", json!({"points": list}));
            same.ask("DELETE", "collections/c/vectors/man", Value::Null);
        }
        // Divided collections order equal scores by id, before and after a start.
        let asked: Vec<(Value, Vec<String>)> = (0..40)
            .map(|_| {
                let q = query(&mut r, 2);
                let all = same.all.iter().skip(1);
                let got =
                    all.map(|db| ask(db, &Access::Full, "POST", "collections/c/points/query", &q)).collect();
                (q, got)
            })
            .collect();
        same.restart();
        for (q, got) in asked {
            let right = same.ask("POST", "collections/c/points/query", q.clone());
            assert!(got.iter().all(|g| *g == right), "{q}");
        }
        for using in ["new", "late"] {
            let q = json!({"using": using, "query": vector(&mut r, using), "limit": 30});
            same.ask("POST", "collections/c/points/query", q);
        }
        reads(&mut same, &mut r, None, 40);
        let right = info(&same.all[0]);
        assert!(same.all.iter().all(|db| info(db) == right));
    }
    // A key that sees only some points.
    let rule = json!({"must": [{"key": "city", "match": {"any": ["Cluj", "Ulm"]}}]});
    let ask_for = json!({"name": "k", "role": "reader", "collections": ["c", "o"], "documents": {"c": rule, "o": {"must": [{"key": "n", "range": {"lt": 5}}]}}});
    let keys: Vec<Access> = same
        .all
        .iter()
        .map(|db| {
            let made = ask(db, &Access::Full, "POST", "keys", &ask_for);
            let made: Value = serde_json::from_str(&made).unwrap_or_else(|_| panic!("{made}"));
            let secret =
                made.as_object().unwrap().values().filter_map(Value::as_str).find(|s| s.starts_with("grk_"));
            Access::Token(db.accounts.read().key(secret.unwrap()).unwrap())
        })
        .collect();
    let all = same.ask("POST", "collections/c/points/count", json!({}));
    let some = same.ask_as(Some(&keys), "POST", "collections/c/points/count", json!({}));
    assert!(points < 10 || all != some);
    reads(&mut same, &mut r, Some(&keys), 60);
    println!("{} requests, {} of them errors", same.asked, same.errors);
    assert!(same.errors * 3 < same.asked);
}

#[test]
fn all_requests_have_the_same_answers() {
    for seed in 0..3 {
        check(seed, 300, false);
    }
}

/// Every part finds a mistake of its own. The first one in the request is named.
#[test]
fn mistakes_have_the_same_text() {
    let (mut same, mut r) = (Same::new(), Random(9));
    for name in ["c", "o"] {
        same.create(name, config());
        // A third has no price, a third one below zero.
        let price = |i: usize| {
            [json!({"n": i}), json!({"price": -1.5, "n": i}), json!({"price": 2, "n": "x"})][i % 3].clone()
        };
        let list: Vec<Value> = (1..200)
            .map(|i| json!({"id": i, "vector": {"dot": dense(&mut r, 4)}, "payload": price(i)}))
            .collect();
        same.ask("PUT", &format!("collections/{name}/points"), json!({"points": list}));
    }
    let mut texts = std::collections::HashSet::new();
    let mut query = |same: &mut Same, body: Value| {
        let got = same.ask("POST", "collections/c/points/query", body);
        texts.insert(got.clone());
        got
    };
    for i in 0..60 {
        let list = [i % 3, 1, 2]
            .map(|k| json!({"has_id": (0..9).map(|x| 1 + (x * 7 + i * k) % 199).collect::<Vec<_>>()}));
        let branch =
            |f: &Value| json!({"using": "dot", "query": [1, i, 0, 1], "limit": 5, "filter": {"must": [f]}});
        let formula = json!({"sum": [{"sqrt": "price"}, {"ln": "n"}]});
        let body =
            json!({"prefetch": list.iter().map(branch).collect::<Vec<_>>(), "query": {"formula": formula}});
        query(&mut same, body);
    }
    assert!(texts.len() >= 3, "{texts:?}");
    let mut query = |body: Value| same.ask("POST", "collections/c/points/query", body);
    // An unusual form, in which the points are found all the same.
    let wrapped = json!({"nearest": {"recommend": {"positive": [1, 2], "negative": [3]}}});
    let plain = json!({"recommend": {"positive": [1, 2], "negative": [3]}});
    let got = query(json!({"using": "dot", "query": wrapped, "limit": 200}));
    assert!(got.contains("score") && query(json!({"using": "dot", "query": plain})).contains("score"));
    assert!(query(json!({"using": "dot", "query": {"nearest": {"recommend": {"positive": [999]}}}}))
        .contains("999"));
    // The first mistake of a list counts, whatever its kind is.
    for (positive, first) in [
        (json!([1, 999, "abc"]), "No point with id 999 found"),
        (json!([1, "abc", 999]), "abc"),
        (json!([[1, 1, 1, 1], 2, 3]), "score"),
    ] {
        for from in [json!({"collection": "o"}), json!({"collection": "c"}), Value::Null] {
            let recommend = json!({"positive": positive, "strategy": "best_score"});
            let got = query(json!({"using": "dot", "lookup_from": from, "query": {"recommend": recommend}}));
            assert!(got.contains(first), "{positive} {from}: {got}");
        }
    }
    let one = json!({"using": "dot", "lookup_from": {"collection": "o"}, "query": {"recommend": {"positive": [999, "abc"]}}});
    let body = json!({"on_error": "fail_query", "searches": [one, {"using": "dot", "query": 1}]});
    let got: Value =
        serde_json::from_str(&same.ask("POST", "collections/c/points/query/batch", body)).unwrap();
    assert!(got[0]["error"]["point_id"] == 999 && got[1]["points"].as_array().unwrap().len() == 10, "{got}");
}

#[test]
fn fewer_points_than_parts() {
    check(10, 2, false);
    check(11, 5, true);
}

/// Payloads in files take other ways: they are read before or after the locks.
#[test]
fn payloads_in_files() {
    let (mut same, mut r) = (Same::new(), Random(5));
    same.create("c", json!({"vectors": {"size": 4, "distance": "Dot"}, "on_disk_payload": true}));
    for from in (1..6000).step_by(500) {
        let one = |i| json!({"id": i, "vector": dense(&mut r, 4), "payload": {"n": i % 50, "city": WORDS[i as usize % 7], "fill": "x".repeat(1500)}});
        let list: Vec<Value> = (from..from + 500).map(one).collect();
        same.ask("PUT", "collections/c/points", json!({"points": list}));
    }
    for i in 0..30 {
        let f = json!({"must": [{"key": "n", "range": {"lt": i}}], "must_not": [{"key": "city", "match": {"value": "red"}}]});
        let q = dense(&mut r, 4);
        same.ask(
            "POST",
            "collections/c/points/query",
            json!({"query": q, "filter": f, "limit": 20, "with_payload": ["n"]}),
        );
        same.ask("POST", "collections/c/points/count", json!({"filter": f}));
        same.ask("POST", "collections/c/facet", json!({"key": "city", "filter": f}));
        same.ask(
            "POST",
            "collections/c/points/scroll",
            json!({"filter": f, "order_by": "n", "limit": 5, "with_payload": false}),
        );
    }
}

#[test]
fn a_sample_is_random_and_fair() {
    let same = {
        let mut same = Same::new();
        same.create("c", json!({"vectors": {}}));
        let list: Vec<Value> = (0..100).map(|i| json!({"id": i, "vector": {}})).collect();
        same.ask("PUT", "collections/c/points", json!({"points": list}));
        same
    };
    for db in &same.all {
        let mut seen = [0; 100];
        for _ in 0..500 {
            let body = json!({"query": {"sample": "random"}, "limit": 20});
            let got: Value =
                serde_json::from_str(&ask(db, &Access::Full, "POST", "collections/c/points/query", &body))
                    .unwrap();
            let mut ids: Vec<u64> =
                got["points"].as_array().unwrap().iter().map(|p| p["id"].as_u64().unwrap()).collect();
            ids.iter().for_each(|i| seen[*i as usize] += 1);
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), 20);
        }
        // 100 are expected for each, with a deviation of 9.
        assert!(seen.iter().all(|n| (50..150).contains(n)), "{seen:?}");
    }
}

/// The time of a request is for all that it asks. A cell knows only what was left of it.
#[test]
fn a_request_that_took_too_long_is_told_all_its_time() {
    divide();
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), true);
    let config = json!({"vectors": {}, "shard_number": 3});
    assert_eq!(ask(&db, &Access::Full, "PUT", "collections/c", &config), "true");
    assert_eq!(db.get("c").unwrap().divided(), 3);
    let points: Vec<Value> = (0..6000).map(|i| json!({"id": i, "vector": {}})).collect();
    ask(&db, &Access::Full, "PUT", "collections/c/points", &json!({"points": points}));
    let condition = json!({"is_empty": {"key": "a.b.c.d.e.f"}});
    let slow = json!({"filter": {"must": vec![condition; 150_000]}});
    let (answer, _held) = limits::run_for(Duration::from_millis(2900), || {
        std::thread::sleep(Duration::from_millis(1500));
        api::handle(&db, &Access::Full, "POST", &["collections", "c", "points", "count"], &[], slow)
    });
    let e = format!("{:?}", answer.unwrap_err());
    assert!(e.starts_with("Late(") && e.contains("more than 3 seconds;"), "{e}");
}

/// A snapshot has the same points and settings on every server, with cells and without.
#[test]
fn snapshots_are_read_with_and_without_cells() {
    divide();
    let dirs = [0, 1].map(|_| tempfile::tempdir().unwrap());
    let (front, alone) = (open(dirs[0].path(), true), open(dirs[1].path(), false));
    let (mut r, mut config) = (Random(21), config());
    config["shard_number"] = json!(3);
    ask(&front, &Access::Full, "PUT", "collections/c", &config);
    // More than a page for each part.
    for from in (0..3600).step_by(300) {
        let list: Vec<Value> = (from..from + 300).map(|i| point(&mut r, i)).collect();
        ask(&front, &Access::Full, "PUT", "collections/c/points", &json!({"points": list}));
    }
    let index = json!({"field_name": "n", "field_schema": "integer"});
    ask(&front, &Access::Full, "PUT", "collections/c/index", &index);
    let all = |db: &Db, name: &str| {
        let body = json!({"limit": 5000, "with_vector": true});
        let points = ask(db, &Access::Full, "POST", &format!("collections/{name}/points/scroll"), &body);
        (points, ask(db, &Access::Full, "GET", &format!("collections/{name}"), &Value::Null))
    };
    let write = |db: &Db| {
        let mut raw = Vec::new();
        db.export(Some("c"), &mut raw).unwrap();
        raw
    };
    let (before, raw) = (all(&front, "c"), write(&front));
    alone.import(Some("c"), false, &mut &raw[..]).unwrap();
    assert!(all(&alone, "c") == before && alone.parts_held() == 0);
    // Back to the cells, under a new name and in place of the first one.
    front.import(Some("d"), false, &mut &write(&alone)[..]).unwrap();
    front.import(Some("c"), true, &mut &raw[..]).unwrap();
    assert!(["c", "d"].iter().all(|n| all(&front, n) == before && front.get(n).unwrap().placed.is_some()));
    assert_eq!(front.parts_held(), 6, "the parts of the first one are gone");
    assert!(front.import(Some("e"), false, &mut &raw[..raw.len() - 1]).is_err());
    assert!(front.get("e").is_err() && front.parts_held() == 6);
}

/// Readers see all changes of a batch or none, and nobody waits for ever.
#[test]
fn a_batch_becomes_visible_at_once() {
    divide();
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    let send = |method: &str, path: &str, body: Value| ask(&db, &Access::Full, method, path, &body);
    send("PUT", "collections/c", json!({"vectors": {}, "shard_number": 8}));
    let put = |n: usize| {
        let list: Vec<Value> =
            (0..200).map(|i| json!({"id": i, "vector": {}, "payload": {"n": n}})).collect();
        send("PUT", "collections/c/points", json!({"points": list}))
    };
    put(0);
    let end = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                let mut different = std::collections::HashSet::new();
                while !end.load(std::sync::atomic::Ordering::SeqCst) {
                    let got = send("POST", "collections/c/facet", json!({"key": "n", "limit": 100}));
                    let got: Value = serde_json::from_str(&got).unwrap();
                    assert_eq!(got["hits"].as_array().unwrap().len(), 1, "{got}");
                    different.insert(got.to_string());
                }
                assert!(different.len() > 3);
            });
        }
        (1..60).for_each(|n| drop(put(n)));
        end.store(true, std::sync::atomic::Ordering::SeqCst);
    });
}

fn files(dir: &Path) -> Vec<String> {
    let all = std::fs::read_dir(dir.join("index")).into_iter().flatten().flatten();
    all.map(|f| f.file_name().to_string_lossy().into_owned()).filter(|n| n.ends_with(".graph")).collect()
}

/// Every part has its own index, also in the files.
#[test]
fn parts_keep_their_indexes() {
    divide();
    let dir = tempfile::tempdir().unwrap();
    let mut r = Random(3);
    let near = |r: &mut Random| -> Vec<f64> { (0..16).map(|_| r.below(10_000) as f64 / 1e4 - 0.5).collect() };
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let start = std::time::Instant::now();
        while !done() {
            assert!(start.elapsed().as_secs() < 120, "{what}");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    };
    let config = json!({"vectors": {"size": 16, "distance": "Euclid"}, "shard_number": 3, "hnsw_config": {"full_scan_threshold": 1}});
    let send = |db: &Db, method: &str, path: &str, body: Value| ask(db, &Access::Full, method, path, &body);
    let db = Db::open(dir.path()).unwrap();
    send(&db, "PUT", "collections/c", config);
    for from in (0..12_000).step_by(1000) {
        let list: Vec<Value> =
            (from..from + 1000).map(|i| json!({"id": i, "vector": near(&mut r)})).collect();
        send(&db, "PUT", "collections/c/points", json!({"points": list}));
    }
    let indexed = |db: &Db| db.get("c").unwrap().read().state().indexed;
    wait("the parts are indexed", &|| indexed(&db) == 12_000 && files(dir.path()).len() == 3);
    let recall = |db: &Db, r: &mut Random| {
        let mut found = 0;
        for _ in 0..50 {
            let q = near(r);
            let ids = |exact: bool| -> Vec<Value> {
                let body = json!({"query": q, "limit": 10, "params": {"exact": exact}});
                let got: Value =
                    serde_json::from_str(&send(db, "POST", "collections/c/points/query", body)).unwrap();
                got["points"].as_array().unwrap().iter().map(|p| p["id"].clone()).collect()
            };
            let right = ids(true);
            found += ids(false).iter().filter(|i| right.contains(i)).count();
        }
        found
    };
    assert!(recall(&db, &mut r) > 490);
    drop(db);
    let start = std::time::Instant::now();
    let db = Db::open(dir.path()).unwrap();
    wait("the indexes are read", &|| indexed(&db) == 12_000);
    println!("indexes read in {:.1?}", start.elapsed());
    assert_eq!(files(dir.path()).len(), 3);
    assert!(recall(&db, &mut r) > 490);
    send(&db, "DELETE", "collections/c", Value::Null);
    drop(db);
    let _db = Db::open(dir.path()).unwrap();
    assert_eq!(files(dir.path()).len(), 0);
}
