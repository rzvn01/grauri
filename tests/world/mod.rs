//! Clients that write, change and delete the same points at the same time.
//!
//! What the answers promise is checked with rules that hold for every order in which changes
//! at the same time can happen:
//!
//! * `MIXED` points are written, changed and deleted by all. The last state must not be older
//!   than a change that began after it was written.
//! * Of `OWN` points, each client changes its own field and vector. Nobody else may undo it.
//! * A `ONCE` point is only written if it does not exist, so the first one wins for ever.
//! * A `STEP` point counts. Each number is written by one client, which has seen the last one.
//! * A `MOVE` point belongs to one client. Others delete it only while it is in group 1.
use grauri::access::Access;
use grauri::api;
use grauri::db::Db;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const MIXED: Range<u64> = 0..4;
pub const OWN: Range<u64> = 100..104;
const STEP: Range<u64> = 200..202;
const MOVE: u64 = 300;
const ONCE: u64 = 1000;
/// Numbers of changes are below this.
const MANY: u64 = 1_000_000;

pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

/// Sends a request until it was answered, and gives the result.
pub trait Client {
    fn send(&mut self, method: &str, path: &str, body: &Value) -> Value;

    fn points(&mut self, ids: &[u64]) -> BTreeMap<u64, Value> {
        let body = json!({"ids": ids, "with_payload": true, "with_vector": true});
        by_id(&self.send("POST", "collections/c/points?consistency=all", &body))
    }

    fn put(&mut self, mut rest: Value, ids: &[u64], payload: &Value, vector: &Value) {
        let one = |id: &u64| json!({"id": id, "payload": payload, "vector": vector});
        rest["points"] = ids.iter().map(one).collect();
        self.send("PUT", "collections/c/points?wait=true", &rest);
    }

    /// Everything, as this server has it.
    fn dump(&mut self) -> BTreeMap<u64, Value> {
        let (mut all, mut from) = (BTreeMap::new(), Value::Null);
        loop {
            let body = json!({"limit": 1000, "offset": from, "with_payload": true, "with_vector": true});
            let mut page = self.send("POST", "collections/c/points/scroll", &body);
            all.extend(by_id(&page["points"]));
            from = page["next_page_offset"].take();
            if from.is_null() {
                return all;
            }
        }
    }
}

fn by_id(points: &Value) -> BTreeMap<u64, Value> {
    points.as_array().unwrap().iter().map(|p| (p["id"].as_u64().unwrap(), p.clone())).collect()
}

pub struct Direct(pub Arc<Db>);

impl Client for Direct {
    fn send(&mut self, method: &str, path: &str, body: &Value) -> Value {
        let parts: Vec<&str> = path.split('?').next().unwrap().split('/').collect();
        let answer = api::handle(&self.0, &Access::Full, method, &parts, &[], body.clone());
        answer.unwrap_or_else(|e| panic!("{method} {path} {body}: {e:?}"))
    }
}

enum What {
    Put(u64),
    /// The field of this client gets this number.
    Set(u64, u64),
    Delete,
}

/// A change of a mixed point, and when it began and was answered.
struct Change {
    id: u64,
    what: What,
    start: u64,
    end: u64,
}

pub struct World {
    clients: u64,
    pub stop: AtomicBool,
    clock: AtomicU64,
    /// Finished rounds of all clients.
    pub done: AtomicU64,
    changes: Mutex<Vec<Change>>,
    /// The last number of each client in its own field, its own vector and its own point.
    pub fields: Vec<AtomicU64>,
    vectors: Vec<AtomicU64>,
    moved: Vec<AtomicU64>,
    /// How often somebody tried to write a point once.
    tries: AtomicU64,
    /// Who wrote a point first, and who wrote each number of a point that counts.
    first: Mutex<BTreeMap<u64, u64>>,
    steps: Mutex<BTreeMap<(u64, u64), u64>>,
}

/// Ends the others too if one of them fails, or the test would wait for ever.
pub struct Stop<'a>(pub &'a World);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.stop.store(true, SeqCst);
    }
}

impl World {
    pub fn new(clients: u64, parts: usize, c: &mut dyn Client) -> World {
        let mut vectors = json!({"v": {"size": 2, "distance": "Dot"}});
        (0..clients).for_each(|n| vectors[format!("own{n}")] = json!({"size": 1, "distance": "Dot"}));
        c.send("PUT", "collections/c", &json!({"vectors": vectors, "shard_number": parts}));
        c.put(json!({}), &OWN.collect::<Vec<_>>(), &json!({"kind": "own"}), &json!({}));
        c.put(json!({}), &STEP.collect::<Vec<_>>(), &json!({"n": 0, "by": 0}), &json!({}));
        let zeros = || (0..clients).map(|_| AtomicU64::new(0)).collect();
        World {
            clients,
            stop: AtomicBool::new(false),
            clock: AtomicU64::new(1),
            done: AtomicU64::new(0),
            changes: Mutex::default(),
            fields: zeros(),
            vectors: zeros(),
            moved: zeros(),
            tries: AtomicU64::new(0),
            first: Mutex::default(),
            steps: Mutex::default(),
        }
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(SeqCst)
    }

    fn now(&self) -> u64 {
        self.clock.fetch_add(1, SeqCst)
    }

    fn note(&self, id: u64, what: What, start: u64) {
        let end = self.now();
        self.changes.lock().unwrap().push(Change { id, what, start, end });
    }

    /// Somebody has seen this point.
    fn see(&self, id: u64, p: &Value) {
        let p = &p["payload"];
        let by = p["by"].as_u64().unwrap();
        if id >= ONCE {
            let first = *self.first.lock().unwrap().entry(id).or_insert(by);
            assert_eq!(first, by, "point {id} was written twice");
        } else {
            let n = p["n"].as_u64().unwrap();
            let known = *self.steps.lock().unwrap().entry((id, n)).or_insert(by);
            assert_eq!(known, by, "two clients have written number {n} of point {id}");
        }
    }

    pub fn work(&self, me: u64, seed: u64, c: &mut dyn Client) {
        let _stop = Stop(self);
        let mut r = Random(seed * 100 + me);
        let own: Vec<u64> = OWN.collect();
        let (field, vector) = (format!("p{me}"), format!("own{me}"));
        for n in 1.. {
            if self.stopped() {
                return;
            }
            assert!(n < MANY);
            let by = me * MANY + n;
            match r.below(14) {
                0..5 => {
                    let one = r.below(4);
                    let ids = [one, (one + 1 + r.below(3)) % 4];
                    let start = self.now();
                    c.put(json!({}), &ids, &json!({"by": by}), &json!({"v": [me, n]}));
                    ids.into_iter().for_each(|id| self.note(id, What::Put(by), start));
                }
                5..7 => {
                    let (id, start) = (r.below(4), self.now());
                    let body = json!({"payload": {format!("s{me}"): n}, "points": [id]});
                    c.send("POST", "collections/c/points/payload?wait=true", &body);
                    self.note(id, What::Set(me, n), start);
                }
                7 => {
                    let (id, start) = (r.below(4), self.now());
                    c.send("POST", "collections/c/points/delete?wait=true", &json!({"points": [id]}));
                    self.note(id, What::Delete, start);
                }
                8 => {
                    let mut body = json!({"payload": {&field: n}});
                    if r.below(2) == 0 {
                        body["points"] = json!(own);
                    } else {
                        body["filter"] = json!({"must": [{"key": "kind", "match": {"value": "own"}}]});
                    }
                    c.send("POST", "collections/c/points/payload?wait=true", &body);
                    self.fields[me as usize].store(n, SeqCst);
                    let found = c.points(&own);
                    let right = |p: &Value| p["payload"][&field] == n;
                    assert!(found.len() == 4 && found.values().all(right), "{field} is not {n}: {found:?}");
                }
                9 => {
                    let one = |id: &u64| json!({"id": id, "vector": {&vector: [n]}});
                    let points: Vec<Value> = own.iter().map(one).collect();
                    c.send("PUT", "collections/c/points/vectors?wait=true", &json!({"points": points}));
                    self.vectors[me as usize].store(n, SeqCst);
                    let found = c.points(&own);
                    let right = |p: &Value| p["vector"][&vector][0].as_f64() == Some(n as f64);
                    assert!(found.len() == 4 && found.values().all(right), "{vector} is not {n}: {found:?}");
                }
                10 => {
                    // All clients try the same point at about the same time.
                    let id = ONCE + self.tries.fetch_add(1, SeqCst) / self.clients;
                    c.put(json!({"update_mode": "insert_only"}), &[id], &json!({"by": by}), &json!({}));
                    self.see(id, &c.points(&[id])[&id]);
                }
                11 => {
                    let id = STEP.start + r.below(2);
                    let last = &c.points(&[id])[&id];
                    self.see(id, last);
                    let last = last["payload"]["n"].as_u64().unwrap();
                    let same = json!({"must": [{"key": "n", "match": {"value": last}}]});
                    let rest = json!({"update_mode": "update_only", "update_filter": same});
                    c.put(rest, &[id], &json!({"n": last + 1, "by": by}), &json!({}));
                    let found = &c.points(&[id])[&id];
                    self.see(id, found);
                    assert!(found["payload"]["n"].as_u64() > Some(last), "nobody has written after {last}");
                }
                12 => {
                    let id = MOVE + me;
                    c.put(json!({}), &[id], &json!({"g": 1, "n": n}), &json!({}));
                    c.put(json!({}), &[id], &json!({"g": 2, "n": n}), &json!({}));
                    self.moved[me as usize].store(n, SeqCst);
                    let found = c.points(&[id]);
                    assert!(found.get(&id).is_some_and(|p| p["payload"]["n"] == n), "{id}, {n}: {found:?}");
                }
                _ => {
                    let first = json!({"must": [{"key": "g", "match": {"value": 1}}]});
                    c.send("POST", "collections/c/points/delete?wait=true", &json!({"filter": first}));
                }
            }
            self.done.fetch_add(1, SeqCst);
        }
    }

    /// Changes the settings and takes them back, for which no change of points may be on its way.
    pub fn settings(&self, n: u64, c: &mut dyn Client) {
        let index = json!({"field_name": "g", "field_schema": "integer"});
        c.send("PUT", "collections/c/index?wait=true", &index);
        let new = json!({"metadata": {"n": n}, "hnsw_config": {"m": 8 + n % 2}});
        c.send("PATCH", "collections/c", &new);
        let vector = json!({"dense": {"size": 1, "distance": "Dot"}});
        c.send("PUT", "collections/c/vectors/extra?wait=true", &vector);
        c.send("DELETE", "collections/c/vectors/extra?wait=true", &Value::Null);
        c.send("DELETE", "collections/c/index/g?wait=true", &Value::Null);
    }

    /// Looks at points while they change. Whatever it sees has to stay true.
    pub fn watch(&self, c: &mut dyn Client) {
        let _stop = Stop(self);
        while !self.stopped() {
            let last = ONCE + self.tries.load(SeqCst) / self.clients;
            let ids: Vec<u64> = MIXED.chain(STEP).chain(last.saturating_sub(3).max(ONCE)..=last).collect();
            for (id, p) in c.points(&ids) {
                if MIXED.contains(&id) {
                    from_one_request(&p);
                } else {
                    self.see(id, &p);
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Compares the last state with what was answered. All clients have stopped.
    pub fn judge(&self, all: &BTreeMap<u64, Value>) {
        let changes = self.changes.lock().unwrap();
        for id in MIXED {
            let own: Vec<&Change> = changes.iter().filter(|x| x.id == id).collect();
            let Some(p) = all.get(&id) else {
                let deleted = own.iter().filter(|x| matches!(x.what, What::Delete)).map(|x| x.end).max();
                let later = |x: &&&Change| matches!(x.what, What::Put(_)) && Some(x.start) > deleted;
                assert_eq!(own.iter().filter(later).count(), 0, "point {id} is lost");
                continue;
            };
            from_one_request(p);
            let by = p["payload"]["by"].as_u64().unwrap();
            let last = own.iter().find(|x| matches!(x.what, What::Put(b) if b == by)).unwrap();
            for x in &own {
                match x.what {
                    What::Set(client, n) => {
                        let found = p["payload"][format!("s{client}")].as_u64();
                        assert!(x.start < last.end || found >= Some(n), "point {id} has lost {n}: {p}");
                        assert!(x.end > last.start || found != Some(n), "{n} came back in point {id}: {p}");
                    }
                    What::Put(_) | What::Delete => {
                        assert!(x.start <= last.end, "point {id} was changed after {by}: {p}")
                    }
                }
            }
        }
        for (id, client) in OWN.flat_map(|id| (0..self.clients).map(move |c| (id, c))) {
            let (p, c) = (&all[&id], client as usize);
            let field = p["payload"][format!("p{client}")].as_u64().unwrap_or(0);
            let vector = p["vector"][format!("own{client}")][0].as_f64().unwrap_or(0.0);
            assert_eq!(field, self.fields[c].load(SeqCst), "field of {client} in {p}");
            assert_eq!(vector, self.vectors[c].load(SeqCst) as f64, "vector of {client} in {p}");
        }
        for (client, n) in self.moved.iter().enumerate().filter(|(_, n)| n.load(SeqCst) > 0) {
            let id = MOVE + client as u64;
            assert!(all.get(&id).is_some_and(|p| p["payload"]["n"] == n.load(SeqCst)), "point {id} is lost");
        }
        all.range(ONCE..).chain(all.range(STEP)).for_each(|(id, p)| self.see(*id, p));
        let first = self.first.lock().unwrap();
        assert!(first.keys().all(|id| all.contains_key(id)), "a point that was seen is lost");
        for (id, n) in self.steps.lock().unwrap().keys() {
            assert!(all[id]["payload"]["n"].as_u64() >= Some(*n), "number {n} of point {id} is lost");
        }
        println!("{} rounds, {} mixed changes, {} once", self.done.load(SeqCst), changes.len(), first.len());
    }
}

/// Payload and vector of a mixed point come from the same request.
fn from_one_request(p: &Value) {
    let by = p["payload"]["by"].as_u64().unwrap_or_else(|| panic!("nobody wrote {p}"));
    let vector = [0, 1].map(|i| p["vector"]["v"][i].as_f64());
    assert_eq!(vector, [by / MANY, by % MANY].map(|x| Some(x as f64)), "{p}");
}

pub fn until(what: &str, seconds: u64, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(seconds);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}
