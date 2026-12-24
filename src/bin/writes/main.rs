//! Speed of writes through the server.
//!
//! usage: writes <address>[,<address>...] [clients=1,4,16] [points=1,100,1000] [collections=1,8]
//!               [searches=0] [stored=0] [what=upsert,payload] [seconds=5] [rounds=1] [dimensions=384]
//!
//! With several servers, for example an old and a new version, each round asks all of them one
//! after the other, and the first one is what the others are compared with. `upsert` writes new
//! points, `payload` changes the payload of points that exist. `searches` is how many clients
//! search meanwhile, one after the other; every search compares all points, so with `stored`
//! points in each collection before the start, it takes longer. All of it goes into collections
//! `writes-<n>`, which are removed again. The search index is off, because building it would
//! use the processors. GRAURI_API_KEY is the key.
mod http;
use http::Http;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(120);
/// Points of each client that `payload` changes.
const KNOWN: usize = 2000;

fn fail(why: String) -> ! {
    eprintln!("{why}");
    std::process::exit(1)
}

/// Numbers below 1, always the same ones.
fn vectors(dimensions: usize) -> Vec<String> {
    let mut x = 1u64;
    let mut number = || {
        x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        format!("0.{:06}", (x >> 33) % 1_000_000)
    };
    (0..64).map(|_| (0..dimensions).map(|_| number()).collect::<Vec<_>>().join(",")).collect()
}

struct Load<'a> {
    address: &'a str,
    clients: usize,
    points: usize,
    collections: usize,
    searches: usize,
    stored: usize,
    payload: bool,
    time: Duration,
    vectors: &'a [String],
}

impl Load<'_> {
    fn must(&self, http: &mut Http, method: &str, path: &str, body: &str) {
        match http.send(method, path, body) {
            Ok((200, _)) => {}
            Ok((status, text)) => fail(format!("{}: {method} {path}: {status} {text}", self.address)),
            Err(e) => fail(format!("{}: {method} {path}: {e}", self.address)),
        }
    }

    fn upsert(&self, ids: std::ops::Range<usize>) -> String {
        let one = |i: usize| {
            let v = &self.vectors[i % self.vectors.len()];
            format!(r#"{{"id":{i},"vector":[{v}],"payload":{{"number":{i},"text":"some words"}}}}"#)
        };
        format!(r#"{{"points":[{}]}}"#, ids.map(one).collect::<Vec<_>>().join(","))
    }

    /// Requests of one client, one after the other. Returns how long each of them took.
    fn client(&self, number: usize, stop: &AtomicBool, start: &std::sync::Barrier) -> Vec<Duration> {
        let mut http = Http::new(self.address, PATIENCE);
        let path = format!("/collections/writes-{}/points", number % self.collections);
        let first = number << 32;
        if self.payload {
            for from in (first..first + KNOWN).step_by(500) {
                self.must(&mut http, "PUT", &format!("{path}?wait=true"), &self.upsert(from..from + 500));
            }
        }
        start.wait();
        let (mut times, mut next) = (Vec::new(), 0);
        while !stop.load(Ordering::Relaxed) {
            let (method, path, body) = if self.payload {
                let ids: Vec<_> =
                    (next..next + self.points).map(|i| (first + i % KNOWN).to_string()).collect();
                let body = format!(r#"{{"points":[{}],"payload":{{"changed":{next}}}}}"#, ids.join(","));
                ("POST", format!("{path}/payload?wait=true"), body)
            } else {
                ("PUT", format!("{path}?wait=true"), self.upsert(first + next..first + next + self.points))
            };
            next += self.points;
            let begin = Instant::now();
            self.must(&mut http, method, &path, &body);
            times.push(begin.elapsed());
        }
        times
    }

    /// Searches of one client. Returns how many there were.
    fn search(&self, number: usize, stop: &AtomicBool, start: &std::sync::Barrier) -> usize {
        let mut http = Http::new(self.address, PATIENCE);
        let path = format!("/collections/writes-{}/points/search", number % self.collections);
        start.wait();
        let mut count = 0;
        while !stop.load(Ordering::Relaxed) {
            let v = &self.vectors[count % self.vectors.len()];
            self.must(&mut http, "POST", &path, &format!(r#"{{"vector":[{v}],"limit":10}}"#));
            count += 1;
        }
        count
    }

    /// Points per second.
    fn run(&self) -> f64 {
        let mut http = Http::new(self.address, PATIENCE);
        let dimensions = self.vectors[0].split(',').count();
        for n in 0..self.collections {
            let path = format!("/collections/writes-{n}");
            self.must(&mut http, "DELETE", &path, "");
            let config = format!(
                r#"{{"vectors":{{"size":{dimensions},"distance":"Dot"}},"hnsw_config":{{"m":0}}}}"#
            );
            self.must(&mut http, "PUT", &path, &config);
            // Ids that no client uses.
            let first = self.clients << 32;
            for from in (first..first + self.stored).step_by(500) {
                let ids = from..(from + 500).min(first + self.stored);
                self.must(&mut http, "PUT", &format!("{path}/points?wait=true"), &self.upsert(ids));
            }
        }
        let all = self.clients + self.searches + 1;
        let (stop, start) = (AtomicBool::new(false), std::sync::Barrier::new(all));
        let (mut times, searches, took) = std::thread::scope(|s| {
            let all: Vec<_> = (0..self.clients)
                .map(|n| {
                    let (stop, start) = (&stop, &start);
                    s.spawn(move || self.client(n, stop, start))
                })
                .collect();
            let searches: Vec<_> = (0..self.searches)
                .map(|n| {
                    let (stop, start) = (&stop, &start);
                    s.spawn(move || self.search(n, stop, start))
                })
                .collect();
            start.wait();
            let begin = Instant::now();
            std::thread::sleep(self.time);
            stop.store(true, Ordering::Relaxed);
            let times: Vec<_> = all.into_iter().flat_map(|t| t.join().expect("a client failed")).collect();
            let took = begin.elapsed();
            let searches: usize = searches.into_iter().map(|t| t.join().expect("a search failed")).sum();
            (times, searches, took)
        });
        (0..self.collections)
            .for_each(|n| self.must(&mut http, "DELETE", &format!("/collections/writes-{n}"), ""));
        times.sort();
        let at = |percent: usize| times[(times.len() * percent / 100).min(times.len() - 1)].as_secs_f64() * 1e3;
        let speed = (times.len() * self.points) as f64 / took.as_secs_f64();
        println!(
            "  {:22} {speed:9.0} points/s {:7.0} requests/s, median {:6.2} ms, 99 % {:6.2} ms, {:.0} searches/s",
            self.address,
            times.len() as f64 / took.as_secs_f64(),
            at(50),
            at(99),
            searches as f64 / took.as_secs_f64()
        );
        speed
    }
}

fn middle(all: &[f64]) -> f64 {
    let mut all = all.to_vec();
    all.sort_by(f64::total_cmp);
    (all[(all.len() - 1) / 2] + all[all.len() / 2]) / 2.0
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let known = [
        "clients", "points", "collections", "searches", "stored", "what", "seconds", "rounds", "dimensions",
    ];
    let right = |a: &String| a.split_once('=').is_some_and(|(k, _)| known.contains(&k));
    if args.is_empty() || !args[1..].iter().all(right) {
        fail(format!("usage: writes <address>[,<address>...] [{}=...]", known.join("=...] [")));
    }
    let given = |name: &str, default: &str| -> Vec<String> {
        let found = args.iter().find_map(|a| a.strip_prefix(name)?.strip_prefix('='));
        found.unwrap_or(default).split(',').map(String::from).collect()
    };
    let numbers = |name: &str, default: &str| -> Vec<usize> {
        let read = |v: String| match v.parse() {
            Ok(n) if n > 0 => n,
            Ok(0) if ["searches", "stored"].contains(&name) => 0,
            _ => fail(format!("{name} must be numbers above 0")),
        };
        given(name, default).into_iter().map(read).collect()
    };
    let servers: Vec<&str> = args[0].split(',').collect();
    let (seconds, rounds) = (numbers("seconds", "5")[0], numbers("rounds", "1")[0]);
    let vectors = vectors(numbers("dimensions", "384")[0]);
    let stored = numbers("stored", "0")[0];
    let mut table = Vec::new();
    for what in given("what", "upsert") {
        if !["upsert", "payload"].contains(&&what[..]) {
            fail("what must be upsert or payload".into());
        }
        for &collections in &numbers("collections", "1,8") {
            for &points in &numbers("points", "1,100,1000") {
                let both = |clients: usize| {
                    numbers("searches", "0").into_iter().map(move |searches| (clients, searches))
                };
                for (clients, searches) in numbers("clients", "1,4,16").into_iter().flat_map(both) {
                    let name = format!("{what}, {collections} collections, {clients} clients, {points} points each, {searches} searches");
                    println!("{name}");
                    let mut speeds = vec![Vec::new(); servers.len()];
                    for round in 0..rounds {
                        for i in 0..servers.len() {
                            // Nobody is always the first one.
                            let i = (i + round) % servers.len();
                            let time = Duration::from_secs(seconds as u64);
                            let (address, payload) = (servers[i], what == "payload");
                            let vectors = &vectors[..];
                            let load = Load {
                                address,
                                clients,
                                points,
                                collections,
                                searches,
                                stored,
                                payload,
                                time,
                                vectors,
                            };
                            speeds[i].push(load.run());
                        }
                    }
                    table.push((name, speeds));
                }
            }
        }
    }
    println!("\npoints per second, the middle of {rounds} rounds (lowest to highest)");
    for (name, speeds) in table {
        println!("{name}");
        for (server, all) in servers.iter().zip(&speeds) {
            let (low, high) = all.iter().fold((f64::MAX, 0.0f64), |m, s| (m.0.min(*s), m.1.max(*s)));
            let factor = middle(all) / middle(&speeds[0]);
            println!("  {server:22} {:9.0} ({low:.0} to {high:.0}), factor {factor:.2}", middle(all));
        }
    }
}
