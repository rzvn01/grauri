//! Two servers on the same data while many clients change the same points, and leaders that end
//! or stand still at every step of a write and of a takeover.
use grauri::db::Db;
use serde_json::{json, Value};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

#[path = "../src/bin/writes/http.rs"]
mod http;
mod world;
use http::Http;
use world::{until, Client, Direct, Random, Stop, World};

/// Servers with the same data.
struct Servers<'a> {
    dir: &'a Path,
    port: u16,
    all: [Option<Child>; 3],
}

impl Drop for Servers<'_> {
    fn drop(&mut self) {
        (0..3).for_each(|i| self.end(i));
    }
}

impl Servers<'_> {
    fn address(port: u16, i: usize) -> String {
        format!("127.0.0.1:{}", port + 2 * i as u16)
    }

    fn start(&mut self, i: usize, crash: Option<&str>) {
        let log = self.dir.join(format!("server-{i}.txt"));
        let log = std::fs::OpenOptions::new().create(true).append(true).open(log).unwrap();
        let mut c = Command::new(env!("CARGO_BIN_EXE_grauri"));
        c.env("GRAURI_DATA", self.dir.join("data"))
            .env("GRAURI_ADDRESS", Self::address(self.port, i))
            .env("GRAURI_GRPC_ADDRESS", format!("127.0.0.1:{}", self.port + 2 * i as u16 + 1))
            .env("GRAURI_ADVERTISE", "127.0.0.1")
            .env("GRAURI_TAKEOVER_SECONDS", "2")
            .env("GRAURI_SYNC_DELAY_MS", "2")
            .env("GRAURI_FLUSH_BYTES", "100000")
            .env_remove("GRAURI_CRASH_AT")
            .stdout(Stdio::null())
            .stderr(log);
        if let Some(at) = crash {
            c.env("GRAURI_CRASH_AT", at);
        }
        self.all[i] = Some(c.spawn().unwrap());
        until("the server is not ready", 40, || {
            assert!(self.runs(i), "server {i} ended at its start, see server-{i}.txt");
            self.ask(i, "/readyz").is_some()
        });
    }

    fn ask(&self, i: usize, path: &str) -> Option<String> {
        let mut http = Http::new(&Self::address(self.port, i), Duration::from_secs(1));
        http.send("GET", path, "").ok().filter(|a| a.0 == 200).map(|a| a.1)
    }

    fn leads(&self, i: usize) -> bool {
        self.ask(i, "/metrics").is_some_and(|m| m.contains("grauri_leader 1"))
    }

    fn leader(&self) -> usize {
        let mut found = None;
        until("nobody leads", 40, || {
            found = (0..3).find(|i| self.leads(*i));
            found.is_some()
        });
        found.unwrap()
    }

    fn runs(&mut self, i: usize) -> bool {
        self.all[i].as_mut().is_some_and(|c| c.try_wait().unwrap().is_none())
    }

    fn signal(&self, i: usize, signal: i32) {
        let id = self.all[i].as_ref().unwrap().id() as i32;
        // SAFETY: only sends a signal to a process that nobody has waited for.
        assert_eq!(unsafe { libc::kill(id, signal) }, 0);
    }

    fn end(&mut self, i: usize) {
        if let Some(mut c) = self.all[i].take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

struct Remote {
    all: [Http; 2],
    random: Random,
}

impl Remote {
    fn new(port: u16, seed: u64) -> Remote {
        // Longer than a server tries to reach the leader.
        let one = |i| Http::new(&Servers::address(port, i), Duration::from_secs(40));
        Remote { all: [one(0), one(1)], random: Random(seed) }
    }
}

impl Client for Remote {
    fn send(&mut self, method: &str, path: &str, body: &Value) -> Value {
        let body = if body.is_null() { String::new() } else { body.to_string() };
        let end = Instant::now() + Duration::from_secs(90);
        loop {
            let to = self.random.below(2) as usize;
            let why = match self.all[to].send(method, &format!("/{path}"), &body) {
                Ok((200, text)) => return serde_json::from_str::<Value>(&text).unwrap()["result"].take(),
                Ok((503, text)) => text,
                Ok((status, text)) => panic!("{method} {path} {body}: {status} {text}"),
                // It ended, so nothing of this request is still going on there.
                Err(e) => e.to_string(),
            };
            assert!(Instant::now() < end, "{method} {path} gets no answer: {why}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Where a leader ends. The first ones are on the way to the lead, the others in a write, and
/// the last ones while a log becomes a segment or segments are merged. The number is how many such moments pass before.
const CRASHES: [&str; 15] = [
    "manifest-before-link:1",
    "manifest-after-link:1",
    "claimed:1",
    "owner-written:1",
    "files-before-commit:1",
    "committed-before-cleanup:1",
    "log-half-written:60",
    "log-before-sync:80",
    "log-after-sync:70",
    "handed-over:150",
    "written-before-visible:170",
    "visible-before-answer:190",
    "files-before-commit:4",
    "segment-half-written:5",
    "merged-before-commit:1",
];

#[test]
fn nothing_is_lost_or_mixed_up_when_leaders_end_at_any_step() {
    let dir = tempfile::tempdir().unwrap();
    // Four ports from here on.
    let port = std::env::var("ORDER_PORT").map_or(8500, |p| p.parse().unwrap());
    let mut servers = Servers { dir: dir.path(), port, all: [None, None, None] };
    (0..2).for_each(|i| servers.start(i, None));
    servers.leader();
    let clients = 8;
    let world = World::new(clients, 1, &mut Remote::new(port, 0));
    std::thread::scope(|s| {
        let world = &world;
        let _stop = Stop(world);
        for me in 0..clients {
            s.spawn(move || world.work(me, 7, &mut Remote::new(port, me)));
        }
        s.spawn(move || world.watch(&mut Remote::new(port, 99)));
        // Such a request can be in front of a gate when the leader loads its data again.
        s.spawn(move || {
            let _stop = Stop(world);
            let mut c = Remote::new(port, 98);
            for n in 0.. {
                if world.stopped() {
                    return;
                }
                world.settings(n, &mut c);
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        let goes_on = |when: &str| {
            let before = world.done.load(SeqCst);
            until(when, 40, || world.stopped() || world.done.load(SeqCst) > before + 100);
            assert!(!world.stopped(), "a client failed: {when}");
        };
        for (n, crash) in CRASHES.into_iter().enumerate() {
            let old = servers.leader();
            let new = 1 - old;
            // The next leader is the one that will end.
            servers.end(new);
            servers.start(new, Some(crash));
            if n % 2 == 0 {
                servers.end(old);
            } else {
                // A planned stop hands the lead over at once.
                servers.signal(old, libc::SIGTERM);
                until("the server does not stop", 40, || !servers.runs(old));
            }
            until("nobody takes over", 40, || !servers.runs(new) || servers.leads(new));
            servers.start(old, None);
            until(&format!("{crash} does not happen"), 60, || !servers.runs(new));
            until("nobody takes over", 40, || servers.leads(old));
            servers.start(new, None);
            goes_on(crash);
        }
        for _ in 0..3 {
            let old = servers.leader();
            servers.signal(old, libc::SIGSTOP);
            until("nobody takes over", 40, || servers.leads(1 - old));
            // By now, most clients wait for the one that stands still.
            std::thread::sleep(Duration::from_millis(500));
            servers.signal(old, libc::SIGCONT);
            until("both lead", 40, || servers.ask(old, "/readyz").is_some() && !servers.leads(old));
            goes_on("after a standstill");
        }
    });
    let mut one = [0, 1].map(|i| {
        let http = || Http::new(&Servers::address(port, i), Duration::from_secs(40));
        Remote { all: [http(), http()], random: Random(0) }
    });
    let all = one[servers.leader()].dump();
    world.judge(&all);
    // Until it has caught up, a standby sends reads to the leader.
    std::thread::sleep(Duration::from_secs(1));
    until("the servers have different data", 20, || one.iter_mut().all(|c| c.dump() == all));
    drop(servers);
    let again = Db::open(&dir.path().join("data")).unwrap();
    assert!(Direct(again).dump() == all, "a restart finds something else");
}

/// The winner of a takeover ends before its first sign of life, so only the files tell the third
/// server about it.
#[test]
fn the_third_server_leads_when_the_winner_of_a_takeover_ends() {
    let dir = tempfile::tempdir().unwrap();
    // Six ports from here on. Those before are for other tests.
    let port = std::env::var("ORDER_PORT").map_or(8500, |p| p.parse::<u16>().unwrap()) + 6;
    let mut servers = Servers { dir: dir.path(), port, all: [None, None, None] };
    let send = |i: usize, method: &str, path: &str, body: Value| -> Value {
        let mut http = Http::new(&Servers::address(port, i), Duration::from_secs(40));
        let (status, text) = http.send(method, path, &body.to_string()).unwrap();
        assert_eq!(status, 200, "{method} {path}: {text}");
        serde_json::from_str::<Value>(&text).unwrap()["result"].take()
    };
    servers.start(0, None);
    servers.leader();
    send(0, "PUT", "/collections/c", json!({"vectors": {}}));
    let write = |i: usize, id: usize| {
        let points = json!([{"id": id, "vector": {}, "payload": {}}]);
        send(i, "PUT", "/collections/c/points?wait=true", json!({ "points": points }));
    };
    let steps = [
        ("claimed:1", libc::SIGKILL),
        ("claimed:1", libc::SIGTERM),
        ("owner-written:1", libc::SIGKILL),
        ("committed-before-cleanup:1", libc::SIGTERM),
    ];
    for (n, (crash, signal)) in steps.into_iter().enumerate() {
        let old = servers.leader();
        let (winner, third) = ((old + 1) % 3, (old + 2) % 3);
        servers.start(winner, Some(crash));
        servers.start(third, None);
        write(old, 2 * n);
        // It stands still until the other one has won.
        servers.signal(third, libc::SIGSTOP);
        servers.signal(old, signal);
        until(&format!("{crash} does not happen"), 40, || !servers.runs(old) && !servers.runs(winner));
        servers.signal(third, libc::SIGCONT);
        let start = Instant::now();
        until(&format!("the third one does not lead after {crash}"), 15, || servers.leads(third));
        // The winner could also have been slow, so it gets some time before the next try.
        assert!(start.elapsed() > Duration::from_secs(1), "after {crash}: {:?}", start.elapsed());
        write(third, 2 * n + 1);
        let found = send(third, "POST", "/collections/c/points/count", json!({"exact": true}));
        assert_eq!(found["count"], 2 * (n + 1), "after {crash}");
    }
}
