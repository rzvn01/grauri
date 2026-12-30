//! Real servers after their storage failed, after a file was damaged and after a crash, and a
//! start with a cache that holds data.
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[path = "../src/bin/writes/http.rs"]
mod http;
use http::Http;

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn until(what: &str, seconds: u64, mut done: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(seconds);
    while !done() {
        assert!(Instant::now() < end, "{what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A server that listens on `port` and on the one after it, with `more` settings.
fn command(data: &Path, port: u16, more: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_grauri"));
    c.env("GRAURI_DATA", data)
        .env("GRAURI_ADDRESS", format!("127.0.0.1:{port}"))
        .env("GRAURI_GRPC_ADDRESS", format!("127.0.0.1:{}", port + 1))
        .env_remove("GRAURI_CRASH_AT")
        .env_remove("GRAURI_CACHE")
        .envs(more.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    c
}

fn start(data: &Path, port: u16, more: &[(&str, &str)]) -> Server {
    ready(command(data, port, more), port)
}

fn ready(mut command: Command, port: u16) -> Server {
    let mut server = Server(command.spawn().unwrap());
    until("the server is not ready", 60, || {
        assert!(server.0.try_wait().unwrap().is_none(), "the server ended at its start");
        ask(port, "GET", "/readyz", "").is_some_and(|a| a.0 == 200)
    });
    server
}

fn ask(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    Http::new(&format!("127.0.0.1:{port}"), Duration::from_secs(20)).send(method, path, body).ok()
}

fn create(port: u16) {
    let made = ask(port, "PUT", "/collections/c", r#"{"vectors":{"size":1,"distance":"Dot"}}"#);
    assert_eq!(made.map(|m| m.0), Some(200));
}

fn put(port: u16, id: u64) -> Option<(u16, String)> {
    let body = format!(r#"{{"points":[{{"id":{id},"vector":[1.0]}}]}}"#);
    ask(port, "PUT", "/collections/c/points?wait=true", &body)
}

fn found(port: u16, id: u64) -> bool {
    ask(port, "GET", &format!("/collections/c/points/{id}"), "").is_some_and(|a| a.0 == 200)
}

/// How a start that is refused ends, and what it says.
fn refused(mut command: Command) -> (Option<i32>, String) {
    let mut server = Server(command.stderr(Stdio::piped()).spawn().unwrap());
    let mut end = None;
    until("the start is not refused", 30, || {
        end = server.0.try_wait().unwrap();
        end.is_some()
    });
    let mut said = String::new();
    server.0.stderr.take().unwrap().read_to_string(&mut said).unwrap();
    (end.unwrap().code(), said)
}

/// The gauge that says whether the writer of this server has failed.
fn stopped(port: u16) -> Option<String> {
    let metrics = ask(port, "GET", "/metrics", "")?.1;
    metrics.lines().find_map(|l| l.strip_prefix("grauri_writes_stopped ").map(String::from))
}

fn files(dir: &Path) -> BTreeMap<String, u64> {
    let all = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap());
    all.map(|f| (f.file_name().to_string_lossy().into_owned(), f.metadata().unwrap().len())).collect()
}

/// A single instance whose storage failed refuses writes and goes on answering searches. Nobody
/// else can take over, so after a minute it asks to be started again.
#[test]
fn a_single_instance_that_stopped_writing_asks_for_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (data, port) = (dir.path().join("data"), 8710);
    let _server = start(&data, port, &[]);
    create(port);
    assert_eq!(put(port, 1).map(|a| a.0), Some(200));
    assert_eq!(stopped(port).as_deref(), Some("0"));
    // From now on the owner cannot be read after a write, which is a failure of the storage.
    let failed = Instant::now();
    std::fs::remove_file(data.join("OWNER")).unwrap();
    let (code, said) = put(port, 2).unwrap();
    assert!(code == 507 && said.contains("restart after fixing the storage"), "{code} {said}");
    assert_eq!(stopped(port).as_deref(), Some("1"));
    let livez = || ask(port, "GET", "/livez", "").expect("no answer");
    assert!(livez().0 == 200 && found(port, 1));
    until("it never asks for a restart", 90, || livez().0 == 503);
    assert!(failed.elapsed() > Duration::from_secs(60), "after {:?}", failed.elapsed());
    assert!(livez().1.contains("only a restart"), "{}", livez().1);
    // The other probes do not change, and searches still work.
    assert!(found(port, 1) && !found(port, 2));
    assert_eq!(stopped(port).as_deref(), Some("1"));
    for path in ["/healthz", "/readyz"] {
        assert_eq!(ask(port, "GET", path, "").map(|a| a.0), Some(200), "{path}");
    }
}

/// With a standby the instances react by themselves as before: one of them reads the data
/// again and leads, and none asks for a restart.
#[test]
fn instances_with_a_standby_go_on_without_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (data, ports) = (dir.path().join("data"), [8720, 8722]);
    let shared = [("GRAURI_ADVERTISE", "127.0.0.1"), ("GRAURI_TAKEOVER_SECONDS", "2")];
    let _servers = ports.map(|p| start(&data, p, &shared));
    let leads = |p: u16| ask(p, "GET", "/metrics", "").is_some_and(|m| m.1.contains("grauri_leader 1"));
    until("nobody leads", 40, || ports.iter().any(|p| leads(*p)));
    create(ports[0]);
    assert_eq!(put(ports[0], 1).map(|a| a.0), Some(200));
    let failed = Instant::now();
    std::fs::remove_file(data.join("OWNER")).unwrap();
    until("nobody goes on writing", 60, || put(ports[1], 2).is_some_and(|a| a.0 == 200));
    while failed.elapsed() < Duration::from_secs(65) {
        for p in ports {
            assert_eq!(ask(p, "GET", "/livez", "").map(|a| a.0), Some(200), "{p}");
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    for p in ports {
        assert_eq!(stopped(p).as_deref(), Some("0"), "{p}");
        assert!(found(p, 1) && found(p, 2), "{p}");
    }
    assert_eq!(put(ports[0], 3).map(|a| a.0), Some(200));
}

/// A cache is emptied at every start. If it is the data directory or a copy of one, the start
/// is refused and no file is touched.
#[test]
fn a_cache_that_holds_data_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let (data, port) = (dir.path().join("data"), 8730);
    let server = start(&data, port, &[]);
    create(port);
    assert_eq!(put(port, 1).map(|a| a.0), Some(200));
    drop(server);
    let copy = dir.path().join("copy");
    std::fs::create_dir(&copy).unwrap();
    for name in files(&data).into_keys().filter(|n| data.join(n).is_file()) {
        std::fs::copy(data.join(&name), copy.join(&name)).unwrap();
    }
    for cache in [&data, &copy] {
        let before = files(cache);
        assert!(before.contains_key("OWNER") && before.keys().any(|n| n.starts_with("manifest-")));
        let (code, said) = refused(command(&data, port, &[("GRAURI_CACHE", cache.to_str().unwrap())]));
        assert_eq!(code, Some(2), "{said}");
        assert!(said.contains("the cache directory") && said.contains("GRAURI_CACHE"), "{said}");
        assert_eq!(files(cache), before);
    }
    let _server = start(&data, port, &[]);
    assert!(found(port, 1));
    // Also at the first start, when neither is there, and in another spelling.
    let new = dir.path().join("new");
    let mut first = command(Path::new("./new"), port + 2, &[("GRAURI_CACHE", "new")]);
    first.current_dir(dir.path());
    let (code, said) = refused(first);
    assert!(code == Some(2) && said.contains("is the data directory"), "{said}");
    assert!(files(&new).is_empty());
}

/// Every point of the collection, as a client gets it.
fn points(port: u16) -> serde_json::Value {
    let all = r#"{"limit":1000,"with_payload":true,"with_vector":true}"#;
    let (code, said) = ask(port, "POST", "/collections/c/points/scroll", all).unwrap();
    assert_eq!(code, 200, "{said}");
    serde_json::from_str::<serde_json::Value>(&said).unwrap()["result"]["points"].take()
}

/// A file is damaged while the server runs, and a merge finds it. A start would fail now. What
/// the server says is true: everything can be copied, a snapshot cannot be made.
#[test]
fn after_damage_everything_can_be_copied_to_another_server() {
    let dir = tempfile::tempdir().unwrap();
    let (data, port, other) = (dir.path().join("data"), 8750, 8752);
    // Every write of a point makes a file, and four files are merged.
    let small = [("GRAURI_FLUSH_BYTES", "1000")];
    let log = dir.path().join("log");
    let mut first = command(&data, port, &small);
    first.stderr(File::create(&log).unwrap());
    let server = ready(first, port);
    create(port);
    let text = "x".repeat(2000);
    let write = |id: u64| {
        let body = format!(r#"{{"points":[{{"id":{id},"vector":[1.0],"payload":{{"t":"{text}"}}}}]}}"#);
        ask(port, "PUT", "/collections/c/points?wait=true", &body).unwrap()
    };
    let segment = || files(&data).into_keys().find(|n| n.starts_with("seg-"));
    let mut id = 0;
    until("no file is made", 30, || {
        id += 1;
        assert_eq!(write(id).0, 200);
        segment().is_some()
    });
    let path = data.join(segment().unwrap());
    let mut raw = std::fs::read(&path).unwrap();
    let middle = raw.len() / 2;
    raw[middle] ^= 1;
    std::fs::write(&path, raw).unwrap();
    let mut said = String::new();
    until("the damage is not found", 30, || {
        let (code, answer) = write(id + 1);
        id += (code == 200) as u64;
        said = answer;
        code == 507
    });
    let advice = |said: &str| {
        assert!(said.contains("damaged data"), "{said}");
        assert!(said.contains("contents in memory are complete"), "{said}");
        assert!(said.contains("`grauri copy` before any restart"), "{said}");
        assert!(!said.contains("restart after"), "{said}");
    };
    advice(&said);
    advice(&std::fs::read_to_string(&log).unwrap());
    assert_eq!(stopped(port).as_deref(), Some("1"));
    for path in ["/snapshots", "/collections/c/snapshots"] {
        let (code, said) = ask(port, "POST", path, "").unwrap();
        assert_eq!(code, 507, "{said}");
        advice(&said);
    }
    let _target = start(&dir.path().join("other"), other, &[]);
    let [from, to] = [port, other].map(|p| format!("http://127.0.0.1:{p}"));
    let copied = Command::new(env!("CARGO_BIN_EXE_grauri")).args(["copy", &from, &to]).output().unwrap();
    assert!(copied.status.success(), "{}", String::from_utf8_lossy(&copied.stderr));
    let all = points(port);
    assert_eq!(all.as_array().unwrap().len() as u64, id);
    assert_eq!(points(other), all);
    drop(server);
    let (code, said) = refused(command(&data, port, &small));
    assert!(code == Some(3) && said.contains("damaged data"), "{code:?} {said}");
}

/// A server that ends while it publishes a manifest leaves the draft of it behind. The next
/// one removes it.
#[test]
fn the_draft_of_a_manifest_does_not_stay_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let (data, port) = (dir.path().join("data"), 8740);
    let drafts = || files(&data).into_keys().filter(|n| n.starts_with("tmp-")).count();
    // The first one is written to claim the directory, the second one with the new log.
    for nth in 1..=2 {
        let crash = format!("manifest-before-link:{nth}");
        let mut crashed = Server(command(&data, port, &[("GRAURI_CRASH_AT", &crash)]).spawn().unwrap());
        until("it does not end", 30, || crashed.0.try_wait().unwrap().is_some());
        assert_eq!(drafts(), 1, "{crash}");
        let _server = start(&data, port, &[]);
        assert_eq!(drafts(), 0, "{crash}");
    }
}
