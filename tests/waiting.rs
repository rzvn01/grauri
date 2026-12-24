//! The storage stands still while more writes arrive than there are threads for changes. Everybody
//! else still gets answers, and the writes go on when the storage does.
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

fn write(id: usize) -> String {
    format!(r#"{{"points":[{{"id":{id},"vector":[1,2],"payload":{{"n":{id}}}}}]}}"#)
}

#[test]
fn reads_go_on_while_all_writes_wait_for_the_storage() {
    const WRITES: usize = 600;
    let dir = tempfile::tempdir().unwrap();
    let hold = dir.path().join("hold");
    // Two ports, after those of the other tests.
    let port = std::env::var("ORDER_PORT").map_or(8500, |p| p.parse::<u16>().unwrap()) + 4;
    let address = format!("127.0.0.1:{port}");
    let mut server = Command::new(env!("CARGO_BIN_EXE_grauri"));
    // As a leader, it also looks at `OWNER` before it answers those who want the newest state.
    server
        .env("GRAURI_DATA", dir.path().join("data"))
        .env("GRAURI_ADDRESS", &address)
        .env("GRAURI_GRPC_ADDRESS", format!("127.0.0.1:{}", port + 1))
        .env("GRAURI_ADVERTISE", "127.0.0.1")
        .env("GRAURI_SYNC_HOLD", &hold)
        .stdout(Stdio::null());
    let mut server = Server(server.spawn().unwrap());
    let ask = |method: &str, path: &str, body: &str, seconds: u64| {
        let answer = Http::new(&address, Duration::from_secs(seconds)).send(method, path, body);
        answer.map_err(|e| format!("{path}: {e}"))
    };
    let start = Instant::now();
    while !ask("GET", "/metrics", "", 1).is_ok_and(|a| a.1.contains("grauri_leader 1")) {
        assert!(server.0.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(40));
        std::thread::sleep(Duration::from_millis(50));
    }
    let new = r#"{"vectors":{"size":2,"distance":"Dot"}}"#;
    assert_eq!(ask("PUT", "/collections/c", new, 20).unwrap().0, 200);
    let put = "/collections/c/points?wait=true";
    assert_eq!(ask("PUT", put, &write(0), 20).unwrap().0, 200);

    std::fs::write(&hold, "").unwrap();
    let mut writes: Vec<Http> = (0..WRITES).map(|_| Http::new(&address, Duration::from_secs(60))).collect();
    for (id, http) in writes.iter_mut().enumerate() {
        http.begin("PUT", put, &write(1 + id)).unwrap();
    }
    std::thread::sleep(Duration::from_secs(1));
    let search = r#"{"vector":[1,2],"limit":10}"#;
    for _ in 0..20 {
        for (method, path, body) in [
            ("GET", "/healthz", ""),
            ("GET", "/metrics", ""),
            ("POST", "/collections/c/points/search", search),
            ("POST", "/collections/c/points/search?consistency=all", search),
        ] {
            let (status, text) = ask(method, path, body, 5).unwrap();
            assert_eq!(status, 200, "{path}: {text}");
            // Nothing that waits for the storage is visible.
            assert!(body.is_empty() || text.matches("\"id\"").count() == 1, "{text}");
        }
    }
    std::fs::remove_file(&hold).unwrap();
    for http in &mut writes {
        let (status, text) = http.finish().unwrap();
        assert_eq!(status, 200, "{text}");
    }
    let (_, count) = ask("POST", "/collections/c/points/count", "{}", 20).unwrap();
    assert!(count.contains(&format!("\"count\":{}", WRITES + 1)), "{count}");
}
