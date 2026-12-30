//! What clients are told over HTTP when the server has too much to do or a request takes too
//! long: codes that say whether to send it again.
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server {
    process: Child,
    address: String,
    _dir: tempfile::TempDir,
}

impl Server {
    fn start() -> Server {
        let dir = tempfile::tempdir().unwrap();
        // Both are taken before one of them is free again, so they differ.
        let free = [(); 2].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let [address, grpc] = free.each_ref().map(|l| l.local_addr().unwrap().to_string());
        drop(free);
        let mut process = Command::new(env!("CARGO_BIN_EXE_grauri"))
            .env("GRAURI_DATA", dir.path())
            .env("GRAURI_ADDRESS", &address)
            .env("GRAURI_GRPC_ADDRESS", grpc)
            .env("GRAURI_MEMORY_MB", "0")
            .env_remove("GRAURI_API_KEY")
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        while TcpStream::connect(&address).is_err() {
            assert!(Instant::now() < end, "the server does not start");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(process.try_wait().unwrap().is_none(), "the server has ended");
        let server = Server { process, address, _dir: dir };
        assert_eq!(server.ask("PUT", "/collections/c", &json!({"vectors": {}})).0, 200);
        server
    }

    /// Sends a request. Nothing of its answer is read.
    fn begin(&self, method: &str, path: &str, body: &Value) -> TcpStream {
        let mut s = TcpStream::connect(&self.address).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let body = body.to_string();
        let kind = "connection: close\r\ncontent-type: application/json";
        let head = format!("host: grauri\r\n{kind}\r\ncontent-length: {}", body.len());
        s.write_all(format!("{method} {path} HTTP/1.1\r\n{head}\r\n\r\n{body}").as_bytes()).unwrap();
        s
    }

    /// Status, headers in small letters, and the rest of the answer.
    fn ask(&self, method: &str, path: &str, body: &Value) -> (u16, String, String) {
        let mut all = String::new();
        self.begin(method, path, body).read_to_string(&mut all).unwrap();
        let (head, body) = all.split_once("\r\n\r\n").unwrap();
        let status = head.split(' ').nth(1).unwrap().parse().unwrap();
        (status, head.to_lowercase(), body.to_string())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn a_request_that_takes_too_long_gets_408() {
    let server = Server::start();
    let points: Vec<Value> = (0..4000).map(|i| json!({"id": i, "vector": {}})).collect();
    let points = json!({"points": points});
    // Changes run to the end, whatever they ask for.
    for path in ["/collections/c/points?timeout=0", "/collections/c/points?wait=true&timeout=1"] {
        assert_eq!(server.ask("PUT", path, &points).0, 200, "{path}");
    }
    let count = |timeout: &str, conditions: usize| {
        let condition = json!({"is_empty": {"key": "a.b.c.d.e.f"}});
        let body = json!({"filter": {"must": vec![condition; conditions]}});
        server.ask("POST", &format!("/collections/c/points/count{timeout}"), &body)
    };
    // All these conditions for all these points take far longer than a second.
    let begin = Instant::now();
    let (status, head, body) = count("?timeout=1", 150_000);
    assert_eq!(status, 408, "{body}");
    assert!(body.contains("the request needs more than 1 second;"), "{body}");
    assert!(!head.contains("retry-after"), "{head}");
    assert!(begin.elapsed() < Duration::from_secs(20), "{:?}", begin.elapsed());
    for timeout in ["", "?timeout=1", "?timeout=1000000"] {
        let (status, _, body) = count(timeout, 1);
        assert!(status == 200 && body.contains("\"count\":4000"), "{timeout}: {body}");
    }
    for timeout in ["?timeout=0", "?timeout=-1", "?timeout=soon", "?timeout="] {
        let (status, _, body) = count(timeout, 1);
        assert!(status == 400 && body.contains("`timeout`"), "{timeout}: {status} {body}");
    }
}

#[test]
fn a_busy_server_answers_429_and_when_to_come_back() {
    let server = Server::start();
    let point = json!({"id": 1, "vector": {}, "payload": {"text": "x".repeat(100_000)}});
    assert_eq!(server.ask("PUT", "/collections/c/points", &json!({"points": [point]})).0, 200);
    let large = json!({"ids": vec![1; 1000]});
    // Each of these answers has 100 MB, and nobody reads more than its beginning.
    let lazy = [(); 3].map(|_| {
        let mut s = server.begin("POST", "/collections/c/points", &large);
        let mut start = [0; 12];
        s.read_exact(&mut start).unwrap();
        assert_eq!(&start, b"HTTP/1.1 200");
        s
    });
    let (status, head, body) = server.ask("POST", "/collections/c/points?timeout=1", &large);
    assert_eq!(status, 429, "{}", &body[..body.len().min(300)]);
    assert!(head.contains("\r\nretry-after: 1"), "{head}");
    assert!(body.contains("too many large answers at the same time"), "{body}");
    // Small answers go on.
    assert_eq!(server.ask("POST", "/collections/c/points", &json!({"ids": [1]})).0, 200);
    drop(lazy);
    let end = Instant::now() + Duration::from_secs(60);
    while server.ask("POST", "/collections/c/points?timeout=1", &large).0 != 200 {
        assert!(Instant::now() < end, "the memory of answers that nobody reads is not free again");
    }
    // An answer that is too large by itself is a mistake of the request.
    let (status, head, body) = server.ask("POST", "/collections/c/points", &json!({"ids": vec![1; 3000]}));
    assert!(status == 400 && body.contains("the answer would be too large"), "{status} {body}");
    assert!(!head.contains("retry-after"), "{head}");
}
