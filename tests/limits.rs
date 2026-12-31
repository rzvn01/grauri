//! What clients are told over HTTP when the server has too much to do or a request takes too
//! long: codes that say whether to send it again.
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::time::{Duration, Instant};

/// An address that nobody uses. The system gives ports from 32768 on to connections, so one from
/// there could be taken again before the server has it.
fn free_address() -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let first = std::process::id() % 12_000;
    loop {
        let port = 20_000 + (first + NEXT.fetch_add(1, SeqCst)) % 12_000;
        let address = format!("127.0.0.1:{port}");
        if TcpListener::bind(&address).is_ok() {
            return address;
        }
    }
}

struct Server {
    process: Child,
    address: String,
    _dir: tempfile::TempDir,
}

const KEY: &str = "a key for tests";

impl Server {
    fn start() -> Server {
        Server::with_memory("0")
    }

    /// The memory in MB that it may use, 0 for no limit.
    fn with_memory(mb: &str) -> Server {
        let dir = tempfile::tempdir().unwrap();
        let (address, grpc) = (free_address(), free_address());
        let mut process = Command::new(env!("CARGO_BIN_EXE_grauri"))
            .env("GRAURI_DATA", dir.path())
            .env("GRAURI_ADDRESS", &address)
            .env("GRAURI_GRPC_ADDRESS", grpc)
            .env("GRAURI_MEMORY_MB", mb)
            .env("GRAURI_API_KEY", KEY)
            .env("GRAURI_TOKENS", "true")
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        // A connection alone says nothing: a program that another test is just starting has the ports
        // that were tried here for a moment, and drops whoever connects then.
        let answers = || {
            let mut s = TcpStream::connect(&address).ok()?;
            s.write_all(b"GET /healthz HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n").ok()?;
            let mut all = String::new();
            s.read_to_string(&mut all).ok()?;
            all.starts_with("HTTP/1.1 200").then_some(())
        };
        while answers().is_none() {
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
        self.begin_as(KEY, method, path, body)
    }

    fn begin_as(&self, key: &str, method: &str, path: &str, body: &Value) -> TcpStream {
        let mut s = TcpStream::connect(&self.address).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let body = body.to_string();
        let kind = "connection: close\r\ncontent-type: application/json";
        let head = format!("host: grauri\r\napi-key: {key}\r\n{kind}\r\ncontent-length: {}", body.len());
        s.write_all(format!("{method} {path} HTTP/1.1\r\n{head}\r\n\r\n{body}").as_bytes()).unwrap();
        s
    }

    /// Status, headers in small letters, and the rest of the answer.
    fn ask(&self, method: &str, path: &str, body: &Value) -> (u16, String, String) {
        self.ask_as(KEY, method, path, body)
    }

    fn ask_as(&self, key: &str, method: &str, path: &str, body: &Value) -> (u16, String, String) {
        let mut all = String::new();
        self.begin_as(key, method, path, body).read_to_string(&mut all).unwrap();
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

/// A token that depends on a point: looking for it has the limits of the request.
#[test]
fn the_check_of_a_token_that_takes_too_long_gets_408() {
    let server = Server::start();
    // The head of a request holds 64 KB, so the token is short and each point takes long.
    let values: Vec<u8> = [vec![0; 60], vec![1]].concat();
    for from in (0..60_000).step_by(20_000) {
        let one = |i: usize| json!({"id": i, "vector": {}, "payload": {"a": values}});
        let points: Vec<Value> = (from..from + 20_000).map(one).collect();
        assert_eq!(server.ask("PUT", "/collections/c/points", &json!({"points": points})).0, 200);
    }
    let token = |matches: Vec<Value>| {
        let exists = json!({"collection": "c", "matches": matches});
        let claims = json!({"access": "r", "value_exists": exists});
        let part = |v: &Value| grauri::token::encode(v.to_string().as_bytes());
        let signed = format!("{}.{}", part(&json!({"alg": "HS256", "typ": "JWT"})), part(&claims));
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, KEY.as_bytes());
        let signature = ring::hmac::sign(&key, signed.as_bytes());
        format!("{signed}.{}", grauri::token::encode(signature.as_ref()))
    };
    let count = "/collections/c/points/count?timeout=1";
    let has = json!({"key": "a", "value": 1});
    let (status, _, body) = server.ask_as(&token(vec![has.clone()]), "POST", count, &json!({}));
    assert!(status == 200 && body.contains("\"count\":60000"), "{status} {body}");
    // Every point has all these values but the last one.
    let mut many = vec![has; 1500];
    many.push(json!({"key": "a", "value": 2}));
    let begin = Instant::now();
    let (status, head, body) = server.ask_as(&token(many), "POST", count, &json!({}));
    assert!(status == 408 && body.contains("the request needs more than 1 second;"), "{status} {body}");
    assert!(!head.contains("retry-after"), "{head}");
    assert!(begin.elapsed() < Duration::from_secs(15), "{:?}", begin.elapsed());
}

/// Whoever repeats a request after 429 must have a chance.
#[test]
fn an_answer_too_large_for_the_memory_that_is_left_is_no_busy_server() {
    let server = Server::with_memory("128");
    let point = json!({"id": 1, "vector": {}, "payload": {"text": "x".repeat(100_000)}});
    assert_eq!(server.ask("PUT", "/collections/c/points", &json!({"points": [point]})).0, 200);
    let ask = |n: usize| server.ask("POST", "/collections/c/points?timeout=1", &json!({"ids": vec![1; n]}));
    let start = |text: &str| text[..text.len().min(300)].to_string();
    // It would have 180 MB, and nobody else asks.
    let (status, head, body) = ask(1800);
    assert_eq!(status, 400, "{}", start(&body));
    assert!(body.contains("too large for the memory that is left"), "{body}");
    assert!(!head.contains("retry-after"), "{head}");
    // Somebody has 20 MB and reads nothing of it but the beginning.
    let mut lazy = server.begin("POST", "/collections/c/points", &json!({"ids": vec![1; 200]}));
    let mut first = [0; 12];
    lazy.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"HTTP/1.1 200");
    let (status, head, body) = ask(1800);
    assert!(status == 429 && head.contains("\r\nretry-after: 1"), "{status} {}", start(&body));
    assert!(body.contains("too many large answers at the same time"), "{}", start(&body));
    assert_eq!(ask(1).0, 200, "small answers go on");
    drop(lazy);
    let end = Instant::now() + Duration::from_secs(60);
    while ask(1800).0 != 400 {
        assert!(Instant::now() < end, "the memory of an answer that nobody reads is not free again");
    }
    // What was refused left nothing behind.
    while ask(200).0 != 200 {
        assert!(Instant::now() < end, "an answer that fits is refused");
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
