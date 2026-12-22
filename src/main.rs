use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, State};
use axum::http::{header, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::serve::ListenerExt;
use grauri::access::{only_reads, Access, Keys, Secure, Tls};
use grauri::types::ApiError;
use grauri::{api, db::Db, grpc, snapshot, Error};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// The allocator of musl is slow with many threads.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

struct App {
    db: Arc<Db>,
    keys: Keys,
    limit: usize,
}

static REQUESTS: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);

/// Counts a finished gRPC request.
fn count(failed: bool) {
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    FAILURES.fetch_add(failed as u64, Ordering::Relaxed);
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn reply(code: StatusCode, body: &Value) -> Response {
    (code, [(header::CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

async fn serve(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let path = req.uri().path().to_string();
    match path.as_str() {
        "/healthz" | "/livez" | "/readyz" => return "ok".into_response(),
        "/" => {
            let v = json!({"title": "grauri", "version": api::API_LEVEL, "build": env!("CARGO_PKG_VERSION")});
            return reply(StatusCode::OK, &v);
        }
        _ => {}
    }
    match app.keys.check(req.headers()) {
        Access::Full => {}
        Access::ReadOnly if only_reads(req.method().as_str(), &path) => {}
        Access::ReadOnly => {
            return reply(StatusCode::FORBIDDEN, &json!({"status": {"error": "this API key can only read"}}));
        }
        Access::Denied => {
            return reply(StatusCode::UNAUTHORIZED, &json!({"status": {"error": "Must provide an API key"}}));
        }
    }
    if path == "/metrics" {
        return metrics(&app).into_response();
    }
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    let method = req.method().to_string();
    if path.contains("/snapshots/") && (method == "GET" || path.ends_with("/upload")) {
        return snapshot_file(app, req, &path, start).await;
    }
    let args: Vec<(String, String)> = req
        .uri()
        .query()
        .unwrap_or("")
        .split('&')
        .filter_map(|p| p.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect();
    let Ok(bytes) = to_bytes(req.into_body(), app.limit).await else {
        let msg = format!("request body is larger than {} bytes", app.limit);
        return reply(StatusCode::PAYLOAD_TOO_LARGE, &json!({"status": {"error": msg}}));
    };
    let work = app.clone();
    let result = tokio::task::spawn_blocking(move || {
        let body = match bytes.is_empty() {
            true => Value::Null,
            false => serde_json::from_slice(&bytes)
                .map_err(|e| ApiError::BadRequest(format!("Format error in JSON body: {e}")))?,
        };
        let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        api::handle(&work.db, &method, &parts, &args, body)
    });
    let (code, msg) = match result.await {
        Ok(Ok(v)) => {
            let time = start.elapsed().as_secs_f64();
            return reply(StatusCode::OK, &json!({"result": v, "status": "ok", "time": time}));
        }
        Ok(Err(ApiError::BadRequest(m))) => (StatusCode::BAD_REQUEST, m),
        Ok(Err(ApiError::NotFound(m))) => (StatusCode::NOT_FOUND, m),
        Ok(Err(ApiError::Conflict(m))) => (StatusCode::CONFLICT, m),
        Ok(Err(ApiError::Storage(Error::Fenced))) => {
            // Answers from this process would be outdated from now on.
            eprintln!("{}; stopping", Error::Fenced);
            std::process::exit(4);
        }
        Ok(Err(ApiError::Storage(e))) => {
            eprintln!("write failed: {e}");
            (
                StatusCode::INSUFFICIENT_STORAGE,
                format!("{e}. Reads still work; restart after fixing the storage"),
            )
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error, see the server log".into()),
    };
    FAILURES.fetch_add(1, Ordering::Relaxed);
    let time = start.elapsed().as_secs_f64();
    reply(code, &json!({"status": {"error": msg}, "time": time}))
}

/// Snapshots are sent and received as files instead of JSON.
async fn snapshot_file(app: Arc<App>, req: Request<Body>, path: &str, start: Instant) -> Response {
    let error = |code: StatusCode, m: String| reply(code, &json!({"status": {"error": m}}));
    let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
    let [_, collection, _, file] = &parts[..] else {
        return error(StatusCode::NOT_FOUND, "unknown path".into());
    };
    if req.method() == "GET" {
        let found = snapshot::path(&app.db, collection, file).ok();
        let Some(data) = found.and_then(|p| std::fs::read(p).ok()) else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        return ([(header::CONTENT_TYPE, "application/octet-stream")], data).into_response();
    }
    let Ok(mut form) = Multipart::from_request(req, &()).await else {
        return error(StatusCode::BAD_REQUEST, "a multipart form is required".into());
    };
    while let Ok(Some(field)) = form.next_field().await {
        if field.name() != Some("snapshot") {
            continue;
        }
        let Ok(data) = field.bytes().await else { break };
        let (work, name) = (app.clone(), collection.clone());
        return match tokio::task::spawn_blocking(move || work.db.import(&name, &data)).await {
            Ok(Ok(())) => {
                let time = start.elapsed().as_secs_f64();
                reply(StatusCode::OK, &json!({"result": true, "status": "ok", "time": time}))
            }
            Ok(Err(ApiError::Storage(e))) => error(StatusCode::INSUFFICIENT_STORAGE, e.to_string()),
            Ok(Err(ApiError::BadRequest(m) | ApiError::Conflict(m) | ApiError::NotFound(m))) => {
                error(StatusCode::BAD_REQUEST, m)
            }
            Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal error, see the server log".into()),
        };
    }
    error(StatusCode::BAD_REQUEST, "the form has no complete field `snapshot`".into())
}

fn metrics(app: &App) -> String {
    let mut out = format!(
        "# TYPE grauri_requests_total counter\ngrauri_requests_total {}\n# TYPE grauri_request_failures_total counter\ngrauri_request_failures_total {}\n# TYPE grauri_points gauge\n# TYPE grauri_indexed_vectors gauge\n",
        REQUESTS.load(Ordering::Relaxed), FAILURES.load(Ordering::Relaxed));
    let pages = std::fs::read_to_string("/proc/self/statm").ok();
    if let Some(n) = pages.and_then(|s| s.split(' ').nth(1)?.parse::<u64>().ok()) {
        out += &format!(
            "# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {}\n",
            n * 4096
        );
    }
    for name in app.db.names() {
        if let Ok(c) = app.db.get(&name) {
            let inner = c.inner.read();
            let label = name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            out += &format!("grauri_points{{collection=\"{label}\"}} {}\ngrauri_indexed_vectors{{collection=\"{label}\"}} {}\n", inner.len(), inner.indexed());
        }
    }
    out
}

async fn stop() {
    let mut term =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

fn fail(message: impl std::fmt::Display, code: i32) -> ! {
    eprintln!("{message}");
    std::process::exit(code)
}

/// Serves one address until the process is told to stop.
async fn listen(address: &str, router: axum::Router, tls: Option<Tls>) {
    let listener = tokio::net::TcpListener::bind(address).await;
    let listener = listener.unwrap_or_else(|e| fail(format!("cannot listen on {address}: {e}"), 2));
    let served = match tls {
        Some(tls) => {
            let secure = Secure::new(listener, tls).expect("listener has an address");
            axum::serve(secure, router).with_graceful_shutdown(stop()).await
        }
        None => {
            // Without this, small answers wait 40 ms for the client.
            let quick = listener.tap_io(|s| drop(s.set_nodelay(true)));
            axum::serve(quick, router).with_graceful_shutdown(stop()).await
        }
    };
    served.expect("server failed");
}

#[tokio::main]
async fn main() {
    let keys = Keys { full: env("GRAURI_API_KEY"), read_only: env("GRAURI_READ_ONLY_API_KEY") };
    if keys.read_only.is_some() && (keys.full.is_none() || keys.full == keys.read_only) {
        fail("GRAURI_READ_ONLY_API_KEY needs a different GRAURI_API_KEY", 2);
    }
    let tls = match (env("GRAURI_TLS_CERT"), env("GRAURI_TLS_KEY")) {
        (None, None) => None,
        (Some(c), Some(k)) => Some(Tls::new(c.into(), k.into()).unwrap_or_else(|e| fail(e, 2))),
        _ => fail("GRAURI_TLS_CERT and GRAURI_TLS_KEY must be set together", 2),
    };
    let limit = match env("GRAURI_MAX_BODY_MB").map(|v| v.parse::<usize>()) {
        None => 64,
        Some(Ok(n)) if (1..=4096).contains(&n) => n,
        Some(_) => fail("GRAURI_MAX_BODY_MB must be a number from 1 to 4096", 2),
    } << 20;
    let dir = env("GRAURI_DATA").unwrap_or_else(|| "./data".into());
    let address = env("GRAURI_ADDRESS").unwrap_or_else(|| "0.0.0.0:6333".into());
    let start = Instant::now();
    let db = Db::open(dir.as_ref()).unwrap_or_else(|e| {
        eprintln!("cannot open {dir}: {e}");
        std::process::exit(3);
    });
    let app = Arc::new(App { db, keys: keys.clone(), limit });
    println!(
        "loaded {} collections in {:.1?}, listening on {address}",
        app.db.names().len(),
        start.elapsed()
    );
    let grpc_address = env("GRAURI_GRPC_ADDRESS").unwrap_or_else(|| "0.0.0.0:6334".into());
    let grpc = grpc::router(app.db.clone(), limit, keys, count);
    let rest = axum::Router::new().fallback(serve).layer(DefaultBodyLimit::disable()).with_state(app);
    if let Some(tls) = tls.clone() {
        tokio::spawn(tls.renew(std::time::Duration::from_secs(60)));
    }
    tokio::join!(listen(&address, rest, tls.clone()), listen(&grpc_address, grpc, tls));
}
