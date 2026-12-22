use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, State};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use vecstore::types::ApiError;
use vecstore::{api, db::Db, snapshot, Error};

struct App {
    db: Arc<Db>,
    key: Option<String>,
    limit: usize,
    requests: AtomicU64,
    failures: AtomicU64,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

fn authorised(app: &App, h: &HeaderMap) -> bool {
    let Some(key) = &app.key else { return true };
    let text = |n: &str| h.get(n).and_then(|v| v.to_str().ok());
    let given = text("api-key").or_else(|| text("authorization")?.strip_prefix("Bearer "));
    given.is_some_and(|g| same(g.as_bytes(), key.as_bytes()))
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
            let v =
                json!({"title": "vecstore", "version": api::API_LEVEL, "build": env!("CARGO_PKG_VERSION")});
            return reply(StatusCode::OK, &v);
        }
        _ => {}
    }
    if !authorised(&app, req.headers()) {
        return reply(StatusCode::UNAUTHORIZED, &json!({"status": {"error": "Must provide an API key"}}));
    }
    if path == "/metrics" {
        return metrics(&app).into_response();
    }
    app.requests.fetch_add(1, Ordering::Relaxed);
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
    app.failures.fetch_add(1, Ordering::Relaxed);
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
        "# TYPE vecstore_requests_total counter\nvecstore_requests_total {}\n# TYPE vecstore_request_failures_total counter\nvecstore_request_failures_total {}\n# TYPE vecstore_points gauge\n# TYPE vecstore_indexed_vectors gauge\n",
        app.requests.load(Ordering::Relaxed), app.failures.load(Ordering::Relaxed));
    for name in app.db.names() {
        if let Ok(c) = app.db.get(&name) {
            let inner = c.inner.read();
            let label = name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            out += &format!("vecstore_points{{collection=\"{label}\"}} {}\nvecstore_indexed_vectors{{collection=\"{label}\"}} {}\n", inner.len(), inner.indexed());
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

#[tokio::main]
async fn main() {
    let dir = env("VECSTORE_DATA").unwrap_or_else(|| "./data".into());
    let address = env("VECSTORE_ADDRESS").unwrap_or_else(|| "0.0.0.0:6333".into());
    let start = Instant::now();
    let db = Db::open(dir.as_ref()).unwrap_or_else(|e| {
        eprintln!("cannot open {dir}: {e}");
        std::process::exit(3);
    });
    let limit = env("VECSTORE_MAX_BODY_MB").and_then(|v| v.parse::<usize>().ok()).unwrap_or(64) << 20;
    let app = Arc::new(App {
        db,
        key: env("VECSTORE_API_KEY"),
        limit,
        requests: AtomicU64::new(0),
        failures: AtomicU64::new(0),
    });
    let listener = tokio::net::TcpListener::bind(&address).await.unwrap_or_else(|e| {
        eprintln!("cannot listen on {address}: {e}");
        std::process::exit(2);
    });
    println!(
        "loaded {} collections in {:.1?}, listening on {address}",
        app.db.names().len(),
        start.elapsed()
    );
    let router = axum::Router::new().fallback(serve).layer(DefaultBodyLimit::disable()).with_state(app);
    axum::serve(listener, router).with_graceful_shutdown(stop()).await.expect("server failed");
}
