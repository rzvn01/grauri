use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, State};
use axum::http::{header, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::serve::ListenerExt;
use grauri::access::{Keys, Secure, Tls};
use grauri::backup::Backup;
use grauri::ha::{Ha, Settings};
use grauri::relay::{Relay, RETRY};
use grauri::types::{ApiError, Fault};
use grauri::{api, copy, db::Db, grpc, models, s3, snapshot, Error};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::AsyncWriteExt;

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

/// Tells the relay to try the leader.
fn elsewhere(tried: &'static str) -> Response {
    let body = json!({"status": {"error": "this instance does not lead"}});
    let mut r = reply(StatusCode::SERVICE_UNAVAILABLE, &body);
    r.headers_mut().insert(RETRY, header::HeaderValue::from_static(tried));
    r
}

/// The dashboard. It uses the REST interface with the key of the person.
fn page(path: &str) -> Response {
    let (kind, text) = match path.rsplit('.').next() {
        Some("js") => ("text/javascript; charset=utf-8", include_str!("../web/app.js")),
        Some("css") => ("text/css; charset=utf-8", include_str!("../web/app.css")),
        Some("svg") => ("image/svg+xml", include_str!("../web/mark.svg")),
        // Addresses in the page are relative, so that it also works below a path.
        _ if path.ends_with('/') => {
            return (StatusCode::SEE_OTHER, [(header::LOCATION, "../dashboard")]).into_response()
        }
        _ => ("text/html; charset=utf-8", include_str!("../web/index.html")),
    };
    let rules =
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; \
                 base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    let head = [
        (header::CONTENT_TYPE, kind),
        (header::CONTENT_SECURITY_POLICY, rules),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, "no-cache"),
    ];
    (head, text).into_response()
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

async fn serve(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let path = req.uri().path().to_string();
    match path.as_str() {
        "/readyz" if app.db.ha.as_ref().is_some_and(|h| !h.state().ready) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "loading").into_response();
        }
        "/healthz" | "/livez" | "/readyz" => return "ok".into_response(),
        "/" => {
            let v = json!({"title": "grauri", "version": api::API_LEVEL, "build": env!("CARGO_PKG_VERSION")});
            return reply(StatusCode::OK, &v);
        }
        "/dashboard" | "/dashboard/" | "/dashboard/app.js" | "/dashboard/app.css" | "/dashboard/mark.svg" => {
            return page(&path);
        }
        _ => {}
    }
    let who = app.keys.check(req.headers());
    let refuse = |e: ApiError| {
        let (code, m) = match e {
            ApiError::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m),
            ApiError::Forbidden(m) => (StatusCode::FORBIDDEN, m),
            e => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:?}")),
        };
        reply(code, &json!({"status": {"error": m}}))
    };
    // Strangers are turned away before anything is read or done for them.
    if who.refused() {
        return who.allow(&app.db, "", &[], &Value::Null).map_or_else(refuse, |_| unreachable!());
    }
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    let method = req.method().to_string();
    let file =
        path.contains("/snapshots/") && (method == "GET" || (method == "POST" && path.ends_with("/upload")));
    if file || path == "/metrics" {
        let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        if let Err(e) = who.allow(&app.db, &method, &parts, &Value::Null) {
            return refuse(e);
        }
        if !file {
            return metrics(&app).into_response();
        }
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
        api::handle(&work.db, &who, &method, &parts, &args, body)
    });
    let (code, msg) = match result.await {
        Ok(Ok(v)) => {
            let time = start.elapsed().as_secs_f64();
            return reply(StatusCode::OK, &json!({"result": v, "status": "ok", "time": time}));
        }
        Ok(Err(ApiError::BadRequest(m))) => (StatusCode::BAD_REQUEST, m),
        Ok(Err(ApiError::NotFound(m))) => (StatusCode::NOT_FOUND, m),
        Ok(Err(ApiError::Query(f))) if f.code == "bad_request" => (StatusCode::BAD_REQUEST, f.message),
        Ok(Err(ApiError::Query(f))) => (StatusCode::NOT_FOUND, format!("Not found: {}", f.message)),
        Ok(Err(ApiError::Conflict(m))) => (StatusCode::CONFLICT, m),
        Ok(Err(ApiError::Outside(m))) => (StatusCode::BAD_GATEWAY, m),
        Ok(Err(ApiError::Unauthorized(m))) => (StatusCode::UNAUTHORIZED, m),
        Ok(Err(ApiError::Forbidden(m))) => (StatusCode::FORBIDDEN, m),
        Ok(Err(ApiError::Standby)) => return elsewhere("no"),
        Ok(Err(ApiError::Storage(Error::Fenced | Error::Stopped(_)))) if app.db.ha.is_some() => {
            return elsewhere("maybe");
        }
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

/// A file, read piece by piece while it is sent.
struct FileBody(tokio::sync::mpsc::Receiver<std::io::Result<axum::body::Bytes>>);

impl FileBody {
    fn open(path: &std::path::Path) -> std::io::Result<(FileBody, u64)> {
        let mut f = std::fs::File::open(path)?;
        let size = f.metadata()?.len();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tokio::task::spawn_blocking(move || loop {
            let mut part = vec![0; 256 << 10];
            let sent = match std::io::Read::read(&mut f, &mut part) {
                Ok(0) => return,
                Ok(n) => {
                    part.truncate(n);
                    tx.blocking_send(Ok(part.into()))
                }
                Err(e) => tx.blocking_send(Err(e)),
            };
            if sent.is_err() {
                return;
            }
        });
        Ok((FileBody(rx), size))
    }
}

impl hyper::body::Body for FileBody {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        c: &mut std::task::Context,
    ) -> std::task::Poll<Option<std::io::Result<hyper::body::Frame<Self::Data>>>> {
        self.0.poll_recv(c).map(|part| part.map(|p| p.map(hyper::body::Frame::data)))
    }
}

/// Snapshots are sent and received as files instead of JSON.
async fn snapshot_file(app: Arc<App>, req: Request<Body>, path: &str, start: Instant) -> Response {
    let error = |code: StatusCode, m: String| reply(code, &json!({"status": {"error": m}}));
    let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
    let (collection, file) = match &parts[..] {
        [a, c, b, file] if a == "collections" && b == "snapshots" => (Some(c.clone()), file),
        [a, file] if a == "snapshots" => (None, file),
        _ => return error(StatusCode::NOT_FOUND, "unknown path".into()),
    };
    if req.method() == "GET" {
        let found = snapshot::path(&app.db, collection.as_deref(), file).ok();
        let Some((data, size)) = found.and_then(|p| FileBody::open(&p).ok()) else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        let head = [
            (header::CONTENT_TYPE, "application/octet-stream".into()),
            (header::CONTENT_LENGTH, size.to_string()),
        ];
        return (head, Body::new(data)).into_response();
    }
    let replace = req.uri().query().is_some_and(|q| q.split('&').any(|p| p == "replace=true"));
    let Ok(mut form) = Multipart::from_request(req, &()).await else {
        return error(StatusCode::BAD_REQUEST, "a multipart form is required".into());
    };
    while let Ok(Some(mut field)) = form.next_field().await {
        if field.name() != Some("snapshot") {
            continue;
        }
        // Large files must not fill the memory.
        let Ok(dir) = app.db.scratch("upload") else {
            return error(StatusCode::INSUFFICIENT_STORAGE, "the upload cannot be stored".into());
        };
        let to = dir.path().join("snapshot");
        let Ok(mut out) = tokio::fs::File::create(&to).await else { break };
        loop {
            match field.chunk().await {
                Ok(Some(part)) => {
                    if let Err(e) = out.write_all(&part).await {
                        return error(StatusCode::INSUFFICIENT_STORAGE, format!("storing the upload: {e}"));
                    }
                }
                Ok(None) => break,
                Err(_) => return error(StatusCode::BAD_REQUEST, "the upload is incomplete".into()),
            }
        }
        if let Err(e) = out.flush().await {
            return error(StatusCode::INSUFFICIENT_STORAGE, format!("storing the upload: {e}"));
        }
        let work = app.clone();
        let read = move || {
            let done = snapshot::read(&work.db, collection.as_deref(), &to, replace);
            drop(dir);
            done
        };
        return match tokio::task::spawn_blocking(read).await {
            Ok(Ok(v)) => {
                let time = start.elapsed().as_secs_f64();
                reply(StatusCode::OK, &json!({"result": v, "status": "ok", "time": time}))
            }
            Ok(Err(ApiError::Standby)) => elsewhere("no"),
            Ok(Err(ApiError::Storage(Error::Fenced))) if app.db.ha.is_some() => elsewhere("maybe"),
            Ok(Err(ApiError::Storage(e))) => error(StatusCode::INSUFFICIENT_STORAGE, e.to_string()),
            Ok(Err(ApiError::Conflict(m))) => error(StatusCode::CONFLICT, m),
            Ok(Err(
                ApiError::BadRequest(m)
                | ApiError::NotFound(m)
                | ApiError::Outside(m)
                | ApiError::Unauthorized(m)
                | ApiError::Forbidden(m)
                | ApiError::Query(Fault { message: m, .. }),
            )) => error(StatusCode::BAD_REQUEST, m),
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
    if let Some(ha) = &app.db.ha {
        out += &format!("# TYPE grauri_leader gauge\ngrauri_leader {}\n", ha.state().leading as u8);
    }
    if let Some(b) = app.db.backup.get().filter(|_| app.db.still_leads()) {
        for (name, kind, v) in [
            ("backup_last_success_timestamp_seconds", "gauge", b.last.load(Ordering::Relaxed).max(0) as u64),
            ("backup_failures_total", "counter", b.failures.load(Ordering::Relaxed)),
            ("backup_size_bytes", "gauge", b.size.load(Ordering::Relaxed)),
            ("backup_uploaded_bytes", "gauge", b.uploaded.load(Ordering::Relaxed)),
        ] {
            out += &format!("# TYPE grauri_{name} {kind}\ngrauri_{name} {v}\n");
        }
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

/// Waits for the signal to stop. The lead is handed over at once; requests that
/// still arrive meanwhile are answered or sent to the new leader.
async fn stop(ha: Option<Arc<Ha>>) {
    let kind = tokio::signal::unix::SignalKind::terminate();
    let mut term = tokio::signal::unix::signal(kind).expect("signal handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    if let Some(ha) = ha {
        ha.step_down();
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

fn fail(message: impl std::fmt::Display, code: i32) -> ! {
    eprintln!("{message}");
    std::process::exit(code)
}

/// Serves one address until the process is told to stop.
async fn listen(address: &str, router: axum::Router, tls: Option<Tls>, ha: Option<Arc<Ha>>) {
    let listener = tokio::net::TcpListener::bind(address).await;
    let listener = listener.unwrap_or_else(|e| fail(format!("cannot listen on {address}: {e}"), 2));
    let served = match tls {
        Some(tls) => {
            let secure = Secure::new(listener, tls).expect("listener has an address");
            axum::serve(secure, router).with_graceful_shutdown(stop(ha)).await
        }
        None => {
            // Without this, small answers wait 40 ms for the client.
            let quick = listener.tap_io(|s| drop(s.set_nodelay(true)));
            axum::serve(quick, router).with_graceful_shutdown(stop(ha)).await
        }
    };
    served.expect("server failed");
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => {}
        Some("copy") => match copy::run(&args[1..]).await {
            Ok(()) => return,
            Err(e) => fail(e, 1),
        },
        Some(_) => fail(copy::USAGE, 2),
    }
    let tokens = match env("GRAURI_TOKENS").as_deref() {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => fail("GRAURI_TOKENS must be true or false", 2),
    };
    let keys = Keys { full: env("GRAURI_API_KEY"), read_only: env("GRAURI_READ_ONLY_API_KEY"), tokens };
    if tokens && keys.full.is_none() {
        fail("GRAURI_TOKENS needs a GRAURI_API_KEY", 2);
    }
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
    let backup = env("GRAURI_BACKUP_URL").map(|url| {
        let need = |n: &str| env(n).unwrap_or_else(|| fail(format!("GRAURI_BACKUP_URL needs {n}"), 2));
        let number = |n: &str, default: u64, max: u64| match env(n).map(|v| v.parse::<u64>()) {
            None => default,
            Some(Ok(v)) if (1..=max).contains(&v) => v,
            Some(_) => fail(format!("{n} must be a number from 1 to {max}"), 2),
        };
        let settings = s3::Settings {
            url,
            region: env("GRAURI_BACKUP_REGION").unwrap_or_else(|| "us-east-1".into()),
            access_key: need("GRAURI_BACKUP_ACCESS_KEY"),
            secret_key: need("GRAURI_BACKUP_SECRET_KEY"),
            ca: env("GRAURI_BACKUP_CA"),
        };
        let every = std::time::Duration::from_secs(3600 * number("GRAURI_BACKUP_HOURS", 24, 744));
        let keep = number("GRAURI_BACKUP_KEEP_DAYS", 14, 3650) as i64;
        let s3 = s3::S3::new(settings).unwrap_or_else(|e| fail(format!("GRAURI_BACKUP_URL: {e}"), 2));
        Backup::new(s3, every, keep, tokio::runtime::Handle::current())
    });
    if let Some(models) = env("GRAURI_MODELS") {
        match models::set_directory(models.clone().into()) {
            Ok(names) => println!("models: {}", names.join(", ")),
            Err(e) => fail(format!("GRAURI_MODELS: {models}: {e}"), 2),
        }
    }
    let dir = env("GRAURI_DATA").unwrap_or_else(|| "./data".into());
    let address = env("GRAURI_ADDRESS").unwrap_or_else(|| "0.0.0.0:6333".into());
    let start = Instant::now();
    let grpc_address = env("GRAURI_GRPC_ADDRESS").unwrap_or_else(|| "0.0.0.0:6334".into());
    let ha = env("GRAURI_ADVERTISE").map(|host| {
        let host = if host.contains(':') && !host.starts_with('[') { format!("[{host}]") } else { host };
        let port = |a: &str| a.rsplit(':').next().unwrap_or("").to_string();
        let seconds = match env("GRAURI_TAKEOVER_SECONDS").map(|v| v.parse::<u64>()) {
            None => 5,
            Some(Ok(n)) if (2..=300).contains(&n) => n,
            Some(_) => fail("GRAURI_TAKEOVER_SECONDS must be a number from 2 to 300", 2),
        };
        let ha = Arc::new(Ha::new(Settings {
            address: format!("{host}:{}", port(&address)),
            grpc: format!("{host}:{}", port(&grpc_address)),
            timeout: std::time::Duration::from_secs(seconds),
        }));
        if let Some(tls) = &tls {
            *ha.fingerprint.lock() = tls.fingerprint();
        }
        (ha, host)
    });
    let opened = match &ha {
        Some((ha, host)) => {
            // The name of a pod stays when its address changes.
            let name = env("HOSTNAME").unwrap_or_else(|| host.clone());
            Db::join(dir.as_ref(), ha.clone(), &format!("{name}-{address}"))
        }
        None => Db::open(dir.as_ref()),
    };
    let db = opened.unwrap_or_else(|e| fail(format!("cannot open {dir}: {e}"), 3));
    let ha = ha.map(|h| h.0);
    if let Some(b) = backup {
        let b = Arc::new(b);
        let _ = db.backup.set(b.clone());
        b.schedule(Arc::downgrade(&db));
    }
    let app = Arc::new(App { db, keys: keys.clone(), limit });
    println!(
        "loaded {} collections in {:.1?}, listening on {address}",
        app.db.names().len(),
        start.elapsed()
    );
    let relay = ha.clone().map(|ha| Relay::new(ha, keys.clone(), false));
    let grpc = grpc::router(app.db.clone(), limit, keys, count);
    let mut rest = axum::Router::new().fallback(serve).layer(DefaultBodyLimit::disable()).with_state(app);
    if let Some(relay) = relay {
        rest = rest.layer(axum::middleware::from_fn(move |r, next| relay.clone().handle(r, next)));
    }
    if let Some(tls) = tls.clone() {
        let ha = ha.clone();
        let notice = Box::new(move |f| ha.iter().for_each(|h| h.fingerprint.lock().clone_from(&f)));
        tokio::spawn(tls.renew(std::time::Duration::from_secs(60), notice));
    }
    tokio::join!(listen(&address, rest, tls.clone(), ha.clone()), listen(&grpc_address, grpc, tls, ha));
}
