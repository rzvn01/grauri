mod files;
mod metrics;
mod serve;
mod setup;
mod signin;

use files::snapshot_file;
use metrics::{count, metrics, FAILURES, REQUESTS};
use serve::{decode, serve};
use setup::*;
use signin::{company_settings, signin, PAGE};

use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, State};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::serve::ListenerExt;
use grauri::access::{only_reads, Access, Both, Keys, Own, Secure, Tls, READ_LIMIT};
use grauri::accounts;
use grauri::backup::{Backup, Plan};
use grauri::company::{self, Company, Refused};
use grauri::group::{self, Group};
use grauri::ha::{Ha, Settings};
use grauri::relay::{meant_for, parts_of, refused, Relay, NEWEST, RETRY};
use grauri::storage::Storage;
use grauri::types::{ApiError, Fault};
use grauri::{
    answer, api, copy, db::Db, far, grpc, limits, memory, models, parts, recall, s3, server, snapshot, Error,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::AsyncWriteExt;

/// The allocator of musl is slow with many threads.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

extern "C" {
    fn mi_collect(force: bool);
    fn mi_option_get(option: libc::c_int) -> libc::c_long;
    fn mi_option_set(option: libc::c_int, value: libc::c_long);
}

/// The allocator returns free memory after a second, and what is used again before that not
/// at all. Much sooner keeps the system busy, so that is only for when memory is short.
fn return_sooner(hurry: bool) {
    const PURGE_DELAY: libc::c_int = 15;
    const USUAL: libc::c_long = 300;
    const SHORT: libc::c_long = 10;
    // SAFETY: reads and changes a number. The check makes sure that it is the right one, and
    // that nobody has set it with a variable.
    unsafe {
        if [1000, USUAL, SHORT].contains(&mi_option_get(PURGE_DELAY)) {
            mi_option_set(PURGE_DELAY, if hurry { SHORT } else { USUAL });
        }
    }
}

/// Returns free memory to the system.
fn return_memory() {
    // The call does nothing in a thread that never used the allocator.
    drop(std::hint::black_box(Box::new(0u64)));
    // SAFETY: may be called at any time from any thread.
    unsafe { mi_collect(true) };
}

struct App {
    db: Arc<Db>,
    keys: Keys,
    /// Connections are encrypted by this server itself.
    tls: bool,
    limit: usize,
    /// Signing in with an account of the company.
    company: Option<Company>,
    storage: Arc<Storage>,
}

// PAGES: the files of the dashboard, from web/.
include!(concat!(env!("OUT_DIR"), "/pages.rs"));

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn reply(code: StatusCode, body: &Value) -> Response {
    (code, [(header::CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

/// Tells the relay to try the leader.
fn not_the_leader(tried: &'static str) -> Response {
    let body = json!({"status": {"error": "this instance does not lead"}});
    let mut r = reply(StatusCode::SERVICE_UNAVAILABLE, &body);
    r.headers_mut().insert(RETRY, header::HeaderValue::from_static(tried));
    r
}

/// Waits for the signal to stop. The lead is handed over at once; requests that
/// still arrive meanwhile are answered or sent to the new leader.
async fn stop_signal(ha: Option<Arc<Ha>>) {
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

fn exit_with(message: impl std::fmt::Display, code: i32) -> ! {
    eprintln!("{message}");
    std::process::exit(code)
}

/// Serves one address until the process is told to stop.
async fn listen(
    address: &str,
    router: axum::Router,
    tls: Option<Tls>,
    own: Option<Arc<Own>>,
    ha: Option<Arc<Ha>>,
) {
    let listener = tokio::net::TcpListener::bind(address).await;
    let listener = listener.unwrap_or_else(|e| exit_with(format!("cannot listen on {address}: {e}"), 2));
    match (tls, own) {
        (Some(tls), _) => {
            let secure = Secure::new(listener, tls).expect("listener has an address");
            server::run(secure, router, stop_signal(ha)).await
        }
        (None, Some(own)) => server::run(Both { listener, own }, router, stop_signal(ha)).await,
        (None, None) => {
            // Without this, small answers wait 40 ms for the client.
            let quick = listener.tap_io(|s| drop(s.set_nodelay(true)));
            server::run(quick, router, stop_signal(ha)).await
        }
    }
}

fn main() {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    // A thread that ends gives back the memory that it kept.
    runtime.enable_all().thread_keep_alive(std::time::Duration::from_secs(3));
    runtime.max_blocking_threads(limits::THREADS);
    runtime.build().unwrap_or_else(|e| exit_with(format!("cannot start: {e}"), 2)).block_on(run())
}

async fn run() {
    std::sync::LazyLock::force(&api::BEGAN);
    let memory = match env("GRAURI_MEMORY_MB").map(|v| v.parse::<usize>()) {
        None => None,
        Some(Ok(n)) if n == 0 || (64..=1 << 30).contains(&n) => Some(n << 20),
        Some(_) => exit_with("GRAURI_MEMORY_MB must be 0 or a number of at least 64", 2),
    };
    memory::start(memory, return_memory);
    return_sooner(memory::is_little());
    std::thread::spawn(|| memory::returns(return_sooner));
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => {}
        Some("copy") => match copy::run(&args[1..]).await {
            Ok(()) => return,
            Err(e) => exit_with(e, 1),
        },
        Some(_) => exit_with(copy::USAGE, 2),
    }
    println!("grauri {}, commit {}", env!("CARGO_PKG_VERSION"), api::COMMIT);
    if let Err(e) = parts::setting() {
        exit_with(e, 2);
    }
    let keys = keys_from_settings();
    accounts::bind_sessions(keys.full.as_deref().unwrap_or_default());
    let tls = tls_from_settings();
    // Without a certificate, instances still talk encrypted, and know who answers.
    let made = (tls.is_none() && env("GRAURI_ADVERTISE").is_some()).then(|| {
        Arc::new(Own::make().unwrap_or_else(|e| exit_with(format!("no certificate was made: {e}"), 2)))
    });
    let company = company_settings(keys.full.is_some());
    let limit = match env("GRAURI_MAX_BODY_MB").map(|v| v.parse::<usize>()) {
        None => 64,
        Some(Ok(n)) if (1..=4096).contains(&n) => n,
        Some(_) => exit_with("GRAURI_MAX_BODY_MB must be a number from 1 to 4096", 2),
    } << 20;
    let backup = backup_from_settings();
    load_models();
    set_times();
    let dir = env("GRAURI_DATA").unwrap_or_else(|| "./data".into());
    let address = env("GRAURI_ADDRESS").unwrap_or_else(|| "0.0.0.0:6333".into());
    let storage = Storage::watch(dir.as_ref());
    let start = Instant::now();
    let grpc_address = env("GRAURI_GRPC_ADDRESS").unwrap_or_else(|| "0.0.0.0:6334".into());
    let shared = Shared {
        dir: &dir,
        address: &address,
        grpc: &grpc_address,
        tls: &tls,
        made: &made,
        storage: &storage,
    };
    let ha = env("GRAURI_ADVERTISE").map(|host| join_others(host, &shared));
    if ha.is_none() && env("GRAURI_GROUP").is_some() {
        exit_with("GRAURI_GROUP needs GRAURI_ADVERTISE", 2);
    }
    // Rules and filters are read from here on, so it has to be known first.
    let cells = cells_from_settings();
    let opened = match &ha {
        Some((ha, host)) => {
            // The name of a pod stays when its address changes.
            let name = env("HOSTNAME").unwrap_or_else(|| host.clone());
            Db::join(dir.as_ref(), ha.clone(), &format!("{name}-{address}"))
        }
        None => Db::open(dir.as_ref()),
    };
    let db = opened.unwrap_or_else(|e| {
        let code = if matches!(e, Error::Setting(_)) { 2 } else { 3 };
        exit_with(format!("cannot open {dir}: {e}"), code)
    });
    let own = ha.as_ref().map(|(_, host)| format!("{host}:{}", port(&address)));
    let ha = ha.map(|h| h.0);
    if let (Some(ha), Some(own)) = (ha.clone().filter(|h| h.group().is_none()), own) {
        tokio::spawn(storage.clone().ask_others(ha, keys.clone(), own));
    }
    if let Some(b) = backup {
        let b = Arc::new(b);
        let _ = db.backup.set(b.clone());
        if let Err(e) = db.record() {
            eprintln!("backup: {e}");
        }
        b.schedule(Arc::downgrade(&db));
    }
    // The certificate that other cells show. They get a new one at different moments.
    let shown = tls.as_ref().map(|t| Arc::new(std::sync::Mutex::new(t.fingerprint())));
    if let Some(others) = &cells {
        connect_cells(&db, others, keys.full.clone(), shown.clone());
    }
    let app = Arc::new(App { db, keys: keys.clone(), tls: tls.is_some(), limit, company, storage });
    memory::give_back();
    if let Some(limit) = memory::limit() {
        println!("{} of {} MB of memory are in use", memory::used() >> 20, limit >> 20);
    }
    println!(
        "loaded {} collections in {:.1?}, listening on {address}",
        app.db.names().len(),
        start.elapsed()
    );
    let relay = ha.clone().map(|ha| Relay::new(app.db.clone(), ha, keys.clone(), false, limit));
    let grpc = grpc::router(app.db.clone(), limit, keys, count);
    let mut rest = axum::Router::new().fallback(serve).layer(DefaultBodyLimit::disable()).with_state(app);
    if let Some(relay) = relay {
        rest = rest.layer(axum::middleware::from_fn(move |r, next| relay.clone().handle(r, next)));
    }
    if let Some(group) = ha.as_ref().and_then(|h| h.group().cloned()) {
        // Not through the relay: these are for this instance, whoever leads.
        let answer = move |axum::extract::Path(what): axum::extract::Path<String>, request| {
            let group = group.clone();
            async move { group.answer(what, request).await }
        };
        let own = axum::routing::post(answer).layer(DefaultBodyLimit::disable());
        rest = axum::Router::new().route("/group/{what}", own).fallback_service(rest);
    }
    if let Some(tls) = tls.clone() {
        renew_certificates(tls, shown, ha.clone(), cells.is_some());
    }
    let rest = listen(&address, rest, tls.clone(), made.clone(), ha.clone());
    tokio::join!(rest, listen(&grpc_address, grpc, tls, made, ha));
}
