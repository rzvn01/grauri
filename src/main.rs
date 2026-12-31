use axum::body::{to_bytes, Body};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, State};
use axum::http::{header, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::serve::ListenerExt;
use grauri::access::{only_reads, Access, Both, Keys, Own, Secure, Tls, READ_LIMIT};
use grauri::accounts;
use grauri::backup::{Backup, Plan};
use grauri::company::{self, Company, Refused};
use grauri::group::{self, Group};
use grauri::ha::{Ha, Settings};
use grauri::relay::{parts_of, refused, Relay, NEWEST, RETRY};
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

/// Values of JSON that may be in work at the same time.
static ROOM: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(12_000_000);
/// Files that are being downloaded.
static DOWNLOADS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);
// PAGES: the files of the dashboard, from web/.
include!(concat!(env!("OUT_DIR"), "/pages.rs"));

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

/// Sent by the dashboard with every change.
const PAGE: &str = "x-grauri-page";
/// Sign-ins that are being checked. Every one keeps a processor busy for a moment.
static SIGNINS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

/// Sign-ins of each address, so that one of them cannot hold up all others.
static PLACES: std::sync::Mutex<std::collections::BTreeMap<String, u32>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

struct Place(String);

impl Place {
    fn take(from: &str) -> Option<Place> {
        let mut all = PLACES.lock().unwrap();
        let n = all.entry(from.into()).or_insert(0);
        (*n < 4).then(|| {
            *n += 1;
            Place(from.into())
        })
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut all = PLACES.lock().unwrap();
        if all.get_mut(&self.0).is_some_and(|n| {
            *n -= 1;
            *n == 0
        }) {
            all.remove(&self.0);
        }
    }
}

/// Where a request comes from. The last address was added by the server in front, if there is one.
fn address_of(req: &Request<Body>) -> String {
    let given = req.headers().get("x-forwarded-for").and_then(|v| v.to_str().ok());
    let given = given.and_then(|v| v.rsplit(',').next()?.trim().parse::<std::net::IpAddr>().ok());
    let from = given.or_else(|| req.extensions().get::<server::Source>().map(|f| f.0));
    from.map_or(String::new(), |ip| ip.to_string())
}

/// The same for the log, also if the relay has built the request again. Anybody can write the
/// header, so the address of the connection follows if it is another one.
fn seen_from(req: &Request<Body>) -> String {
    let source = req.extensions().get::<server::Source>().map(|f| f.0);
    let own = source.or_else(|| req.extensions().get::<server::Seen>().map(|f| f.0));
    let (given, own) = (address_of(req), own.map_or(String::new(), |ip| ip.to_string()));
    match given.as_str() {
        "" => own,
        _ if own.is_empty() || own == given => given,
        _ => format!("{given} through {own}"),
    }
}

/// Lines about refused sign-ins in a minute.
const LINES: u64 = 60;

/// Writes a line about a refused sign-in. Strangers can cause very many, and the log would soon
/// hold nothing else, so of all others only the number follows at the end of the minute.
fn say_refused(line: String) {
    static SAID: AtomicU64 = AtomicU64::new(0);
    let before = SAID.fetch_add(1, Ordering::Relaxed);
    if before == 0 {
        tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            let more = SAID.swap(0, Ordering::Relaxed).saturating_sub(LINES);
            if more > 0 {
                tokio::task::spawn_blocking(move || eprintln!("sign-ins: {more} more were refused"));
            }
        });
    }
    if before < LINES {
        eprintln!("{line}");
    }
}

/// Signing in and out of the dashboard, and the own password.
async fn signin(app: Arc<App>, who: Access, req: Request<Body>, what: String) -> Response {
    let say = |code: StatusCode, m: &str| reply(code, &json!({"status": {"error": m}}));
    let person = match &who {
        Access::Person(p) => Some(p.clone()),
        _ => None,
    };
    let open = app.keys.full.is_none();
    if req.method() == "GET" && what == "me" {
        let me = person.map(|p| {
            json!({"username": p.username, "name": p.name, "role": p.role, "collections": p.collections,
                "mustChange": p.must_change, "company": p.company})
        });
        let company = app.company.as_ref().map(|c| &c.settings.label);
        let any = !app.db.accounts.read().users.is_empty();
        return reply(
            StatusCode::OK,
            &json!({"result": {"user": me, "open": open, "users": any, "company": company}, "status": "ok"}),
        );
    }
    if req.method() == "GET" && app.company.is_some() && ["company", "company/callback"].contains(&&*what) {
        return with_company(app, req, what == "company").await;
    }
    if req.method() != "POST" || !req.headers().contains_key(PAGE) {
        return say(StatusCode::NOT_FOUND, "unknown path");
    }
    let secure = app.tls || req.headers().get("x-forwarded-proto").is_some_and(|v| v == "https");
    let cookie = |value: &str, seconds: u64| {
        let name = accounts::COOKIE;
        let secure = if secure { "; Secure" } else { "" };
        format!("{name}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={seconds}{secure}")
    };
    let with = |cookie: String, v: Value| {
        let mut r = reply(StatusCode::OK, &json!({"result": v, "status": "ok"}));
        if let Ok(c) = cookie.parse() {
            r.headers_mut().insert(header::SET_COOKIE, c);
        }
        r
    };
    if what == "logout" {
        let own = grauri::access::session_of(req.headers()).map(String::from);
        if let (Some(_), Some(own)) = (person, own) {
            let work = app.clone();
            let end = move || work.db.change_accounts(|a| Ok(((), a.end(&own))));
            match tokio::task::spawn_blocking(end).await {
                Ok(Err(ApiError::Standby)) => return elsewhere("no"),
                Ok(Ok(())) => {}
                _ => return say(StatusCode::INTERNAL_SERVER_ERROR, "signing out failed, see the server log"),
            }
        }
        return with(cookie("", 0), json!(true));
    }
    let (from, seen) = (address_of(&req), seen_from(&req));
    let body = tokio::time::timeout(std::time::Duration::from_secs(10), to_bytes(req.into_body(), 16 << 10));
    let Ok(Ok(bytes)) = body.await else {
        return say(StatusCode::PAYLOAD_TOO_LARGE, "the request is too large or too slow");
    };
    let Ok(ask) = serde_json::from_slice::<Value>(&bytes) else {
        return say(StatusCode::BAD_REQUEST, "the body is not valid JSON");
    };
    let Some(_place) = Place::take(&from) else {
        return say(StatusCode::TOO_MANY_REQUESTS, "Too many sign-ins from this address at the same time.");
    };
    let Ok(Ok(_turn)) = tokio::time::timeout(std::time::Duration::from_secs(10), SIGNINS.acquire()).await
    else {
        return say(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many people sign in right now. Try again in a moment.",
        );
    };
    let text = |k: &str| ask[k].as_str().unwrap_or_default().to_string();
    let (key, name, password, new) = (text("key"), text("username"), text("password"), text("new"));
    let name = name.trim().to_lowercase();
    // For the log: who signs in and from where. A name that nobody has may be a password or a key
    // in the wrong field.
    let asks = match (what.as_str(), key.is_empty()) {
        ("login", false) => Some(format!("with the API key from {seen}")),
        ("login", true) if app.db.accounts.read().users.contains_key(&name) => {
            Some(format!("of {name:?} from {seen}"))
        }
        ("login", true) => Some(format!("of an unknown name from {seen}")),
        _ => None,
    };
    let work = app.clone();
    // A session as an answer, or why there is none.
    let check = move || -> Result<String, ApiError> {
        let db = &work.db;
        let wrong = |m: String| ApiError::Unauthorized(m);
        if db.accounts.read().need_secret().is_some() {
            db.change_accounts(|a| Ok(((), a.need_secret().unwrap_or_default())))?;
        }
        match what.as_str() {
            "login" if !key.is_empty() => {
                if !work.keys.full.as_ref().is_some_and(|k| accounts::same(k, &key)) {
                    return Err(wrong("This key is not accepted.".into()));
                }
                db.accounts.read().start_with_key(&key)
            }
            "login" => {
                // Without the lock for changes, so that nobody else has to wait.
                let all = db.accounts.read().clone();
                let stamp = all.check(&name, &password, &from).map_err(wrong)?;
                db.change_accounts(|a| Ok(((), a.signed_in(&name, stamp).map_err(wrong)?)))?;
                db.accounts.read().start(&name)
            }
            "password" => {
                let p = person.ok_or_else(|| wrong("sign in first".into()))?;
                db.change_accounts(|a| Ok(((), a.change_password(&p.username, &password, &new)?)))?;
                db.accounts.read().start(&p.username)
            }
            _ => Err(ApiError::NotFound("unknown path".into())),
        }
    };
    // The log is written there too: whoever reads it may be slow.
    let done = tokio::task::spawn_blocking(move || {
        let done = check();
        match (asks, &done) {
            (Some(asks), Ok(_)) => eprintln!("sign-in {asks}: accepted"),
            (Some(asks), Err(ApiError::Unauthorized(m))) => {
                grauri::access::WRONG.fetch_add(1, Ordering::Relaxed);
                say_refused(format!("sign-in {asks}: refused. {m}"));
            }
            // Another instance answers, and writes the line.
            (_, Err(ApiError::Standby)) | (None, _) => {}
            (Some(asks), _) => eprintln!("sign-in {asks}: failed"),
        }
        done
    });
    match done.await {
        Ok(Ok(session)) => with(cookie(&session, accounts::SESSION), json!(true)),
        Ok(Err(ApiError::Unauthorized(m))) => say(StatusCode::UNAUTHORIZED, &m),
        Ok(Err(ApiError::BadRequest(m))) => say(StatusCode::BAD_REQUEST, &m),
        Ok(Err(ApiError::NotFound(m))) => say(StatusCode::NOT_FOUND, &m),
        Ok(Err(ApiError::Standby)) => elsewhere("no"),
        Ok(Err(ApiError::Storage(Error::Fenced | Error::Stopped(_)))) if app.db.ha.is_some() => {
            elsewhere("maybe")
        }
        _ => say(StatusCode::INTERNAL_SERVER_ERROR, "signing in failed, see the server log"),
    }
}

/// Sends a browser to the provider of the company, or lets in who comes back from there.
async fn with_company(app: Arc<App>, req: Request<Body>, begin: bool) -> Response {
    let c = app.company.as_ref().expect("checked by the caller");
    let home = format!("{}/dashboard/", c.settings.url);
    let secure = if home.starts_with("https:") { "; Secure" } else { "" };
    // The way back begins at another site, and a strict cookie would stay at home.
    let flow = |v: &str, seconds: u64| {
        format!("{}={v}; Path=/; HttpOnly; SameSite=Lax; Max-Age={seconds}{secure}", company::COOKIE)
    };
    let go = |to: &str, cookies: &[String]| {
        let mut r = (StatusCode::SEE_OTHER, [(header::CACHE_CONTROL, "no-store")]).into_response();
        if let Ok(to) = to.parse() {
            r.headers_mut().insert(header::LOCATION, to);
        }
        for c in cookies.iter().filter_map(|c| c.parse().ok()) {
            r.headers_mut().append(header::SET_COOKIE, c);
        }
        r
    };
    let from = seen_from(&req);
    let no = |why: Refused| {
        let line = format!("sign-in with the company account from {from}: refused. {}", why.1);
        tokio::task::spawn_blocking(move || say_refused(line));
        go(&format!("{home}?signin={}", why.0), &[flow("", 0)])
    };
    // Only the leader can store the account, and a code works only once.
    if app.db.ha.as_ref().is_some_and(|h| !h.state().leading) {
        return elsewhere("no");
    }
    let failed = |e: ApiError| match e {
        ApiError::Standby => elsewhere("no"),
        e => no(Refused("failed", format!("{e:?}"))),
    };
    if begin {
        let work = app.clone();
        let made = tokio::task::spawn_blocking(move || {
            let db = &work.db;
            if db.accounts.read().need_secret().is_some() {
                db.change_accounts(|a| Ok(((), a.need_secret().unwrap_or_default())))?;
            }
            Ok(())
        });
        match made.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return failed(e),
            Err(e) => return no(Refused("failed", e.to_string())),
        }
        return match c.begin().await {
            Err(why) => no(why),
            Ok((to, kept)) => match app.db.accounts.read().start_flow(&kept, company::PATIENCE) {
                Ok(v) => go(&to, &[flow(&v, company::PATIENCE)]),
                Err(e) => no(Refused("failed", format!("{e:?}"))),
            },
        };
    }
    let kept = grauri::access::cookie_of(req.headers(), company::COOKIE);
    let kept = kept.and_then(|v| app.db.accounts.read().flow(v)).unwrap_or_default();
    let plain = |s: &str| decode(&s.replace('+', " "));
    let args = req.uri().query().unwrap_or("").split('&').filter_map(|p| p.split_once('='));
    let args: Vec<(String, String)> = args.map(|(k, v)| (plain(k), plain(v))).collect();
    let who = match c.finish(&args, &kept).await {
        Ok(who) => who,
        Err(why) => return no(why),
    };
    let (work, at) = (app.clone(), from.clone());
    let done = tokio::task::spawn_blocking(move || {
        let entered = work.db.change_accounts(|a| Ok(a.enter(&who)))?;
        Ok(match entered {
            Ok(name) => {
                let session = work.db.accounts.read().start(&name)?;
                eprintln!("sign-in of {name:?} with the company account from {at}: accepted");
                Ok(session)
            }
            Err(why) => Err(why),
        })
    });
    match done.await {
        Ok(Ok(Ok(session))) => {
            let name = accounts::COOKIE;
            let own = format!(
                "{name}={session}; Path=/; HttpOnly; SameSite=Strict; Max-Age={}{secure}",
                accounts::SESSION
            );
            go(&home, &[own, flow("", 0)])
        }
        Ok(Ok(Err(why))) => no(why),
        Ok(Err(e)) => failed(e),
        Err(e) => no(Refused("failed", e.to_string())),
    }
}

/// Settings for signing in with an account of the company.
fn company_settings(with_key: bool) -> Option<Company> {
    let issuer = env("GRAURI_OIDC_ISSUER")?;
    if !with_key {
        fail("GRAURI_OIDC_ISSUER needs a GRAURI_API_KEY", 2);
    }
    let need = |n: &str| env(n).unwrap_or_else(|| fail(format!("GRAURI_OIDC_ISSUER needs {n}"), 2));
    let or = |n: &str, other: &str| env(n).unwrap_or_else(|| other.into());
    let roles = company::roles_of(&need("GRAURI_OIDC_ROLES"));
    let settings = company::Settings {
        issuer,
        client: need("GRAURI_OIDC_CLIENT_ID"),
        secret: env("GRAURI_OIDC_CLIENT_SECRET"),
        url: need("GRAURI_OIDC_URL"),
        scopes: or("GRAURI_OIDC_SCOPES", "openid profile email"),
        username: or("GRAURI_OIDC_USERNAME", "preferred_username"),
        groups: or("GRAURI_OIDC_GROUPS", "groups"),
        roles: roles.unwrap_or_else(|e| fail(format!("GRAURI_OIDC_ROLES: {e}"), 2)),
        label: or("GRAURI_OIDC_LABEL", "company account"),
        ca: env("GRAURI_OIDC_CA"),
        proxy: env("GRAURI_OIDC_PROXY"),
    };
    Some(Company::new(settings).unwrap_or_else(|e| fail(format!("GRAURI_OIDC_*: {e}"), 2)))
}

/// Without an API key, any page in a browser could send requests to this server.
fn from_a_website(r: &Request<Body>) -> bool {
    let text = |n: &str| r.headers().get(n).and_then(|v| v.to_str().ok());
    let host = text("host").unwrap_or_default();
    let foreign = matches!(text("sec-fetch-site"), Some("cross-site" | "same-site"))
        || text("origin").is_some_and(|o| o.split_once("://").map_or(o, |x| x.1) != host);
    // Browsers leave out the others for a plain address without encryption.
    let agent = text("user-agent").is_some_and(|a| a.starts_with("Mozilla/"));
    let browser = agent || text("sec-fetch-site").is_some() || text("origin").is_some();
    // A foreign name can be made to point at this computer.
    let name =
        host.rsplit_once(':').filter(|(_, p)| p.bytes().all(|b| b.is_ascii_digit())).map_or(host, |x| x.0);
    let own = name == "localhost" || name.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok();
    foreign || (browser && !own)
}

/// The dashboard. It uses the REST interface with the key of the person.
fn page(path: &str) -> Response {
    let Some(file) = path.strip_prefix("/dashboard/") else {
        // Addresses in the page are relative, so that it also works below a path.
        return (StatusCode::SEE_OTHER, [(header::LOCATION, "dashboard/")]).into_response();
    };
    let file = if file.is_empty() { "index.html" } else { file };
    let Some((_, content)) = PAGES.iter().find(|(name, _)| *name == file) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    let kind = match file.rsplit('.').next() {
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("woff2") => "font/woff2",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "text/html; charset=utf-8",
    };
    // Names in this folder contain a hash of the contents.
    let keep = if file.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
    let rules =
        "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self'; connect-src 'self'; \
                 base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    let head = [
        (header::CONTENT_TYPE, kind),
        (header::CONTENT_SECURITY_POLICY, rules),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::CACHE_CONTROL, keep),
    ];
    (head, *content).into_response()
}

fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

/// A single instance whose writer failed goes on answering searches for this long. Then
/// `/livez` asks for a restart, because nobody else can take over.
const STOPPED_TOO_LONG: std::time::Duration = std::time::Duration::from_secs(60);

async fn serve(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let path = req.uri().path().to_string();
    match path.as_str() {
        "/readyz" if app.db.ha.as_ref().is_some_and(|h| !h.state().ready) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "loading").into_response();
        }
        "/readyz" if app.storage.is_behind() => {
            let why = "the storage does not answer here, but another server reaches it";
            return (StatusCode::SERVICE_UNAVAILABLE, why).into_response();
        }
        "/livez" if app.db.needs_restart(STOPPED_TOO_LONG) => {
            let why = "writes stopped after an earlier failure; only a restart starts them again";
            return (StatusCode::SERVICE_UNAVAILABLE, why).into_response();
        }
        "/healthz" | "/livez" | "/readyz" => return "ok".into_response(),
        "/" => {
            let (version, build) = (api::API_LEVEL, env!("CARGO_PKG_VERSION"));
            let v = json!({"title": "grauri", "version": version, "build": build, "commit": api::COMMIT});
            return reply(StatusCode::OK, &v);
        }
        p if p == "/dashboard" || p.starts_with("/dashboard/") => return page(p),
        _ => {}
    }
    let who = app.keys.check(&app.db, req.headers());
    if path == "/peer" {
        return match who {
            Access::Full => app.storage.answer(req.headers()).into_response(),
            _ => StatusCode::FORBIDDEN.into_response(),
        };
    }
    if let Some(what) = path.strip_prefix("/auth/") {
        let what = what.to_string();
        return signin(app, who, req, what).await;
    }
    let refuse = |e: ApiError| {
        // Looking for the point that a token depends on has the limits of a request.
        if let Some(answer) = answer::limited(&e, start.elapsed().as_secs_f64()) {
            return answer;
        }
        let (code, m) = match e {
            ApiError::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            ApiError::Unauthorized(m) => (StatusCode::UNAUTHORIZED, m),
            ApiError::Forbidden(m) => (StatusCode::FORBIDDEN, m),
            ApiError::NotFound(m) => (StatusCode::NOT_FOUND, m),
            e => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:?}")),
        };
        reply(code, &json!({"status": {"error": m}}))
    };
    // Strangers are turned away before anything is read or done for them.
    if who.refused() {
        grauri::access::REFUSED.fetch_add(1, Ordering::Relaxed);
        return who.allow(&app.db, "", &[], &Value::Null).map_or_else(refuse, |_| unreachable!());
    }
    REQUESTS.fetch_add(1, Ordering::Relaxed);
    let method = req.method().to_string();
    let parts = parts_of(&path);
    let args: Vec<(String, String)> = req
        .uri()
        .query()
        .unwrap_or("")
        .split('&')
        .filter_map(|p| p.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect();
    let reads = only_reads(&method, &parts.iter().map(String::as_str).collect::<Vec<_>>());
    // Changes always run to the end, whatever `timeout` says.
    let time = if reads { limits::asked(&args) } else { Ok(None) };
    let most = time.as_ref().ok().copied().flatten().unwrap_or(limits::USUAL);
    // Without the body first: it is only read for those who may send it.
    if let Err(e) = who.admits(&app.db, &method, &parts, most).await {
        return refuse(e);
    }
    if app.keys.full.is_none() && from_a_website(&req) {
        let m = "requests of other websites are refused. Set an API key to use a browser under this name";
        return refuse(ApiError::Forbidden(m.into()));
    }
    // Other pages can make a browser send the cookie, but not this header.
    if matches!(who, Access::Person(_)) && method != "GET" && !req.headers().contains_key(PAGE) {
        return refuse(ApiError::Forbidden(format!("changes with a session need the header `{PAGE}`")));
    }
    if let Some(what) = path.strip_prefix("/part/") {
        // The front asks about a part of a collection, see `far`.
        if !matches!(who, Access::Full) {
            return refuse(ApiError::Forbidden("only for other cells, with the full API key".into()));
        }
        return part(app, req, what != "change").await;
    }
    if path == "/metrics" {
        // Waits for the locks of the collections, which may take as long as a search.
        let made = tokio::task::spawn_blocking(move || metrics(&app)).await;
        return made
            .map_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response(), |m| m.into_response());
    }
    let limit = if reads { app.limit.min(READ_LIMIT) } else { app.limit };
    let file =
        path.contains("/snapshots/") && (method == "GET" || (method == "POST" && path.ends_with("/upload")));
    if file {
        return snapshot_file(app, req, &path, &who, start).await;
    }
    let too_large = |m: String| reply(StatusCode::PAYLOAD_TOO_LARGE, &json!({"status": {"error": m}}));
    let headers = req.headers().clone();
    let time = match time {
        Ok(time) => time,
        Err(why) => return reply(StatusCode::BAD_REQUEST, &json!({"status": {"error": why}})),
    };
    let (bytes, _held) = match limits::collect(req.into_body(), limit, reads).await {
        Ok(b) => b,
        Err(why) => return reply(refused(&why), &json!({"status": {"error": why.to_string()}})),
    };
    // Every value takes 32 bytes or more in memory, however short its text is.
    let values = bytes.iter().filter(|b| matches!(b, b',' | b'[' | b'{')).count();
    if values > if limit == app.limit { 8_000_000 } else { 1_000_000 } {
        return too_large("the request has too many values; send it in parts".into());
    }
    // Large requests wait for each other.
    let _room = match values {
        n if reads && n >= 100_000 => ROOM.acquire_many(n as u32).await.ok(),
        _ => None,
    };
    let need = if reads { 0 } else { limits::estimate(bytes.len(), values) };
    let _share = match memory::share(need).await {
        Ok(s) => s,
        Err(why) => return reply(refused(&why), &json!({"status": {"error": why.to_string()}})),
    };
    let turn = limits::change(reads).await;
    // The rights may have changed while the body arrived, or while others were in front.
    let who = app.keys.check(&app.db, &headers);
    let work = app.clone();
    let strict = headers.contains_key(NEWEST) || args.iter().any(|(k, _)| k == "consistency");
    let result = tokio::task::spawn_blocking(move || {
        let _turn = turn;
        let _strict = far::strict(strict);
        let body = match bytes.is_empty() {
            true => Value::Null,
            false => serde_json::from_slice(&bytes)
                .map_err(|e| ApiError::BadRequest(format!("Format error in JSON body: {e}")))?,
        };
        drop(bytes);
        let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        // Large requests may have to begin again, so what they ask for is kept.
        let mut body = Some(body);
        let mut ask = || if reads { body.clone() } else { body.take() }.unwrap_or_default();
        let (v, held) =
            limits::run_patiently(reads, time, || api::handle(&work.db, &who, &method, &parts, &args, ask()));
        memory::done(need);
        Ok((v?, held))
    });
    // Limits of the server are no mistake of the request: clients try again after 429.
    let limited = |e: ApiError| {
        FAILURES.fetch_add(1, Ordering::Relaxed);
        let answer = answer::limited(&e, start.elapsed().as_secs_f64());
        answer.unwrap_or_else(|| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    };
    let (code, msg) = match result.await {
        Ok(Ok((v, held))) => {
            let time = start.elapsed().as_secs_f64();
            match answer::body(json!({"result": v, "status": "ok", "time": time}), held) {
                Ok(b) => return ([(header::CONTENT_TYPE, "application/json")], b).into_response(),
                Err(ApiError::BadRequest(m)) => (StatusCode::BAD_REQUEST, m),
                Err(e) => return limited(e),
            }
        }
        Ok(Err(e @ (ApiError::Busy(_) | ApiError::Late(_)))) => return limited(e),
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
        Ok(Err(ApiError::Storage(e @ (Error::Full(_) | Error::Memory(..))))) => {
            (StatusCode::INSUFFICIENT_STORAGE, e.to_string())
        }
        Ok(Err(ApiError::Storage(e))) => {
            eprintln!("write failed: {e}");
            (StatusCode::INSUFFICIENT_STORAGE, format!("{e}. {}", app.db.what_now()))
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error, see the server log".into()),
    };
    FAILURES.fetch_add(1, Ordering::Relaxed);
    let time = start.elapsed().as_secs_f64();
    reply(code, &json!({"status": {"error": msg}, "time": time}))
}

/// Answers a question of the front about a part of a collection.
async fn part(app: Arc<App>, req: Request<Body>, reads: bool) -> Response {
    let (bytes, _held) = match limits::collect(req.into_body(), app.limit.max(64 << 20), reads).await {
        Ok(b) => b,
        Err(why) => return reply(refused(&why), &json!({"status": {"error": why.to_string()}})),
    };
    let turn = limits::change(reads).await;
    let work = move || {
        let _turn = turn;
        let mut told = far::Told::default();
        let raw = far::answer(&app.db, &bytes, reads, &mut told);
        (raw, told.0.filter(|_| app.db.ha.is_some()))
    };
    match tokio::task::spawn_blocking(work).await {
        Ok((_, Some(ApiError::Standby))) => elsewhere("no"),
        Ok((_, Some(_))) => elsewhere("maybe"),
        Ok((raw, None)) => ([(header::CONTENT_TYPE, "application/octet-stream")], raw).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// A file, read piece by piece while it is sent. Nothing waits for slow clients.
struct FileBody {
    file: tokio::fs::File,
    part: Vec<u8>,
    /// Taken away from clients that do not read.
    slot: Arc<std::sync::Mutex<Slot>>,
}

struct Slot {
    permit: Option<tokio::sync::SemaphorePermit<'static>>,
    moved: bool,
}

impl hyper::body::Body for FileBody {
    type Data = axum::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        c: &mut std::task::Context,
    ) -> std::task::Poll<Option<std::io::Result<hyper::body::Frame<Self::Data>>>> {
        use std::task::Poll;
        let me = &mut *self;
        me.slot.lock().unwrap().moved = true;
        me.part.resize(128 << 10, 0);
        let mut space = tokio::io::ReadBuf::new(&mut me.part);
        match tokio::io::AsyncRead::poll_read(std::pin::Pin::new(&mut me.file), c, &mut space) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Ok(())) if space.filled().is_empty() => Poll::Ready(None),
            Poll::Ready(Ok(())) => {
                let part = axum::body::Bytes::copy_from_slice(space.filled());
                Poll::Ready(Some(Ok(hyper::body::Frame::data(part))))
            }
        }
    }
}

/// Snapshots are sent and received as files instead of JSON.
async fn snapshot_file(
    app: Arc<App>,
    req: Request<Body>,
    path: &str,
    who: &Access,
    start: Instant,
) -> Response {
    let error = |code: StatusCode, m: String| reply(code, &json!({"status": {"error": m}}));
    let parts: Vec<String> = path.trim_matches('/').split('/').map(decode).collect();
    let (collection, file) = match &parts[..] {
        [a, c, b, file] if a == "collections" && b == "snapshots" => (Some(c.clone()), file),
        [a, file] if a == "snapshots" => (None, file),
        _ => return error(StatusCode::NOT_FOUND, "unknown path".into()),
    };
    if req.method() == "GET" {
        let found = snapshot::path(&app.db, collection.as_deref(), file).ok();
        let Some(found) = found else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        let Ok(slot) = DOWNLOADS.try_acquire() else {
            return error(
                StatusCode::TOO_MANY_REQUESTS,
                "too many downloads at once; try again later".into(),
            );
        };
        let opened = async {
            let file = tokio::fs::File::open(&found).await?;
            let size = file.metadata().await?.len();
            Ok::<_, std::io::Error>((file, size))
        };
        let Ok((file, size)) = opened.await else {
            return error(StatusCode::NOT_FOUND, format!("Not found: Snapshot {file} not found"));
        };
        let slot = Arc::new(std::sync::Mutex::new(Slot { permit: Some(slot), moved: true }));
        let watched = Arc::downgrade(&slot);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                let Some(slot) = watched.upgrade() else { return };
                let mut slot = slot.lock().unwrap();
                if !std::mem::take(&mut slot.moved) {
                    slot.permit = None;
                    return;
                }
            }
        });
        let data = FileBody { file, part: Vec::new(), slot };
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
        let mut size = 0usize;
        loop {
            match field.chunk().await {
                Ok(Some(part)) => {
                    // Looked at every 32 MB.
                    if size == 0 || (size >> 25) != ((size + part.len()) >> 25) {
                        if let Some(free) = app.db.tight() {
                            return error(StatusCode::INSUFFICIENT_STORAGE, Error::Full(free).to_string());
                        }
                    }
                    size += part.len();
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
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        who.note(&app.db, "POST", &parts, &Value::Null);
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
            Ok(Err(ApiError::Storage(e))) if app.db.ha.is_none() && app.db.found_damage() => {
                error(StatusCode::INSUFFICIENT_STORAGE, format!("{e}. {}", app.db.what_now()))
            }
            Ok(Err(ApiError::Storage(e))) => error(StatusCode::INSUFFICIENT_STORAGE, e.to_string()),
            Ok(Err(ApiError::Conflict(m))) => error(StatusCode::CONFLICT, m),
            Ok(Err(ApiError::Outside(m))) => error(StatusCode::BAD_GATEWAY, m),
            Ok(Err(
                ApiError::BadRequest(m)
                | ApiError::NotFound(m)
                | ApiError::Unauthorized(m)
                | ApiError::Forbidden(m)
                | ApiError::Busy(m)
                | ApiError::Late(m)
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
    out += &format!(
        "# TYPE grauri_refused_requests_total counter\ngrauri_refused_requests_total {}\n# TYPE grauri_wrong_passwords_total counter\ngrauri_wrong_passwords_total {}\n",
        grauri::access::REFUSED.load(Ordering::Relaxed),
        grauri::access::WRONG.load(Ordering::Relaxed)
    );
    let pages = std::fs::read_to_string("/proc/self/statm").ok();
    if let Some(n) = pages.and_then(|s| s.split(' ').nth(1)?.parse::<u64>().ok()) {
        out += &format!(
            "# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes {}\n",
            n * 4096
        );
    }
    if let Some(limit) = memory::limit() {
        out += &format!(
            "# TYPE grauri_memory_used_bytes gauge\ngrauri_memory_used_bytes {}\n# TYPE grauri_memory_limit_bytes gauge\ngrauri_memory_limit_bytes {limit}\n# TYPE grauri_memory_reserve_bytes gauge\ngrauri_memory_reserve_bytes {}\n",
            memory::used(),
            memory::reserve(limit)
        );
    }
    let silent = app.storage.silent().as_secs();
    out += &format!("# TYPE grauri_storage_silent_seconds gauge\ngrauri_storage_silent_seconds {silent}\n");
    if let Some((free, total)) = app.storage.room() {
        let reserve = grauri::storage::reserve(total);
        out += &format!(
            "# TYPE grauri_disk_free_bytes gauge\ngrauri_disk_free_bytes {free}\n# TYPE grauri_disk_size_bytes gauge\ngrauri_disk_size_bytes {total}\n# TYPE grauri_disk_reserve_bytes gauge\ngrauri_disk_reserve_bytes {reserve}\n"
        );
    }
    let stopped = app.db.writes_stopped().is_some() as u8;
    out += &format!("# TYPE grauri_writes_stopped gauge\ngrauri_writes_stopped {stopped}\n");
    if let Some(ha) = &app.db.ha {
        out += &format!("# TYPE grauri_leader gauge\ngrauri_leader {}\n", (ha.state().leading && !app.storage.is_behind()) as u8);
        if let Some(m) = ha.group().and_then(|g| g.metrics()) {
            let config = m.membership_config.membership();
            let (voters, learners) = (config.voter_ids().count(), config.non_write_voter_ids().count());
            for (name, v) in
                [("voters", voters as u64), ("learners", learners as u64), ("term", m.current_term)]
            {
                out += &format!("# TYPE grauri_group_{name} gauge\ngrauri_group_{name} {v}\n");
            }
        }
    }
    if let Some(b) = app.db.backup.get().filter(|_| !app.storage.hangs() && app.db.still_leads()) {
        for (name, kind, v) in [
            ("backup_last_success_timestamp_seconds", "gauge", b.last.load(Ordering::Relaxed).max(0) as u64),
            ("backup_failures_total", "counter", b.failures.load(Ordering::Relaxed)),
            ("backup_size_bytes", "gauge", b.size.load(Ordering::Relaxed)),
            ("backup_uploaded_bytes", "gauge", b.uploaded.load(Ordering::Relaxed)),
            ("backup_check_last_success_timestamp_seconds", "gauge", b.proven.load(Ordering::Relaxed) as u64),
            ("backup_check_failures_total", "counter", b.check_failures.load(Ordering::Relaxed)),
            ("backup_log_last_success_timestamp_seconds", "gauge", b.log_last.load(Ordering::Relaxed) as u64),
            ("backup_log_failures_total", "counter", b.log_failures.load(Ordering::Relaxed)),
        ] {
            if name.starts_with("backup_log") && !b.copies_logs() {
                continue;
            }
            // A new leader knows these times only after it has asked the bucket or copied a log:
            // 0 is no answer yet, and 1 a bucket without a backup.
            if name.ends_with("timestamp_seconds") && v <= 1 {
                continue;
            }
            out += &format!("# TYPE grauri_{name} {kind}\ngrauri_{name} {v}\n");
        }
    }
    let parts = app.db.parts_held();
    out += &format!("# TYPE grauri_parts gauge\ngrauri_parts {parts}\n");
    for (name, _) in recall::NAMES {
        out += &format!("# TYPE grauri_{name} counter\n");
    }
    for name in app.db.names() {
        if let Ok(c) = app.db.get(&name) {
            // Parts in other cells may not answer, and nobody waits for long.
            let ask = || {
                let parts = c.read();
                Ok((parts.count(None), parts.state().indexed))
            };
            let time = std::time::Duration::from_secs(3);
            let Ok((points, indexed)) = limits::run_for(time, ask).0 else { continue };
            let label = name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
            out += &format!("grauri_points{{collection=\"{label}\"}} {}\ngrauri_indexed_vectors{{collection=\"{label}\"}} {}\n", points, indexed);
            for (name, count) in recall::NAMES {
                out += &format!(
                    "grauri_{name}{{collection=\"{label}\"}} {}\n",
                    count(&c.recall).load(Ordering::Relaxed)
                );
            }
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
async fn listen(
    address: &str,
    router: axum::Router,
    tls: Option<Tls>,
    own: Option<Arc<Own>>,
    ha: Option<Arc<Ha>>,
) {
    let listener = tokio::net::TcpListener::bind(address).await;
    let listener = listener.unwrap_or_else(|e| fail(format!("cannot listen on {address}: {e}"), 2));
    match (tls, own) {
        (Some(tls), _) => {
            let secure = Secure::new(listener, tls).expect("listener has an address");
            server::run(secure, router, stop(ha)).await
        }
        (None, Some(own)) => server::run(Both { listener, own }, router, stop(ha)).await,
        (None, None) => {
            // Without this, small answers wait 40 ms for the client.
            let quick = listener.tap_io(|s| drop(s.set_nodelay(true)));
            server::run(quick, router, stop(ha)).await
        }
    }
}

fn main() {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    // A thread that ends gives back the memory that it kept.
    runtime.enable_all().thread_keep_alive(std::time::Duration::from_secs(3));
    runtime.max_blocking_threads(limits::THREADS);
    runtime.build().unwrap_or_else(|e| fail(format!("cannot start: {e}"), 2)).block_on(run())
}

async fn run() {
    std::sync::LazyLock::force(&api::BEGAN);
    let memory = match env("GRAURI_MEMORY_MB").map(|v| v.parse::<usize>()) {
        None => None,
        Some(Ok(n)) if n == 0 || (64..=1 << 30).contains(&n) => Some(n << 20),
        Some(_) => fail("GRAURI_MEMORY_MB must be 0 or a number of at least 64", 2),
    };
    memory::start(memory, return_memory);
    return_sooner(memory::is_little());
    std::thread::spawn(|| memory::returns(return_sooner));
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => {}
        Some("copy") => match copy::run(&args[1..]).await {
            Ok(()) => return,
            Err(e) => fail(e, 1),
        },
        Some(_) => fail(copy::USAGE, 2),
    }
    println!("grauri {}, commit {}", env!("CARGO_PKG_VERSION"), api::COMMIT);
    if let Err(e) = parts::setting() {
        fail(e, 2);
    }
    let tokens = match env("GRAURI_TOKENS").as_deref() {
        None | Some("false") => false,
        Some("true") => true,
        Some(_) => fail("GRAURI_TOKENS must be true or false", 2),
    };
    for name in ["GRAURI_API_KEY", "GRAURI_READ_ONLY_API_KEY"] {
        if std::env::var(name).is_ok_and(|v| v.is_empty()) {
            fail(format!("{name} is set but empty. Remove it if everybody may have access"), 2);
        }
    }
    let keys = Keys { full: env("GRAURI_API_KEY"), read_only: env("GRAURI_READ_ONLY_API_KEY"), tokens };
    accounts::bind_sessions(keys.full.as_deref().unwrap_or_default());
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
    // Without a certificate, instances still talk encrypted, and know who answers.
    let made = (tls.is_none() && env("GRAURI_ADVERTISE").is_some())
        .then(|| Arc::new(Own::make().unwrap_or_else(|e| fail(format!("no certificate was made: {e}"), 2))));
    let company = company_settings(keys.full.is_some());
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
        // 0 turns these off.
        let optional = |n: &str, default: u64, least: u64, max: u64| match env(n).map(|v| v.parse::<u64>()) {
            None => default,
            Some(Ok(v)) if v == 0 || (least..=max).contains(&v) => v,
            Some(_) => fail(format!("{n} must be 0 or a number from {least} to {max}"), 2),
        };
        let seconds = std::time::Duration::from_secs;
        let plan = Plan {
            every: seconds(3600 * number("GRAURI_BACKUP_HOURS", 24, 744)),
            keep_days: number("GRAURI_BACKUP_KEEP_DAYS", 14, 3650) as i64,
            check: seconds(3600 * optional("GRAURI_BACKUP_CHECK_HOURS", 168, 1, 744)),
            logs: seconds(optional("GRAURI_BACKUP_LOG_SECONDS", 0, 5, 3600)),
        };
        let s3 = s3::S3::new(settings).unwrap_or_else(|e| fail(format!("GRAURI_BACKUP_URL: {e}"), 2));
        Backup::new(s3, plan, tokio::runtime::Handle::current())
    });
    if let Some(models) = env("GRAURI_MODELS") {
        match models::set_directory(models.clone().into()) {
            Ok(names) => {
                println!("models: {}", names.join(", "));
                models::warm();
            }
            Err(e) => fail(format!("GRAURI_MODELS: {models}: {e}"), 2),
        }
    }
    match env("GRAURI_RECALL_SECONDS").map(|v| v.parse::<u64>()) {
        None => recall::start(10),
        Some(Ok(0)) => {}
        Some(Ok(n)) if (2..=86400).contains(&n) => recall::start(n),
        Some(_) => fail("GRAURI_RECALL_SECONDS must be 0 or a number from 2 to 86400", 2),
    }
    match env("GRAURI_MOVE_SECONDS").map(|v| v.parse::<u64>()) {
        None => {}
        Some(Ok(n)) if (1..=3600).contains(&n) => far::set_move_time(n),
        Some(_) => fail("GRAURI_MOVE_SECONDS must be a number from 1 to 3600", 2),
    }
    let dir = env("GRAURI_DATA").unwrap_or_else(|| "./data".into());
    let address = env("GRAURI_ADDRESS").unwrap_or_else(|| "0.0.0.0:6333".into());
    let storage = Storage::watch(dir.as_ref());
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
            if ha.fingerprint.lock().is_empty() {
                fail("the certificate cannot be read again", 2);
            }
            ha.strict.store(true, Ordering::Relaxed);
        } else if let Some(made) = &made {
            ha.fingerprint.lock().clone_from(&made.fingerprint);
        }
        if let Some(all) = env("GRAURI_GROUP") {
            let need = |n: &str| env(n).unwrap_or_else(|| fail(format!("GRAURI_GROUP needs {n}"), 2));
            let all: Vec<String> = all.split(',').map(|a| a.trim().to_string()).collect();
            if all.len() < 3 || all.len().is_multiple_of(2) || all.iter().any(|a| !a.contains(':')) {
                fail("GRAURI_GROUP must name an odd number of pods, 3 or more, each as name.service:port", 2);
            }
            if env("GRAURI_BACKUP_LOG_SECONDS").is_some_and(|n| n != "0") {
                fail("GRAURI_BACKUP_LOG_SECONDS does not work with GRAURI_GROUP", 2);
            }
            let own = group::Member {
                name: need("HOSTNAME"),
                address: format!("{host}:{}", port(&address)),
                grpc: format!("{host}:{}", port(&grpc_address)),
            };
            let settings = group::Settings {
                own,
                all,
                secret: need("GRAURI_API_KEY"),
                timeout: std::time::Duration::from_secs(seconds),
                fingerprint: tls.as_ref().map(Tls::fingerprint).unwrap_or_default(),
                made: made.as_ref().map(|o| o.fingerprint.clone()).unwrap_or_default(),
                storage: storage.clone(),
            };
            let runtime = tokio::runtime::Handle::current();
            let group = Group::open(dir.as_ref(), settings, runtime);
            ha.join(group.unwrap_or_else(|e| fail(format!("GRAURI_GROUP: {e}"), 3)));
        }
        (ha, host)
    });
    if ha.is_none() && env("GRAURI_GROUP").is_some() {
        fail("GRAURI_GROUP needs GRAURI_ADVERTISE", 2);
    }
    // Rules and filters are read from here on, so it has to be known first.
    let cells = env("GRAURI_CELLS").map(|all| {
        let all: Vec<String> = all.split(',').map(|a| a.trim().to_string()).collect();
        if all.iter().any(|a| !a.contains(':') || a.contains('/')) {
            fail("GRAURI_CELLS must name the other cells, each as name:port", 2);
        }
        grauri::filter::KEEP.store(true, Ordering::Relaxed);
        all
    });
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
        fail(format!("cannot open {dir}: {e}"), code)
    });
    let own = ha.as_ref().map(|(_, host)| format!("{host}:{}", address.rsplit(':').next().unwrap_or("")));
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
        let expected = shown.clone();
        let runtime = tokio::runtime::Handle::current();
        let _ = db.cells.set(far::Cells::connect(&db, others, keys.full.clone(), expected, runtime));
        let weak = Arc::downgrade(&db);
        let tend = move || {
            while let Some(db) = weak.upgrade() {
                db.tend_cells();
                drop(db);
                std::thread::sleep(std::time::Duration::from_secs(10));
            }
        };
        std::thread::Builder::new().name("cells".into()).spawn(tend).expect("thread starts");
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
        let ha = ha.clone();
        let notice = Box::new(move |f: String| {
            if let Some(shown) = &shown {
                let mut own = shown.lock().unwrap();
                let last = own.split(',').next().unwrap_or_default().to_string();
                if last != f {
                    *own = format!("{f},{last}");
                }
            }
            if let Some(h) = &ha {
                h.fingerprint.lock().clone_from(&f);
                h.group().iter().for_each(|g| g.renew_certificate(&f));
            }
        });
        // Other cells can show a new certificate before this server has read it.
        let every = if cells.is_some() { 5 } else { 60 };
        tokio::spawn(tls.renew(std::time::Duration::from_secs(every), notice));
    }
    let rest = listen(&address, rest, tls.clone(), made.clone(), ha.clone());
    tokio::join!(rest, listen(&grpc_address, grpc, tls, made, ha));
}
