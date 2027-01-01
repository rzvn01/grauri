//! Answers requests of the REST interface, and gives out the pages of the dashboard.
use super::*;

/// Values of JSON that may be in work at the same time.
pub(super) static ROOM: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(12_000_000);

/// Without an API key, any page in a browser could send requests to this server.
pub(super) fn from_a_website(r: &Request<Body>) -> bool {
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
pub(super) fn page(path: &str, asked: &HeaderMap) -> Response {
    let Some(file) = path.strip_prefix("/dashboard/") else {
        // Addresses in the page are relative, so that it also works below a path.
        return (StatusCode::SEE_OTHER, [(header::LOCATION, "dashboard/")]).into_response();
    };
    let file = if file.is_empty() { "index.html" } else { file };
    let Some((_, content, packed)) = PAGES.iter().find(|(name, ..)| *name == file) else {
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
        (header::VARY, "accept-encoding"),
    ];
    match packed.filter(|_| takes_gzip(asked)) {
        Some(packed) => (head, [(header::CONTENT_ENCODING, "gzip")], packed).into_response(),
        None => (head, *content).into_response(),
    }
}

fn takes_gzip(asked: &HeaderMap) -> bool {
    let all = asked.get_all(header::ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok());
    all.flat_map(|v| v.split(',')).any(|v| {
        let (name, weight) = v.split_once(';').unwrap_or((v, ""));
        let weight = weight.trim().strip_prefix("q=").and_then(|q| q.parse::<f32>().ok());
        name.trim().eq_ignore_ascii_case("gzip") && weight != Some(0.0)
    })
}

pub(super) fn decode(s: &str) -> String {
    percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned()
}

/// A single instance whose writer failed goes on answering searches for this long. Then
/// `/livez` asks for a restart, because nobody else can take over.
pub(super) const STOPPED_TOO_LONG: std::time::Duration = std::time::Duration::from_secs(60);

/// Probes, the version and the pages of the dashboard need no key.
fn open_to_all(app: &App, path: &str, asked: &HeaderMap) -> Option<Response> {
    match path {
        "/readyz" if app.db.ha.as_ref().is_some_and(|h| !h.state().ready) => {
            return Some((StatusCode::SERVICE_UNAVAILABLE, "loading").into_response());
        }
        "/readyz" if app.storage.is_behind() => {
            let why = "the storage does not answer here, but another server reaches it";
            return Some((StatusCode::SERVICE_UNAVAILABLE, why).into_response());
        }
        "/livez" if app.db.needs_restart(STOPPED_TOO_LONG) => {
            let why = "writes stopped after an earlier failure; only a restart starts them again";
            return Some((StatusCode::SERVICE_UNAVAILABLE, why).into_response());
        }
        "/healthz" | "/livez" | "/readyz" => return Some("ok".into_response()),
        "/storage" => return Some(app.storage.said().into_response()),
        "/" => {
            let (version, build) = (api::API_LEVEL, env!("CARGO_PKG_VERSION"));
            let v = json!({"title": "grauri", "version": version, "build": build, "commit": api::COMMIT});
            return Some(reply(StatusCode::OK, &v));
        }
        p if p == "/dashboard" || p.starts_with("/dashboard/") => return Some(page(p, asked)),
        _ => {}
    }
    None
}

/// Status and message for a request that failed. An instance that does not lead gives a whole answer.
fn failure(app: &App, e: ApiError) -> Result<(StatusCode, String), Response> {
    match e {
        ApiError::BadRequest(m) => Ok((StatusCode::BAD_REQUEST, m)),
        ApiError::NotFound(m) => Ok((StatusCode::NOT_FOUND, m)),
        ApiError::Query(f) if f.code == "bad_request" => Ok((StatusCode::BAD_REQUEST, f.message)),
        ApiError::Query(f) => Ok((StatusCode::NOT_FOUND, format!("Not found: {}", f.message))),
        ApiError::Conflict(m) => Ok((StatusCode::CONFLICT, m)),
        ApiError::Outside(m) => Ok((StatusCode::BAD_GATEWAY, m)),
        ApiError::Unauthorized(m) => Ok((StatusCode::UNAUTHORIZED, m)),
        ApiError::Forbidden(m) => Ok((StatusCode::FORBIDDEN, m)),
        ApiError::Standby => Err(not_the_leader("no")),
        ApiError::Storage(Error::Fenced | Error::Stopped(_)) if app.db.ha.is_some() => {
            Err(not_the_leader("maybe"))
        }
        ApiError::Storage(Error::Fenced) => {
            // Answers from this process would be outdated from now on.
            eprintln!("{}; stopping", Error::Fenced);
            std::process::exit(4);
        }
        ApiError::Storage(e @ (Error::Full(_) | Error::Memory(..))) => {
            Ok((StatusCode::INSUFFICIENT_STORAGE, e.to_string()))
        }
        ApiError::Storage(e) => {
            eprintln!("write failed: {e}");
            Ok((StatusCode::INSUFFICIENT_STORAGE, format!("{e}. {}", app.db.what_now())))
        }
        // These have an answer of their own.
        ApiError::Busy(m) | ApiError::Late(m) => Ok((StatusCode::SERVICE_UNAVAILABLE, m)),
    }
}

pub(super) async fn serve(State(app): State<Arc<App>>, req: Request<Body>) -> Response {
    let start = Instant::now();
    let path = req.uri().path().to_string();
    if let Some(answer) = open_to_all(&app, &path, req.headers()) {
        return answer;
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
    let meant = meant_for(&headers);
    let result = tokio::task::spawn_blocking(move || {
        let _turn = turn;
        let _meant = grauri::db::meant_for(meant);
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
        Ok(Err(e)) => match failure(&app, e) {
            Ok(said) => said,
            Err(answer) => return answer,
        },
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal error, see the server log".into()),
    };
    FAILURES.fetch_add(1, Ordering::Relaxed);
    let time = start.elapsed().as_secs_f64();
    reply(code, &json!({"status": {"error": msg}, "time": time}))
}

/// Answers a question of the front about a part of a collection.
pub(super) async fn part(app: Arc<App>, req: Request<Body>, reads: bool) -> Response {
    let meant = meant_for(req.headers());
    let (bytes, _held) = match limits::collect(req.into_body(), app.limit.max(64 << 20), reads).await {
        Ok(b) => b,
        Err(why) => return reply(refused(&why), &json!({"status": {"error": why.to_string()}})),
    };
    let turn = limits::change(reads).await;
    let work = move || {
        let _turn = turn;
        let _meant = grauri::db::meant_for(meant);
        let mut told = far::Told::default();
        let raw = far::answer(&app.db, &bytes, reads, &mut told);
        (raw, told.0.filter(|_| app.db.ha.is_some()))
    };
    match tokio::task::spawn_blocking(work).await {
        Ok((_, Some(ApiError::Standby))) => not_the_leader("no"),
        Ok((_, Some(_))) => not_the_leader("maybe"),
        Ok((raw, None)) => ([(header::CONTENT_TYPE, "application/octet-stream")], raw).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
