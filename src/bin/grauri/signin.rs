//! Signing in and out of the dashboard, with a password, a key or an account of the company.
use super::*;

/// Sent by the dashboard with every change.
pub(super) const PAGE: &str = "x-grauri-page";

/// Sign-ins that are being checked. Every one keeps a processor busy for a moment.
pub(super) static SIGNINS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

/// Sign-ins of each address, so that one of them cannot hold up all others.
pub(super) static PLACES: std::sync::Mutex<std::collections::BTreeMap<String, u32>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

pub(super) struct Place(pub(super) String);

impl Place {
    pub(super) fn take(from: &str) -> Option<Place> {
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
pub(super) fn address_of(req: &Request<Body>) -> String {
    let given = req.headers().get("x-forwarded-for").and_then(|v| v.to_str().ok());
    let given = given.and_then(|v| v.rsplit(',').next()?.trim().parse::<std::net::IpAddr>().ok());
    let from = given.or_else(|| req.extensions().get::<server::Source>().map(|f| f.0));
    from.map_or(String::new(), |ip| ip.to_string())
}

/// The same for the log, also if the relay has built the request again. Anybody can write the
/// header, so the address of the connection follows if it is another one.
pub(super) fn seen_from(req: &Request<Body>) -> String {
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
pub(super) const LINES: u64 = 60;

/// Writes a line about a refused sign-in. Strangers can cause very many, and the log would soon
/// hold nothing else, so of all others only the number follows at the end of the minute.
pub(super) fn log_refused_sign_in(line: String) {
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

/// What somebody sent to sign in, or for a new password.
struct Given {
    /// `login` or `password`.
    what: String,
    /// The address it came from.
    from: String,
    key: String,
    name: String,
    password: String,
    new: String,
}

/// A session as an answer, or why there is none.
fn check(app: &App, person: Option<&grauri::accounts::Person>, given: &Given) -> Result<String, ApiError> {
    let db = &app.db;
    let wrong = |m: String| ApiError::Unauthorized(m);
    if db.accounts.read().need_secret().is_some() {
        db.change_accounts(|a| Ok(((), a.need_secret().unwrap_or_default())))?;
    }
    match given.what.as_str() {
        "login" if !given.key.is_empty() => {
            if !app.keys.full.as_ref().is_some_and(|k| accounts::same(k, &given.key)) {
                return Err(wrong("This key is not accepted.".into()));
            }
            db.accounts.read().start_with_key(&given.key)
        }
        "login" => {
            // Without the lock for changes, so that nobody else has to wait.
            let all = db.accounts.read().clone();
            let stamp = all.check(&given.name, &given.password, &given.from).map_err(wrong)?;
            db.change_accounts(|a| Ok(((), a.signed_in(&given.name, stamp).map_err(wrong)?)))?;
            db.accounts.read().start(&given.name)
        }
        "password" => {
            let p = person.ok_or_else(|| wrong("sign in first".into()))?;
            db.change_accounts(|a| Ok(((), a.change_password(&p.username, &given.password, &given.new)?)))?;
            db.accounts.read().start(&p.username)
        }
        _ => Err(ApiError::NotFound("unknown path".into())),
    }
}

/// Signing in and out of the dashboard, and the own password.
pub(super) async fn signin(app: Arc<App>, who: Access, req: Request<Body>, what: String) -> Response {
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
                Ok(Err(ApiError::Standby)) => return not_the_leader("no"),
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
    let given = Given { what, from, key, name, password, new };
    let check = move || check(&work, person.as_deref(), &given);
    // The log is written there too: whoever reads it may be slow.
    let done = tokio::task::spawn_blocking(move || {
        let done = check();
        match (asks, &done) {
            (Some(asks), Ok(_)) => eprintln!("sign-in {asks}: accepted"),
            (Some(asks), Err(ApiError::Unauthorized(m))) => {
                grauri::access::WRONG.fetch_add(1, Ordering::Relaxed);
                log_refused_sign_in(format!("sign-in {asks}: refused. {m}"));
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
        Ok(Err(ApiError::Standby)) => not_the_leader("no"),
        Ok(Err(ApiError::Storage(Error::Fenced | Error::Stopped(_)))) if app.db.ha.is_some() => {
            not_the_leader("maybe")
        }
        _ => say(StatusCode::INTERNAL_SERVER_ERROR, "signing in failed, see the server log"),
    }
}

/// Sends a browser to the provider of the company, or lets in who comes back from there.
pub(super) async fn with_company(app: Arc<App>, req: Request<Body>, begin: bool) -> Response {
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
        tokio::task::spawn_blocking(move || log_refused_sign_in(line));
        go(&format!("{home}?signin={}", why.0), &[flow("", 0)])
    };
    // Only the leader can store the account, and a code works only once.
    if app.db.ha.as_ref().is_some_and(|h| !h.state().leading) {
        return not_the_leader("no");
    }
    let failed = |e: ApiError| match e {
        ApiError::Standby => not_the_leader("no"),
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
pub(super) fn company_settings(with_key: bool) -> Option<Company> {
    let issuer = env("GRAURI_OIDC_ISSUER")?;
    if !with_key {
        exit_with("GRAURI_OIDC_ISSUER needs a GRAURI_API_KEY", 2);
    }
    let need = |n: &str| env(n).unwrap_or_else(|| exit_with(format!("GRAURI_OIDC_ISSUER needs {n}"), 2));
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
        roles: roles.unwrap_or_else(|e| exit_with(format!("GRAURI_OIDC_ROLES: {e}"), 2)),
        label: or("GRAURI_OIDC_LABEL", "company account"),
        ca: env("GRAURI_OIDC_CA"),
        proxy: env("GRAURI_OIDC_PROXY"),
    };
    Some(Company::new(settings).unwrap_or_else(|e| exit_with(format!("GRAURI_OIDC_*: {e}"), 2)))
}
