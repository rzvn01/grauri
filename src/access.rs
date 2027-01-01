//! API keys and encrypted connections.
use crate::accounts::{self, same, Accounts, Person};
use crate::db::Db;
use crate::limits;
use crate::token::{self, Token};
use crate::types::{ApiError, ApiResult};
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};
use std::task::{ready, Context, Poll};
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;

#[derive(Clone, Default)]
pub struct Keys {
    pub full: Option<String>,
    pub read_only: Option<String>,
    /// Tokens signed with the full key are accepted.
    pub tokens: bool,
}

#[derive(Clone)]
pub enum Access {
    Full,
    ReadOnly,
    Token(Arc<Token>),
    /// Somebody who signed in to the dashboard.
    Person(Arc<Person>),
    /// A token that is not valid, and why.
    Invalid(String),
    Denied,
}

/// Requests without a key, or with one that is not valid, for the metrics.
pub static REFUSED: AtomicU64 = AtomicU64::new(0);
/// Sign-ins with a wrong name, password or key, also to a locked account, and wrong passwords of
/// people who set a new one, for the metrics.
pub static WRONG: AtomicU64 = AtomicU64::new(0);

/// Checks that look for a point at the same time. Each keeps a thread, and all threads together
/// are for everybody.
static CHECKS: Semaphore = Semaphore::const_new(64);

tokio::task_local! {
    /// Rights of the gRPC request that this task answers.
    pub static WHO: Access;
    /// Whether it asks for the newest state.
    pub static STRICT: bool;
    /// The time of leading that it is for.
    pub static MEANT: Option<u64>;
}

impl Access {
    /// Neither a key nor a token that is accepted.
    pub fn refused(&self) -> bool {
        matches!(self, Access::Invalid(_) | Access::Denied)
    }

    /// Name of the person, for the record.
    pub fn name(&self) -> (&str, &str) {
        match self {
            Access::Person(p) => (&p.username, &p.name),
            _ => ("", "API key"),
        }
    }

    /// Who asks, for the log. Never a key or a part of one.
    pub fn account(&self) -> String {
        match self {
            Access::Person(p) if !p.username.is_empty() => format!("user {:?}", p.username),
            Access::Token(t) if !t.name().is_empty() => format!("key {:?}", t.name()),
            Access::Token(_) => "token".into(),
            _ => "API key".into(),
        }
    }

    /// Writes one line to the log if the request deletes or restores something.
    pub fn note(&self, db: &Db, method: &str, path: &[&str], body: &serde_json::Value) {
        if let Some(what) = notable(db, method, path, body) {
            // The request goes on when the log cannot be written.
            let _ = writeln!(std::io::stdout(), "{}: asked to {what}", self.account());
        }
    }

    /// Checks one request, wherever it came from. See `Token::allow`.
    pub fn allow(
        &self,
        db: &Db,
        method: &str,
        path: &[&str],
        body: &serde_json::Value,
    ) -> ApiResult<Option<Vec<&str>>> {
        match self {
            Access::Full => Ok(None),
            Access::ReadOnly if only_reads(method, path) && !matches!(path, ["users" | "keys", ..]) => {
                Ok(None)
            }
            Access::ReadOnly => Err(ApiError::Forbidden("this API key can only read".into())),
            Access::Token(t) => t.allow(db, method, path, body),
            Access::Person(p) if p.must_change => {
                Err(ApiError::Forbidden("set your own password first".into()))
            }
            Access::Person(p) => p.rights.allow(db, method, path, body),
            Access::Invalid(why) => Err(ApiError::Forbidden(why.clone())),
            Access::Denied => Err(ApiError::Unauthorized("Must provide an API key".into())),
        }
    }
}

impl Access {
    /// Waits until one more check that looks for a point may begin. To be kept until it has ended,
    /// also if nobody waits for its answer any more. Nothing for rights without such a check.
    pub async fn turn(&self) -> Option<SemaphorePermit<'static>> {
        match self {
            Access::Token(t) if t.searches() => CHECKS.acquire().await.ok(),
            _ => None,
        }
    }

    /// `allow` without a body, for the threads that also accept connections. A check that
    /// looks for a point runs on a thread that may wait.
    pub async fn admits(&self, db: &Arc<Db>, method: &str, path: &[String], most: Duration) -> ApiResult<()> {
        let check = move |who: &Access, db: &Db, method: &str, path: &[String]| {
            let path: Vec<&str> = path.iter().map(String::as_str).collect();
            limits::run_for(most, || who.allow(db, method, &path, &serde_json::Value::Null).map(drop)).0
        };
        let Some(turn) = self.turn().await else { return check(self, db, method, path) };
        let (who, db, method, path) = (self.clone(), db.clone(), method.to_string(), path.to_vec());
        let done = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            check(&who, &db, &method, &path)
        })
        .await;
        done.unwrap_or_else(|_| Err(ApiError::Forbidden("the rights of this token were not checked".into())))
    }

    /// Rules that show only some points.
    pub fn rules(&self) -> Option<Arc<crate::rights::Rules>> {
        match self {
            Access::Token(t) => t.rules(),
            Access::Person(p) => p.rights.rules(),
            _ => None,
        }
    }

    /// Whether these rights allow any change at all.
    pub fn changes(&self) -> bool {
        match self {
            Access::Full => true,
            Access::Token(t) => t.changes(),
            Access::Person(p) => p.rights.changes(),
            _ => false,
        }
    }
}

impl Keys {
    /// The session in the cookie of a browser.
    fn person(&self, db: &Db, headers: &axum::http::HeaderMap) -> Option<Person> {
        let cookie = session_of(headers)?;
        let p = db.accounts.read().session(cookie)?;
        if p.username.is_empty() {
            let own = accounts::digest_of(self.full.as_ref()?);
            return Accounts::key_of(cookie).filter(|k| same(k, &own)).map(|_| p);
        }
        Some(p)
    }

    /// What the sender of these headers may do.
    pub fn check(&self, db: &Db, headers: &axum::http::HeaderMap) -> Access {
        let Some(full) = &self.full else { return Access::Full };
        let text = |n: &str| headers.get(n).and_then(|v| v.to_str().ok());
        let given = text("api-key").or_else(|| text("authorization")?.strip_prefix("Bearer "));
        if given.is_none() {
            if let Some(p) = self.person(db, headers) {
                return Access::Person(Arc::new(p));
            }
        }
        match (given, &self.read_only) {
            (Some(g), _) if same(g, full) => Access::Full,
            (Some(g), Some(r)) if same(g, r) => Access::ReadOnly,
            (Some(g), _) if g.starts_with("grk_") => {
                db.accounts.read().key(g).map_or(Access::Denied, Access::Token)
            }
            (Some(g), _) if self.tokens && token::looks_like(g) => match Token::read(g, full) {
                Ok(t) => Access::Token(Arc::new(t)),
                Err(why) if why.is_empty() => Access::Denied,
                Err(why) => Access::Invalid(why),
            },
            _ => Access::Denied,
        }
    }
}

/// The session of a browser, as text.
pub fn session_of(headers: &axum::http::HeaderMap) -> Option<&str> {
    cookie_of(headers, accounts::COOKIE)
}

/// The value of a cookie.
pub fn cookie_of<'a>(headers: &'a axum::http::HeaderMap, name: &str) -> Option<&'a str> {
    let all = headers.get_all("cookie").iter().filter_map(|v| v.to_str().ok());
    let mut parts = all.flat_map(|v| v.split(';')).filter_map(|p| p.trim().split_once('='));
    parts.find(|(k, _)| *k == name).map(|(_, v)| v)
}

/// What a request deletes or restores. Names are written with quotes, because they can contain
/// anything. The address of a snapshot is left out: there can be a password in it.
fn notable(db: &Db, method: &str, path: &[&str], body: &serde_json::Value) -> Option<String> {
    let text = |k: &str| body[k].as_str();
    let meant = |c: Option<&str>| c.map_or("everything".into(), |c| format!("the collection {c:?}"));
    Some(match (method, path) {
        ("DELETE", ["collections", c]) => {
            db.names().iter().find(|n| n == c)?;
            format!("delete {}", meant(Some(c)))
        }
        // By its name, because the id is the beginning of the key.
        ("DELETE", ["keys", id]) => format!("delete the key {:?}", db.accounts.read().keys.get(*id)?.name),
        ("POST", ["users"]) if body["action"] == "delete" => {
            let name = text("username")?.trim().to_lowercase();
            db.accounts.read().users.get(&name)?;
            format!("delete the user {name:?}")
        }
        ("POST", ["backups", "restore"]) => {
            let mut what = format!("restore {}", meant(text("collection")));
            for (k, word) in [("backup", "from the backup"), ("time", "from the time"), ("as", "as")] {
                text(k).iter().for_each(|v| what += &format!(" {word} {v:?}"));
            }
            what
        }
        ("PUT", ["snapshots", "recover"]) | ("POST", ["snapshots", "upload"]) => {
            format!("restore {} from a snapshot", meant(None))
        }
        ("PUT", ["collections", c, "snapshots", "recover"])
        | ("POST", ["collections", c, "snapshots", "upload"]) => {
            format!("restore {} from a snapshot", meant(Some(c)))
        }
        _ => return None,
    })
}

/// Requests that only read are small. Their JSON needs many times its size in memory.
pub const READ_LIMIT: usize = 8 << 20;

/// Requests a read-only key may send.
/// The parts are already decoded: a name can contain a slash.
pub fn only_reads(method: &str, parts: &[&str]) -> bool {
    match (method, parts) {
        ("GET", _) => true,
        ("POST", ["collections", _, "points"] | ["collections", _, "facet"] | ["part", "ask"]) => true,
        ("POST", ["collections", _, "points", what, ..]) => {
            ["scroll", "count", "search", "query", "recommend", "discover", "explain"].contains(what)
        }
        _ => false,
    }
}

/// The same for `/package.Service/Method`.
pub fn only_reads_grpc(path: &str) -> bool {
    let method = path.rsplit('/').next().unwrap_or("");
    let reads = [
        "Get",
        "List",
        "CollectionExists",
        "Search",
        "Scroll",
        "Recommend",
        "Discover",
        "Count",
        "Query",
        "Facet",
    ];
    reads.iter().any(|r| method.starts_with(r)) || method == "HealthCheck"
}

type Loaded = Arc<ServerConfig>;
type Notice = Box<dyn Fn(String) + Send>;

/// Certificate and key files. They are read again when they change.
#[derive(Clone)]
pub struct Tls {
    files: [PathBuf; 2],
    now: Arc<RwLock<(Loaded, Option<SystemTime>)>>,
}

#[allow(deprecated)] // `ring` builds everywhere; its successor needs a C toolchain with CMake.
fn config(certs: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Result<Loaded, String> {
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
    let builder = builder.map_err(|e| e.to_string())?.with_no_client_auth();
    let mut config = builder.with_single_cert(certs, key).map_err(|e| e.to_string())?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

fn load(files: &[PathBuf; 2]) -> Result<Loaded, String> {
    let fail = |f: &PathBuf, e: &dyn std::fmt::Display| format!("{}: {e}", f.display());
    let certs = CertificateDer::pem_file_iter(&files[0]).map_err(|e| fail(&files[0], &e))?;
    let certs = certs.collect::<Result<Vec<_>, _>>().map_err(|e| fail(&files[0], &e))?;
    let key = PrivateKeyDer::from_pem_file(&files[1]).map_err(|e| fail(&files[1], &e))?;
    config(certs, key).map_err(|e| fail(&files[0], &e))
}

fn changed(files: &[PathBuf; 2]) -> Option<SystemTime> {
    files.iter().filter_map(|f| std::fs::metadata(f).ok()?.modified().ok()).max()
}

impl Tls {
    /// Reads the certificate and its key, and fails if they do not fit together.
    pub fn new(cert: PathBuf, key: PathBuf) -> Result<Tls, String> {
        let files = [cert, key];
        let first = (load(&files)?, changed(&files));
        Ok(Tls { files, now: Arc::new(RwLock::new(first)) })
    }

    /// Keeps the old certificate while the new files are incomplete.
    /// SHA-256 of the certificate, for other instances.
    pub fn fingerprint(&self) -> String {
        let first = CertificateDer::pem_file_iter(&self.files[0]).ok().and_then(|mut c| c.next()?.ok());
        first.map(|c| crate::relay::fingerprint(&c)).unwrap_or_default()
    }

    /// Tells `notice` the fingerprint of every new certificate.
    pub async fn renew(self, every: Duration, notice: Notice) {
        loop {
            tokio::time::sleep(every).await;
            let seen = changed(&self.files);
            if seen != self.now.read().unwrap().1 {
                match load(&self.files) {
                    Ok(c) => {
                        *self.now.write().unwrap() = (c, seen);
                        println!("certificate reloaded");
                        // Without one, others would send keys and passwords without encryption.
                        Some(self.fingerprint()).filter(|f| !f.is_empty()).map(&notice);
                    }
                    Err(e) => eprintln!("certificate not reloaded: {e}"),
                }
            }
        }
    }
}

/// Accepts connections that are encrypted with the certificate of the operator. The handshake
/// is part of the connection: it begins when somebody reads, so a silent client holds up nobody
/// and meets the limits of the server, also the share of its address.
pub struct Secure {
    listener: TcpListener,
    tls: Tls,
    address: SocketAddr,
}

impl Secure {
    /// Accepts encrypted connections on a listener.
    pub fn new(listener: TcpListener, tls: Tls) -> std::io::Result<Secure> {
        let address = listener.local_addr()?;
        Ok(Secure { listener, tls, address })
    }
}

impl axum::serve::Listener for Secure {
    type Io = Either;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Either, SocketAddr) {
        let (stream, from) = axum::serve::Listener::accept(&mut self.listener).await;
        // Without this, small answers wait 40 ms for the client.
        let _ = stream.set_nodelay(true);
        let config = self.tls.now.read().unwrap().0.clone();
        (Either::Shaking(Box::new(TlsAcceptor::from(config).accept(stream))), from)
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        Ok(self.address)
    }
}

/// A certificate that this process made for itself. Other instances know its fingerprint from a place
/// that no stranger can write to, so for them it proves who answers.
pub struct Own {
    config: Loaded,
    pub fingerprint: String,
}

impl Own {
    /// Makes a new certificate that nobody has signed, and its fingerprint.
    pub fn make() -> Result<Own, String> {
        let made = rcgen::generate_simple_self_signed(["grauri".to_string()]).map_err(|e| e.to_string())?;
        let cert = made.cert.der().clone();
        let fingerprint = crate::relay::fingerprint(&cert);
        let key = PrivateKeyDer::try_from(made.signing_key.serialize_der()).map_err(String::from)?;
        Ok(Own { config: config(vec![cert], key)?, fingerprint })
    }
}

/// Clients speak as they like, other instances speak TLS, both on the same address.
pub struct Both {
    pub listener: TcpListener,
    pub own: Arc<Own>,
}

impl axum::serve::Listener for Both {
    type Io = Either;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Either, SocketAddr) {
        let (stream, from) = axum::serve::Listener::accept(&mut self.listener).await;
        // Without this, small answers wait 40 ms for the client.
        let _ = stream.set_nodelay(true);
        (Either::New(stream, self.own.config.clone()), from)
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

/// A connection whose first byte tells whether it is encrypted. It is only looked at when somebody
/// reads, so a silent client holds up nobody and meets the time limit of the server.
pub enum Either {
    New(TcpStream, Loaded),
    Shaking(Box<tokio_rustls::Accept<TcpStream>>),
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
    Failed,
}

/// The first byte of a TLS connection. No request of HTTP begins with it.
const HANDSHAKE: u8 = 0x16;

impl Either {
    fn decide(&mut self, c: &mut Context) -> Poll<std::io::Result<()>> {
        loop {
            let next = match self {
                Either::New(tcp, config) => {
                    let mut first = [0];
                    let mut first = ReadBuf::new(&mut first);
                    ready!(tcp.poll_peek(c, &mut first))?;
                    let (tls, config) = (first.filled() == [HANDSHAKE], config.clone());
                    let Either::New(tcp, _) = std::mem::replace(self, Either::Failed) else { unreachable!() };
                    match tls {
                        true => Either::Shaking(Box::new(TlsAcceptor::from(config).accept(tcp))),
                        false => Either::Plain(tcp),
                    }
                }
                Either::Shaking(shake) => match ready!(Pin::new(shake.as_mut()).poll(c)) {
                    Ok(tls) => Either::Tls(Box::new(tls)),
                    Err(e) => {
                        *self = Either::Failed;
                        return Poll::Ready(Err(e));
                    }
                },
                Either::Plain(_) | Either::Tls(_) => return Poll::Ready(Ok(())),
                Either::Failed => return Poll::Ready(Err(std::io::ErrorKind::NotConnected.into())),
            };
            *self = next;
        }
    }
}

macro_rules! decided {
    ($self:ident, $c:ident, $s:ident => $e:expr) => {{
        let me = $self.get_mut();
        ready!(me.decide($c))?;
        match me {
            Either::Plain($s) => $e,
            Either::Tls($s) => $e,
            _ => unreachable!(),
        }
    }};
}

impl AsyncRead for Either {
    fn poll_read(self: Pin<&mut Self>, c: &mut Context, b: &mut ReadBuf) -> Poll<std::io::Result<()>> {
        decided!(self, c, s => Pin::new(s).poll_read(c, b))
    }
}

impl AsyncWrite for Either {
    fn poll_write(self: Pin<&mut Self>, c: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        decided!(self, c, s => Pin::new(s).poll_write(c, b))
    }

    fn poll_flush(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Either::Plain(s) => Pin::new(s).poll_flush(c),
            Either::Tls(s) => Pin::new(s).poll_flush(c),
            // Nothing was written so far.
            _ => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Either::New(s, _) | Either::Plain(s) => Pin::new(s).poll_shutdown(c),
            Either::Tls(s) => Pin::new(s).poll_shutdown(c),
            _ => Poll::Ready(Ok(())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn parts(path: &str) -> Vec<&str> {
        path.trim_matches('/').split('/').collect()
    }

    #[test]
    fn the_log_names_who_deletes_and_restores_but_no_key() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.create("docs", json!({"vectors": {"size": 1, "distance": "Dot"}})).unwrap();
        let ask = json!({"action": "create", "username": "Anna", "role": "admin"});
        db.change_accounts(|a| a.change_user(&ask, "")).unwrap();
        let ask = json!({"name": "old\napp", "role": "editor"});
        let told = db.change_accounts(|a| a.create_key(&ask, "anna")).unwrap();
        let (id, key) = (told["id"].as_str().unwrap(), told["key"].as_str().unwrap());

        let keys = Keys { full: Some("the main one".into()), read_only: None, tokens: true };
        let given = |k: &str| {
            let head = [("api-key".parse().unwrap(), k.parse().unwrap())];
            keys.check(&db, &head.into_iter().collect()).account()
        };
        assert_eq!((given(key), given("the main one")), (r#"key "old\napp""#.into(), "API key".into()));
        let rights = Arc::new(Token::of(accounts::Role::Admin, None));
        assert_eq!(Access::Token(rights.clone()).account(), "token");
        // Somebody who signed in with the API key has no user name.
        for (name, want) in [("anna", "user \"anna\""), ("", "API key")] {
            let person = Person {
                username: name.into(),
                name: "Anna".into(),
                role: accounts::Role::Admin,
                collections: None,
                must_change: false,
                company: false,
                rights: rights.clone(),
            };
            assert_eq!(Access::Person(Arc::new(person)).account(), want);
        }

        let user = |action: &str, name: &str| json!({"action": action, "username": name});
        let old = json!({"backup": "latest", "collection": "docs", "as": "docs-old"});
        let time = json!({"time": "2026-01-31T10:00:00Z"});
        let place = json!({"location": "https://me:secret@example.com/x"});
        let (own, one) = (format!("keys/{id}"), r#"restore the collection "docs" from a snapshot"#);
        for (m, p, body, want) in [
            ("DELETE", "collections/docs", Value::Null, r#"delete the collection "docs""#),
            ("DELETE", "collections/other", Value::Null, ""),
            ("DELETE", "collections/docs/index/x", Value::Null, ""),
            ("GET", "collections/docs", Value::Null, ""),
            ("DELETE", &own[..], Value::Null, r#"delete the key "old\napp""#),
            ("DELETE", "keys/other", Value::Null, ""),
            ("POST", "users", user("delete", " ANNA"), r#"delete the user "anna""#),
            ("POST", "users", user("delete", "bea"), ""),
            ("POST", "users", user("reset", "anna"), ""),
            ("POST", "backups/restore/preview", old.clone(), ""),
            (
                "POST",
                "backups/restore",
                old,
                r#"restore the collection "docs" from the backup "latest" as "docs-old""#,
            ),
            ("POST", "backups/restore", time, r#"restore everything from the time "2026-01-31T10:00:00Z""#),
            ("PUT", "snapshots/recover", place.clone(), "restore everything from a snapshot"),
            ("PUT", "collections/docs/snapshots/recover", place, one),
            ("POST", "collections/docs/snapshots/upload", Value::Null, one),
            ("DELETE", "collections/docs/snapshots/upload", Value::Null, ""),
        ] {
            let found = notable(&db, m, &parts(p), &body);
            assert_eq!(found.as_deref().unwrap_or_default(), want, "{m} {p} {body}");
        }
    }

    #[test]
    fn slashes_in_names_change_nothing() {
        for name in ["x/points/query/z", "x/points/query", "points", "/"] {
            assert!(!only_reads("POST", &["collections", name, "snapshots", "upload"]));
            assert!(!only_reads("POST", &["collections", name, "points", "delete"]));
        }
    }

    #[test]
    fn a_read_only_key_cannot_change_anything() {
        for (m, p) in [
            ("PUT", "/collections/a"),
            ("DELETE", "/collections/a"),
            ("PATCH", "/collections/a"),
            ("PUT", "/collections/a/points"),
            ("POST", "/collections/a/points/delete"),
            ("POST", "/collections/aliases"),
            ("POST", "/collections/a/points/payload"),
            ("POST", "/collections/a/points/payload/clear"),
            ("POST", "/collections/a/points/batch"),
            ("POST", "/collections/a/points/vectors/delete"),
            ("POST", "/collections/a/snapshots"),
            ("POST", "/collections/a/snapshots/upload"),
            ("PUT", "/collections/a/index"),
            ("PUT", "/collections/points/points"),
        ] {
            assert!(!only_reads(m, &parts(p)), "{m} {p}");
        }
        assert!(
            only_reads("POST", &parts("/collections/a/points/query/batch"))
                && only_reads("POST", &parts("/collections/a/points"))
        );
        for m in [
            "Upsert",
            "Delete",
            "UpdateBatch",
            "SetPayload",
            "CreateFieldIndex",
            "Create",
            "UpdateAliases",
            "ClearPayload",
        ] {
            assert!(!only_reads_grpc(&format!("/qdrant.Points/{m}")), "{m}");
        }
        assert!(only_reads_grpc("/qdrant.Points/QueryBatch") && only_reads_grpc("/qdrant.Collections/List"));
    }
}
