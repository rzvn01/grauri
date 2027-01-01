//! Sends writes to the leader. Runs in front of both interfaces.
use crate::access::{only_reads, only_reads_grpc, Access, Keys, READ_LIMIT};
use crate::db::Db;
use crate::follow::Beat;
use crate::ha::{Ha, Position};
use crate::memory::Refused;
use crate::server::{Seen, Source};
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{self, DigitallySignedStruct, SignatureScheme};

/// Marks an answer of an instance that does not lead. `no` means that nothing
/// was tried, `maybe` that the write may or may not have been stored.
pub const RETRY: &str = "x-grauri-retry";
const FORWARDED: &str = "x-grauri-forwarded";
/// The time of leading that a request is for. A copy can wait in the network until long after
/// another instance has carried out the request, and by then the old leader may lead again.
const TERM: &str = "x-grauri-term";
/// Asks for the newest state.
pub const NEWEST: &str = "consistency";
/// Log position after a write.
const AT: &str = "x-grauri-at";
const PATIENCE: Duration = Duration::from_secs(20);
/// Time for the body of a sign-in, as where the password is checked.
const SIGN_IN: Duration = Duration::from_secs(10);

type HttpClient = Client<Connector, Body>;

#[derive(Clone)]
pub struct Relay {
    ha: Arc<Ha>,
    keys: Keys,
    grpc: bool,
    client: HttpClient,
    db: Arc<Db>,
    limit: usize,
    /// Certificate the leader is expected to show, from its beat.
    expected: Arc<Mutex<String>>,
}

/// The time of leading that a request is for, if it says so.
pub fn meant_for(headers: &HeaderMap) -> Option<u64> {
    headers.get(TERM)?.to_str().ok()?.parse().ok()
}

enum Sent {
    Answer(Response),
    /// The leader was not reached.
    Unreached,
    /// The connection broke or another instance leads now.
    Unknown,
}

fn rebuild(head: &axum::http::request::Parts, body: &Bytes) -> Request {
    let mut r = Request::new(Body::from(body.clone()));
    *r.method_mut() = head.method.clone();
    *r.uri_mut() = head.uri.clone();
    *r.version_mut() = head.version;
    *r.headers_mut() = head.headers.clone();
    if let Some(from) = head.extensions.get::<Source>() {
        r.extensions_mut().insert(Seen(from.0));
    }
    r
}

fn text(h: &HeaderMap, name: &str) -> Option<String> {
    Some(h.get(name)?.to_str().ok()?.to_string())
}

impl Relay {
    /// Sends requests of one of the two interfaces to the leader where that is necessary.
    pub fn new(db: Arc<Db>, ha: Arc<Ha>, keys: Keys, grpc: bool, limit: usize) -> Relay {
        let expected = Arc::new(Mutex::new(String::new()));
        let mut builder = Client::builder(TokioExecutor::new());
        builder.http2_only(grpc).pool_idle_timeout(Duration::from_secs(20));
        let client = builder.build(Connector { expected: expected.clone(), grpc });
        Relay { db, limit, ha, keys, grpc, client, expected }
    }

    /// Refused requests are answered here, before their body is read.
    async fn refused(&self, who: Access, method: &str, path: &str) -> bool {
        if self.grpc {
            return who.refused() || (!who.changes() && !only_reads_grpc(path));
        }
        let parts = parts_of(path);
        if parts.first().is_some_and(|p| p == "auth") {
            // These check for themselves.
            return false;
        }
        who.admits(&self.db, method, &parts, crate::limits::USUAL).await.is_err()
    }

    fn reads(&self, r: &Request) -> bool {
        let path = r.uri().path();
        if self.grpc {
            return only_reads_grpc(path);
        }
        !["/collections", "/backups", "/snapshots", "/auth", "/users", "/keys", "/part"]
            .iter()
            .any(|p| path.starts_with(p))
            || {
                let parts = parts_of(path);
                only_reads(r.method().as_str(), &parts.iter().map(String::as_str).collect::<Vec<_>>())
            }
    }

    /// Reads that must see the newest state go to the leader.
    fn strict(&self, r: &Request) -> bool {
        let query = r.uri().query().unwrap_or("");
        // Only the leader knows which accounts are locked, and what it does with backups.
        let path = r.uri().path();
        path == "/users"
            || path == "/deleted/snapshots"
            || path.starts_with("/backups")
            // And which part it moves.
            || path.ends_with("/cluster")
            // In a group, these files are on the volume of the leader.
            || self.ha.group().is_some() && path.contains("/snapshots")
            // A code of the provider works only once, and the account is stored.
            || path.starts_with("/auth/company")
            || query.split('&').any(|p| p.starts_with("consistency="))
            || r.headers().contains_key(NEWEST)
    }

    fn refuse(&self, message: &str, retry: Option<&'static str>) -> Response {
        let mut r = if self.grpc {
            tonic::Status::unavailable(message).into_http()
        } else {
            let body = serde_json::json!({"status": {"error": message}}).to_string();
            let kind = [("content-type", "application/json")];
            (StatusCode::SERVICE_UNAVAILABLE, kind, body).into_response()
        };
        if let Some(v) = retry {
            r.headers_mut().insert(RETRY, HeaderValue::from_static(v));
        }
        r
    }

    /// Answers here, or sends the request to the leader and tries again when the leader changes.
    pub async fn handle(self, r: Request, next: Next) -> Response {
        let path = r.uri().path();
        let own = [
            "/",
            "/metrics",
            "/healthz",
            "/livez",
            "/readyz",
            "/peer",
            "/storage",
            "/qdrant.Qdrant/HealthCheck",
        ]
        .contains(&path);
        let mut local = self.reads(&r) && !self.strict(&r) && self.ha.state().current();
        // Messages of gRPC can ask for the newest state in a field, see `Service::newest`.
        let ask = local && self.grpc;
        local &= !ask;
        // The front must find what it has just written, so standbys do not answer it.
        local &= !path.starts_with("/part/");
        if own || local {
            return next.run(r).await;
        }
        let who = self.keys.check(&self.db, r.headers());
        if self.refused(who, r.method().as_str(), path).await {
            return next.run(r).await;
        }
        if !self.grpc && path == "/part/ask" && !r.headers().contains_key(NEWEST) {
            // From the front, which must find what it has just written.
            let state = self.ha.state();
            if state.leading {
                return next.run(r).await;
            }
            // Without a leader, collections can seem to be missing here.
            let leader = state.leader.filter(|_| !r.headers().contains_key(FORWARDED));
            let Some(leader) = leader else { return self.refuse("nobody leads right now", Some("no")) };
            return match self.forward(&leader, r).await {
                Sent::Answer(a) => a,
                _ => self.refuse("the leader was not reached", Some("no")),
            };
        }
        if !self.grpc && r.method() == "POST" && path.ends_with("/snapshots/upload") {
            return self.pass(r, next).await;
        }
        let forwarded = r.headers().contains_key(FORWARDED);
        let meant = meant_for(r.headers()).filter(|_| forwarded);
        let reads = self.reads(&r);
        // Repeating these can give the same result. That depends on what is in them.
        let maybe = reads
            || path.contains("/points")
            || path.starts_with("/qdrant.Points/")
            || path.contains("/vectors/");
        let sign_in = !self.grpc && parts_of(path).first().is_some_and(|p| p == "auth");
        let limit = if sign_in {
            16 << 10
        } else if self.reads(&r) && !path.starts_with("/part/") {
            self.limit.min(READ_LIMIT)
        } else {
            self.limit
        };
        let (mut head, body) = r.into_parts();
        let small = only_reads_grpc(head.uri.path()) && self.grpc || limit <= READ_LIMIT;
        let collected = crate::limits::collect(body, limit, small);
        let collected = match sign_in {
            true => tokio::time::timeout(SIGN_IN, collected)
                .await
                .unwrap_or_else(|_| Err(Refused::TooLarge("the request is too large or too slow".into()))),
            false => collected.await,
        };
        let (body, _held) = match collected {
            Ok(b) => b,
            Err(why) => return self.not_taken(why),
        };
        if ask {
            let answer = next.clone().run(rebuild(&head, &body)).await;
            if !answer.headers().contains_key(RETRY) {
                return answer;
            }
            head.headers.insert(NEWEST, HeaderValue::from_static("all"));
        }
        let build = || rebuild(&head, &body);
        // Only looked at if nobody knows whether the request was carried out.
        let mut known = if maybe && !reads { None } else { Some(maybe) };
        let look = || {
            let (grpc, body, path, method) =
                (self.grpc, body.clone(), head.uri.path().to_string(), head.method.clone());
            tokio::task::spawn_blocking(move || {
                if grpc {
                    return crate::grpc::repeats(&path, &body);
                }
                let parts = parts_of(&path);
                let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
                crate::api::repeats(method.as_str(), &parts, &body)
            })
        };
        let start = Instant::now();
        while start.elapsed() < PATIENCE {
            let state = self.ha.state();
            let elsewhere = !state.leading;
            let sent = if state.leading {
                // The term is taken first: the instance may stop leading meanwhile.
                let term = self.ha.term();
                let number = term.as_ref().map_or(0, |t| t.number());
                if meant.is_some_and(|m| m != number) {
                    return self.refuse("this instance does not lead", Some("no"));
                }
                let mut r = build();
                r.headers_mut().insert(TERM, number.into());
                let mut answer = next.clone().run(r).await;
                // An answer that needed no write is only right while leading.
                let confirm = move || term.and_then(|t| t.confirm());
                if text(answer.headers(), RETRY).is_some() {
                    // It says itself what became of the request.
                    Sent::Answer(answer)
                } else {
                    match tokio::task::spawn_blocking(confirm).await {
                        Ok(Some(at)) => {
                            mark(answer.headers_mut(), &at);
                            Sent::Answer(answer)
                        }
                        _ if forwarded => return self.refuse("this instance does not lead", Some("maybe")),
                        _ => Sent::Unknown,
                    }
                }
            } else if forwarded {
                return self.refuse("this instance does not lead", Some("no"));
            } else if let Some(leader) = &state.leader {
                self.forward(leader, build()).await
            } else {
                Sent::Unreached
            };
            let unknown = match &sent {
                Sent::Answer(a) => text(a.headers(), RETRY).is_some_and(|r| r == "maybe"),
                Sent::Unknown => true,
                Sent::Unreached => false,
            };
            if unknown && known.is_none() {
                known = Some(look().await.unwrap_or(false));
            }
            let repeatable = known.unwrap_or(false);
            match sent {
                Sent::Answer(mut a) => match text(a.headers(), RETRY).as_deref() {
                    None => {
                        if let Some(at) = text(a.headers(), AT) {
                            if let (true, Some((log, offset))) = (elsewhere, at.split_once(':')) {
                                self.ha.raise((log.to_string(), offset.parse().unwrap_or(0)));
                            }
                            if !forwarded {
                                a.headers_mut().remove(AT);
                            }
                        }
                        return a;
                    }
                    Some("maybe") if !repeatable => break,
                    // The first instance repeats the request.
                    Some(_) if forwarded => return a,
                    Some(_) => {}
                },
                Sent::Unknown if !repeatable => break,
                Sent::Unreached | Sent::Unknown => {}
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        self.refuse("the leader changed; it is unknown whether the request was carried out", None)
    }

    fn not_taken(&self, why: Refused) -> Response {
        if self.grpc {
            return refused_grpc(&why).into_http();
        }
        let body = serde_json::json!({"status": {"error": why.to_string()}}).to_string();
        (refused(&why), [("content-type", "application/json")], body).into_response()
    }

    /// Hands on an upload without keeping it, so it is sent only once.
    async fn pass(&self, mut r: Request, next: Next) -> Response {
        let state = self.ha.state();
        if state.leading {
            let term = self.ha.term();
            let meant = meant_for(r.headers()).filter(|_| r.headers().contains_key(FORWARDED));
            if meant.is_some_and(|m| term.as_ref().is_none_or(|t| t.number() != m)) {
                return self.refuse("this instance does not lead", None);
            }
            let answer = next.run(r).await;
            let confirm = move || term.and_then(|t| t.confirm());
            return match tokio::task::spawn_blocking(confirm).await {
                Ok(Some(_)) => answer,
                _ => self.refuse("the leader changed; upload the file again", None),
            };
        }
        if r.headers().contains_key(FORWARDED) {
            return self.refuse("this instance does not lead", None);
        }
        r.extensions_mut().clear();
        match &state.leader {
            Some(leader) => match self.forward(leader, r).await {
                Sent::Answer(mut a) => {
                    a.headers_mut().remove(AT);
                    a
                }
                _ => self.refuse("the leader was not reached; upload the file again", None),
            },
            None => self.refuse("no instance leads right now; upload the file again", None),
        }
    }

    async fn forward(&self, leader: &Beat, mut r: Request) -> Sent {
        let address = if self.grpc { &leader.grpc } else { &leader.address };
        if leader.fingerprint.is_empty() && self.ha.strict.load(Ordering::Relaxed) {
            // Versions before 0.16 name no certificate if they were given none.
            return Sent::Unreached;
        }
        if leader.fingerprint == UNKNOWN {
            return Sent::Unreached;
        }
        let scheme = if leader.fingerprint.is_empty() { "http" } else { "https" };
        self.expected.lock().unwrap().clone_from(&leader.fingerprint);
        let rest = r.uri().path_and_query().map_or("/", |p| p.as_str());
        let Ok(uri) = format!("{scheme}://{address}{rest}").parse::<Uri>() else { return Sent::Unreached };
        *r.uri_mut() = uri;
        for h in ["host", "connection", "transfer-encoding", "content-length"] {
            r.headers_mut().remove(h);
        }
        *r.version_mut() = if self.grpc { axum::http::Version::HTTP_2 } else { axum::http::Version::HTTP_11 };
        r.headers_mut().insert(FORWARDED, HeaderValue::from_static("1"));
        r.headers_mut().insert(TERM, leader.epoch.into());
        if let (false, Some(from)) =
            (r.headers().contains_key("x-forwarded-for"), r.extensions().get::<Source>())
        {
            // The leader counts wrong passwords for each address.
            if let Ok(v) = HeaderValue::from_str(&from.0.to_string()) {
                r.headers_mut().insert("x-forwarded-for", v);
            }
        }
        let answer = self.client.request(r);
        tokio::pin!(answer);
        loop {
            tokio::select! {
                a = &mut answer => return match a {
                    Ok(a) => Sent::Answer(a.map(Body::new)),
                    Err(e) if e.is_connect() => Sent::Unreached,
                    Err(_) => Sent::Unknown,
                },
                _ = tokio::time::sleep(Duration::from_millis(50)) => {
                    // A frozen leader never answers.
                    let s = self.ha.state();
                    if s.leading || s.leader.is_some_and(|l| l.epoch > leader.epoch) {
                        return Sent::Unknown;
                    }
                }
            }
        }
    }
}

/// Status for an upload that is not accepted.
pub fn refused(why: &Refused) -> StatusCode {
    match why {
        Refused::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        Refused::Busy => StatusCode::SERVICE_UNAVAILABLE,
        Refused::Memory(..) => StatusCode::INSUFFICIENT_STORAGE,
    }
}

/// The same for gRPC.
pub fn refused_grpc(why: &Refused) -> tonic::Status {
    match why {
        Refused::Busy => tonic::Status::unavailable(why.to_string()),
        _ => tonic::Status::resource_exhausted(why.to_string()),
    }
}

/// The parts of a path as the interface sees them.
pub fn parts_of(path: &str) -> Vec<String> {
    let decode = |s: &str| percent_encoding::percent_decode_str(s).decode_utf8_lossy().into_owned();
    path.trim_matches('/').split('/').map(decode).collect()
}

/// Adds the position to answers of the leader.
fn mark(headers: &mut HeaderMap, at: &Position) {
    if let Ok(v) = HeaderValue::from_str(&format!("{}:{}", at.0, at.1)) {
        headers.insert(AT, v);
    }
}

/// Notices within about 30 seconds that the other machine is gone, also while it only computes and
/// says nothing.
fn keep_alive(tcp: &TcpStream) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let options = [
        (libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1),
        (libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 15),
        (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 5),
        (libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3),
    ];
    for (level, name, value) in options {
        let value: libc::c_int = value;
        let size = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: the socket is open, and the option is a whole number that lives until the call ends.
        let done = unsafe { libc::setsockopt(tcp.as_raw_fd(), level, name, (&raw const value).cast(), size) };
        if done != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct Connector {
    /// Certificate that the other side has to show. Empty: no encryption.
    pub expected: Arc<Mutex<String>>,
    pub grpc: bool,
}

pub enum Stream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

macro_rules! each {
    ($self:ident, $s:ident => $e:expr) => {
        match $self.get_mut() {
            Stream::Plain($s) => $e,
            Stream::Tls($s) => $e,
        }
    };
}

impl AsyncRead for Stream {
    fn poll_read(self: Pin<&mut Self>, c: &mut Context, b: &mut ReadBuf) -> Poll<std::io::Result<()>> {
        each!(self, s => Pin::new(s).poll_read(c, b))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(self: Pin<&mut Self>, c: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        each!(self, s => Pin::new(s).poll_write(c, b))
    }
    fn poll_flush(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        each!(self, s => Pin::new(s).poll_flush(c))
    }
    fn poll_shutdown(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        each!(self, s => Pin::new(s).poll_shutdown(c))
    }
}

pub struct Io(pub TokioIo<Stream>);

impl Connection for Io {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

impl hyper::rt::Read for Io {
    fn poll_read(
        self: Pin<&mut Self>,
        c: &mut Context,
        b: hyper::rt::ReadBufCursor,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(c, b)
    }
}

impl hyper::rt::Write for Io {
    fn poll_write(self: Pin<&mut Self>, c: &mut Context, b: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(c, b)
    }
    fn poll_flush(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(c)
    }
    fn poll_shutdown(self: Pin<&mut Self>, c: &mut Context) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(c)
    }
}

impl tower::Service<Uri> for Connector {
    type Response = Io;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Io>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let expected = self.expected.lock().unwrap().clone();
        let protocol: &[u8] = if self.grpc { b"h2" } else { b"http/1.1" };
        Box::pin(async move {
            let late = |_| std::io::Error::from(std::io::ErrorKind::TimedOut);
            let address = uri.authority().map(|a| a.to_string()).unwrap_or_default();
            let tcp = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(address));
            let tcp = tcp.await.map_err(late)??;
            tcp.set_nodelay(true)?;
            keep_alive(&tcp)?;
            if expected.is_empty() {
                if uri.scheme_str() == Some("https") {
                    // Another request, to a leader of an old version, came in between.
                    return Err(std::io::ErrorKind::ConnectionRefused.into());
                }
                return Ok(Io(TokioIo::new(Stream::Plain(tcp))));
            }
            let mut config = config(expected).map_err(std::io::Error::other)?;
            config.alpn_protocols = vec![protocol.to_vec()];
            let name = ServerName::try_from("leader").expect("valid name");
            let shake = tokio_rustls::TlsConnector::from(Arc::new(config)).connect(name, tcp);
            let tls = tokio::time::timeout(Duration::from_secs(2), shake).await.map_err(late)??;
            Ok(Io(TokioIo::new(Stream::Tls(Box::new(tls)))))
        })
    }
}

#[allow(deprecated)] // See `access.rs`.
fn config(expected: String) -> Result<rustls::ClientConfig, rustls::Error> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = Arc::new(Pinned { expected, provider: provider.clone() });
    let builder =
        rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions()?;
    Ok(builder.dangerous().with_custom_certificate_verifier(verifier).with_no_client_auth())
}

/// Accepts only the certificate that the leader named on the shared directory.
#[derive(Debug)]
struct Pinned {
    expected: String,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

/// Instead of a fingerprint: the leader has not named one so far, which is not the same as having none.
pub const UNKNOWN: &str = "unknown";
/// In its place, for a question that may go to anybody. No key may be sent with it.
pub const ANYBODY: &str = "anybody";

/// SHA-256 of a certificate.
pub fn fingerprint(cert: &CertificateDer) -> String {
    let hash = ring::digest::digest(&ring::digest::SHA256, cert);
    hash.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer,
        _: &[CertificateDer],
        _: &ServerName,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // During a renewal, two of them are right.
        let own = fingerprint(cert);
        if self.expected == ANYBODY || self.expected.split(',').any(|e| e == own) {
            return Ok(ServerCertVerified::assertion());
        }
        Err(rustls::Error::General("this is not the certificate of the leader".into()))
    }

    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(m, c, d, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(m, c, d, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}
