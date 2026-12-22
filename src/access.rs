//! API keys and encrypted connections.
use crate::db::Db;
use crate::token::{self, Token};
use crate::types::{ApiError, ApiResult};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};
use tokio::net::{TcpListener, TcpStream};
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
    /// A token that is not valid, and why.
    Invalid(String),
    Denied,
}

tokio::task_local! {
    /// Rights of the gRPC request that this task answers.
    pub static WHO: Access;
}

impl Access {
    /// Neither a key nor a token that is accepted.
    pub fn refused(&self) -> bool {
        matches!(self, Access::Invalid(_) | Access::Denied)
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
            Access::ReadOnly if only_reads(method, path) => Ok(None),
            Access::ReadOnly => Err(ApiError::Forbidden("this API key can only read".into())),
            Access::Token(t) => t.allow(db, method, path, body),
            Access::Invalid(why) => Err(ApiError::Forbidden(why.clone())),
            Access::Denied => Err(ApiError::Unauthorized("Must provide an API key".into())),
        }
    }
}

fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

impl Keys {
    pub fn check(&self, headers: &axum::http::HeaderMap) -> Access {
        let Some(full) = &self.full else { return Access::Full };
        let text = |n: &str| headers.get(n).and_then(|v| v.to_str().ok());
        let given = text("api-key").or_else(|| text("authorization")?.strip_prefix("Bearer "));
        match (given, &self.read_only) {
            (Some(g), _) if same(g, full) => Access::Full,
            (Some(g), Some(r)) if same(g, r) => Access::ReadOnly,
            (Some(g), _) if self.tokens && token::looks_like(g) => match Token::read(g, full) {
                Ok(t) => Access::Token(Arc::new(t)),
                Err(why) if why.is_empty() => Access::Denied,
                Err(why) => Access::Invalid(why),
            },
            _ => Access::Denied,
        }
    }
}

/// Requests that only read are small. Their JSON needs many times its size in memory.
pub const READ_LIMIT: usize = 8 << 20;

/// Requests a read-only key may send.
/// The parts are already decoded: a name can contain a slash.
pub fn only_reads(method: &str, parts: &[&str]) -> bool {
    match (method, parts) {
        ("GET", _) => true,
        ("POST", ["collections", _, "points"] | ["collections", _, "facet"]) => true,
        ("POST", ["collections", _, "points", what, ..]) => {
            ["scroll", "count", "search", "query", "recommend", "discover"].contains(what)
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
fn load(files: &[PathBuf; 2]) -> Result<Loaded, String> {
    let fail = |f: &PathBuf, e: &dyn std::fmt::Display| format!("{}: {e}", f.display());
    let certs = CertificateDer::pem_file_iter(&files[0]).map_err(|e| fail(&files[0], &e))?;
    let certs = certs.collect::<Result<Vec<_>, _>>().map_err(|e| fail(&files[0], &e))?;
    let key = PrivateKeyDer::from_pem_file(&files[1]).map_err(|e| fail(&files[1], &e))?;
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
    let mut config = builder
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| fail(&files[0], &e))?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

fn changed(files: &[PathBuf; 2]) -> Option<SystemTime> {
    files.iter().filter_map(|f| std::fs::metadata(f).ok()?.modified().ok()).max()
}

impl Tls {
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
                        notice(self.fingerprint());
                    }
                    Err(e) => eprintln!("certificate not reloaded: {e}"),
                }
            }
        }
    }
}

/// Accepts connections and completes each handshake on its own, so that a slow
/// client does not hold up others.
pub struct Secure {
    ready: tokio::sync::mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    address: SocketAddr,
}

impl Secure {
    pub fn new(listener: TcpListener, tls: Tls) -> std::io::Result<Secure> {
        let address = listener.local_addr()?;
        let (tx, ready) = tokio::sync::mpsc::channel(64);
        tokio::spawn(async move {
            loop {
                let Ok((stream, from)) = listener.accept().await else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let config = tls.now.read().unwrap().0.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let _ = stream.set_nodelay(true);
                    let shake = TlsAcceptor::from(config).accept(stream);
                    if let Ok(Ok(s)) = tokio::time::timeout(Duration::from_secs(10), shake).await {
                        let _ = tx.send((s, from)).await;
                    }
                });
            }
        });
        Ok(Secure { ready, address })
    }
}

impl axum::serve::Listener for Secure {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready.recv().await {
            Some(c) => c,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        Ok(self.address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(path: &str) -> Vec<&str> {
        path.trim_matches('/').split('/').collect()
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
