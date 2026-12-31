//! The few S3 requests that backups need, signed with Signature Version 4.
use crate::relay::{Io, Stream};
use axum::body::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use ring::{digest, hmac};
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{self, RootCertStore};

const KEY: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~').remove(b'/');
const VALUE: &AsciiSet = &KEY.add(b'/');
/// Larger files are sent in parts of this size.
const PART: usize = 16 << 20;

pub type Result<T> = std::result::Result<T, String>;

pub struct Settings {
    /// `https://server/bucket/folder`
    pub url: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    /// Additional certificate authority (PEM).
    pub ca: Option<String>,
}

pub struct S3 {
    base: String,
    host: String,
    bucket: String,
    /// Ends with a slash. Every key starts with it.
    prefix: String,
    settings: Settings,
    client: Client<Connector, Full<Bytes>>,
}

pub struct Object {
    pub key: String,
    pub size: u64,
    /// As the server writes it, `2026-01-31T10:00:00.000Z`.
    pub modified: String,
}

/// Bytes as hexadecimal digits.
pub fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256(b: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, b).as_ref())
}

fn mac(key: &[u8], data: &str) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data.as_bytes()).as_ref().to_vec()
}

/// Contents of all `<name>` elements.
fn tags<'a>(xml: &'a str, name: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    xml.split(&open).skip(1).filter_map(|p| Some(p.split_once(&close)?.0)).collect()
}

fn unescape(s: &str) -> String {
    let s = s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'");
    s.replace("&amp;", "&")
}

impl S3 {
    /// Checks the settings. Nothing is sent.
    pub fn new(settings: Settings) -> Result<S3> {
        let uri: Uri = settings.url.parse().map_err(|_| "the backup address is not a URL".to_string())?;
        let scheme =
            uri.scheme_str().filter(|s| ["http", "https"].contains(s)).ok_or("use https:// or http://")?;
        let host = uri.authority().ok_or("the backup address has no server")?.to_string();
        let (bucket, folder) =
            uri.path().trim_matches('/').split_once('/').unwrap_or((uri.path().trim_matches('/'), ""));
        // Without a folder, old files of others in the bucket could be deleted.
        if bucket.is_empty()
            || folder.is_empty()
            || folder.split('/').any(|p| p.is_empty() || p == "." || p == "..")
        {
            return Err(
                "the backup address must name a bucket and a folder in it, https://server/bucket/folder"
                    .into(),
            );
        }
        let connector = Connector { tls: roots(settings.ca.as_deref())?, proxy: None };
        let client =
            Client::builder(TokioExecutor::new()).pool_idle_timeout(Duration::from_secs(20)).build(connector);
        let (base, bucket, prefix) = (format!("{scheme}://{host}"), bucket.to_string(), format!("{folder}/"));
        // Default ports are not part of the host header.
        let host =
            host.strip_suffix(if scheme == "https" { ":443" } else { ":80" }).unwrap_or(&host).to_string();
        Ok(S3 { base, host, bucket, prefix, settings, client })
    }

    async fn send(
        &self,
        method: &str,
        key: &str,
        query: &[(&str, &str)],
        body: Bytes,
    ) -> Result<Response<Incoming>> {
        let path = match key {
            "" => format!("/{}", self.bucket),
            key => format!("/{}/{}", self.bucket, utf8_percent_encode(&format!("{}{key}", self.prefix), KEY)),
        };
        let mut query: Vec<String> =
            query.iter().map(|(k, v)| format!("{k}={}", utf8_percent_encode(v, VALUE))).collect();
        query.sort();
        let query = query.join("&");
        let mut last = String::new();
        for attempt in 0..4u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(300 << (2 * attempt))).await;
            }
            let request = self.sign(method, &path, &query, body.clone())?;
            // A part of a file has to arrive in this time.
            let answer = tokio::time::timeout(Duration::from_secs(120), self.client.request(request)).await;
            match answer {
                Err(_) => last = "no answer in 120 seconds".into(),
                Ok(Err(e)) => {
                    let cause = std::error::Error::source(&e).map(|s| format!(": {s}")).unwrap_or_default();
                    last = format!("{e}{cause}");
                }
                Ok(Ok(r)) if r.status().is_success() => return Ok(r),
                Ok(Ok(r)) => {
                    let status = r.status();
                    let text = r.into_body().collect().await.map(|b| b.to_bytes()).unwrap_or_default();
                    let text = String::from_utf8_lossy(&text).into_owned();
                    let code = tags(&text, "Code").first().map(|c| c.to_string()).unwrap_or_default();
                    last = format!("{status} {code}");
                    if status.as_u16() < 500 && status.as_u16() != 429 {
                        break;
                    }
                }
            }
        }
        Err(format!("{method} {path}: {last}"))
    }

    fn sign(&self, method: &str, path: &str, query: &str, body: Bytes) -> Result<Request<Full<Bytes>>> {
        let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let (day, hash) = (&now[..8], sha256(&body));
        let headers = format!("host:{}\nx-amz-content-sha256:{hash}\nx-amz-date:{now}\n", self.host);
        let names = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!("{method}\n{path}\n{query}\n{headers}\n{names}\n{hash}");
        let scope = format!("{day}/{}/s3/aws4_request", self.settings.region);
        let text = format!("AWS4-HMAC-SHA256\n{now}\n{scope}\n{}", sha256(canonical.as_bytes()));
        let mut key = mac(format!("AWS4{}", self.settings.secret_key).as_bytes(), day);
        for part in [self.settings.region.as_str(), "s3", "aws4_request"] {
            key = mac(&key, part);
        }
        let signature = hex(&mac(&key, &text));
        let credential = format!("{}/{scope}", self.settings.access_key);
        let auth =
            format!("AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders={names}, Signature={signature}");
        let question = if query.is_empty() { "" } else { "?" };
        Request::builder()
            .method(method)
            .uri(format!("{}{path}{question}{query}", self.base))
            .header("host", &self.host)
            .header("x-amz-content-sha256", hash)
            .header("x-amz-date", now)
            .header("authorization", auth)
            .body(Full::new(body))
            .map_err(|e| e.to_string())
    }

    async fn text(r: Response<Incoming>) -> Result<String> {
        let body = r.into_body().collect().await.map_err(|e| e.to_string())?.to_bytes();
        Ok(String::from_utf8_lossy(&body).into_owned())
    }

    /// Stores an object.
    pub async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
        self.send("PUT", key, &[], body.into()).await.map(drop)
    }

    /// Stores a file, in parts if it is large.
    pub async fn put_file(&self, key: &str, path: &Path) -> Result<()> {
        let io = |e: std::io::Error| format!("{}: {e}", path.display());
        let mut file = std::fs::File::open(path).map_err(io)?;
        let mut next = || -> Result<Vec<u8>> {
            let mut part = Vec::with_capacity(PART);
            (&mut file).take(PART as u64).read_to_end(&mut part).map_err(io)?;
            Ok(part)
        };
        let first = next()?;
        if first.len() < PART {
            return self.put(key, first).await;
        }
        let started = Self::text(self.send("POST", key, &[("uploads", "")], Bytes::new()).await?).await?;
        let id = unescape(tags(&started, "UploadId").first().ok_or("the server gave no upload id")?);
        let result = async {
            let (mut part, mut list, mut n) = (first, String::new(), 0);
            while !part.is_empty() {
                n += 1;
                let query = [("partNumber", &*n.to_string()), ("uploadId", &*id)];
                let r = self.send("PUT", key, &query, part.into()).await?;
                let tag =
                    r.headers().get("etag").and_then(|t| t.to_str().ok()).ok_or("a part has no ETag")?;
                list += &format!("<Part><PartNumber>{n}</PartNumber><ETag>{tag}</ETag></Part>");
                part = next()?;
            }
            let body = format!("<CompleteMultipartUpload>{list}</CompleteMultipartUpload>");
            // This request can fail although its status is 200.
            let done = Self::text(self.send("POST", key, &[("uploadId", &id)], body.into()).await?).await?;
            match tags(&done, "Code").first() {
                Some(code) => Err(format!("the upload was not completed: {code}")),
                None => Ok(()),
            }
        };
        let result = result.await;
        if result.is_err() {
            let _ = self.send("DELETE", key, &[("uploadId", &id)], Bytes::new()).await;
        }
        result
    }

    /// Hands the contents to `out` piece by piece.
    pub async fn get(&self, key: &str, mut out: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let mut body = self.send("GET", key, &[], Bytes::new()).await?.into_body();
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(60), body.frame()).await;
            match frame.map_err(|_| format!("{key}: the download stalled"))? {
                None => return Ok(()),
                Some(f) => {
                    if let Ok(data) = f.map_err(|e| format!("{key}: {e}"))?.into_data() {
                        out(&data)?;
                    }
                }
            }
        }
    }

    /// Deletes an object. It is no error if there is none.
    pub async fn delete(&self, key: &str) -> Result<()> {
        self.send("DELETE", key, &[], Bytes::new()).await.map(drop)
    }

    /// All objects under `folder`. Their keys are given without the prefix.
    pub async fn list(&self, folder: &str) -> Result<Vec<Object>> {
        let (start, mut all, mut token) = (format!("{}{folder}", self.prefix), Vec::new(), String::new());
        loop {
            let mut query = vec![("list-type", "2"), ("prefix", &*start)];
            if !token.is_empty() {
                query.push(("continuation-token", &token));
            }
            let xml = Self::text(self.send("GET", "", &query, Bytes::new()).await?).await?;
            for o in tags(&xml, "Contents") {
                let one = |n: &str| tags(o, n).first().map(|t| unescape(t)).unwrap_or_default();
                let Some(key) = one("Key").strip_prefix(&self.prefix).map(String::from) else { continue };
                all.push(Object {
                    key,
                    size: one("Size").parse().unwrap_or(0),
                    modified: one("LastModified"),
                });
            }
            token = tags(&xml, "NextContinuationToken").first().map(|t| unescape(t)).unwrap_or_default();
            if token.is_empty() {
                return Ok(all);
            }
        }
    }
}

/// The usual certificate authorities, and those in the file `ca`.
#[allow(deprecated)] // See `access.rs`.
pub fn roots(ca: Option<&str>) -> Result<Arc<rustls::ClientConfig>> {
    let mut store = RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    if let Some(file) = ca {
        let fail = |e: &dyn std::fmt::Display| format!("{file}: {e}");
        for c in CertificateDer::pem_file_iter(file).map_err(|e| fail(&e))? {
            store.add(c.map_err(|e| fail(&e))?).map_err(|e| fail(&e))?;
        }
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
    let config = builder.map_err(|e| e.to_string())?.with_root_certificates(store).with_no_client_auth();
    Ok(Arc::new(config))
}

#[derive(Clone)]
pub struct Connector {
    pub tls: Arc<rustls::ClientConfig>,
    /// Encrypted connections go through this server.
    pub proxy: Option<(String, u16)>,
}

/// Asks a proxy for a connection to another server.
async fn through(tcp: &mut TcpStream, host: &str, port: u16) -> std::io::Result<()> {
    let ask = format!("CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n");
    tcp.write_all(ask.as_bytes()).await?;
    let mut head = Vec::new();
    // Not a byte more than the head belongs to the proxy.
    while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
        head.push(tcp.read_u8().await?);
    }
    let text = String::from_utf8_lossy(&head);
    let first = text.lines().next().unwrap_or_default();
    if first.split(' ').nth(1).is_some_and(|code| code.len() == 3 && code.starts_with('2')) {
        return Ok(());
    }
    Err(std::io::Error::other(format!("the proxy answered: {first}")))
}

impl tower::Service<Uri> for Connector {
    type Response = Io;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Io>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let (tls, proxy) = (self.tls.clone(), self.proxy.clone());
        Box::pin(async move {
            let secure = uri.scheme_str() == Some("https");
            let host = uri.host().unwrap_or_default().to_string();
            let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
            let late = |_| std::io::Error::from(std::io::ErrorKind::TimedOut);
            let bare = host.trim_matches(['[', ']']).to_string();
            let connect = async {
                let proxy = proxy.filter(|_| secure);
                let to = proxy.as_ref().map_or((bare.as_str(), port), |(host, port)| (host, *port));
                let mut tcp = TcpStream::connect(to).await?;
                tcp.set_nodelay(true)?;
                if proxy.is_some() {
                    through(&mut tcp, &host, port).await?;
                }
                if !secure {
                    return Ok(Io(TokioIo::new(Stream::Plain(tcp))));
                }
                let name = ServerName::try_from(bare.clone()).map_err(std::io::Error::other)?;
                let tls = tokio_rustls::TlsConnector::from(tls).connect(name, tcp).await?;
                Ok(Io(TokioIo::new(Stream::Tls(Box::new(tls)))))
            };
            tokio::time::timeout(Duration::from_secs(15), connect).await.map_err(late)?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(url: &str) -> Result<S3> {
        let (region, access_key, secret_key) = ("us-east-1".into(), "a".into(), "b".into());
        S3::new(Settings { url: url.into(), region, access_key, secret_key, ca: None })
    }

    #[test]
    fn a_folder_is_required() {
        for wrong in [
            "https://s/bucket",
            "https://s/bucket/",
            "https://s",
            "s3://bucket/x",
            "https://s/b/../x",
            "https://s/b//x",
            "x",
        ] {
            assert!(with(wrong).is_err(), "{wrong}");
        }
        let s = with("https://s:443/bucket/grauri/").unwrap();
        assert_eq!((s.host.as_str(), s.bucket.as_str(), s.prefix.as_str()), ("s", "bucket", "grauri/"));
    }

    #[test]
    fn xml_values() {
        let x = "<A><Key>a&amp;b</Key></A><A><Key>c</Key></A>";
        assert_eq!(tags(x, "Key").iter().map(|t| unescape(t)).collect::<Vec<_>>(), ["a&b", "c"]);
    }
}
