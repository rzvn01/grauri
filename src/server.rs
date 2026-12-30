//! Accepts connections. Slow or silent clients are disconnected, and there is a
//! limit on open connections, so that they cannot use up all files.
use axum::body::{Body, Bytes, HttpBody};
use axum::serve::Listener;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Semaphore;
use tokio::time::Sleep;

/// A new connection has to send something in this time.
const FIRST: Duration = Duration::from_secs(20);
/// Time for the headers of a request, also counted while a connection is idle.
const HEADERS: Duration = Duration::from_secs(75);
const MOST: usize = 10_000;
/// A connection of HTTP/1 ends if the head of a request is not complete after this many bytes. The
/// last read can bring about as much again. A token for hundreds of collections fits. Bodies pass
/// in pieces.
const HEAD: usize = 64 << 10;
/// Requests that a connection of HTTP/2 may have open at once. More of them wait at the client.
const STREAMS: u32 = 200;
/// Bytes of the headers of one of them. A token for about two hundred collections fits.
const HEADERS_2: u32 = 16 << 10;
/// The next part of a request has to arrive in this time, and all of it in the other. Pods of a
/// group send each other everything they have, which takes as long as it takes.
const PART: Duration = Duration::from_secs(30);
const WHOLE: Duration = Duration::from_secs(1800);

/// The address a connection comes from.
#[derive(Clone, Copy)]
pub struct Source(pub IpAddr);

/// The same in a request that the relay has built again, for the log. For what a standby has passed
/// on, this is the standby.
#[derive(Clone, Copy)]
pub struct Seen(pub IpAddr);

/// Fails if the sender stops in the middle.
struct Timed {
    body: Body,
    part: Pin<Box<Sleep>>,
    whole: Pin<Box<Sleep>>,
}

impl HttpBody for Timed {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        c: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, axum::Error>>> {
        let next = Pin::new(&mut self.body).poll_frame(c);
        if next.is_ready() {
            self.part.as_mut().reset(tokio::time::Instant::now() + PART);
            return next;
        }
        if self.part.as_mut().poll(c).is_ready() || self.whole.as_mut().poll(c).is_ready() {
            let late = std::io::Error::from(std::io::ErrorKind::TimedOut);
            return Poll::Ready(Some(Err(axum::Error::new(late))));
        }
        Poll::Pending
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

/// Open connections of each address, so that one of them cannot take all.
#[derive(Clone, Default)]
struct Guests(Arc<Mutex<HashMap<IpAddr, usize>>>);

struct Guest(Guests, IpAddr);

impl Guests {
    fn enter(&self, ip: IpAddr, most: usize) -> Option<Guest> {
        let mut all = self.0.lock().unwrap();
        let n = all.entry(ip).or_insert(0);
        if *n >= most {
            return None;
        }
        *n += 1;
        Some(Guest(self.clone(), ip))
    }
}

impl Drop for Guest {
    fn drop(&mut self) {
        let mut all = self.0 .0.lock().unwrap();
        if let Some(n) = all.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                all.remove(&self.1);
            }
        }
    }
}

/// Raises the limit of open files as far as allowed and leaves room for data.
fn connections() -> usize {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: the pointer is valid for both calls, which only read or fill it.
    unsafe {
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
            return 500;
        }
        let more = libc::rlimit { rlim_cur: limit.rlim_max, ..limit };
        if libc::setrlimit(libc::RLIMIT_NOFILE, &more) == 0 {
            limit.rlim_cur = limit.rlim_max;
        }
    }
    // Each interface gets a part.
    ((limit.rlim_cur as usize).saturating_sub(300) / 3).clamp(50, MOST)
}

/// Bytes that show the version of HTTP. Its own time limits start after them.
const PREFACE: usize = 24;

/// Fails if the first bytes take too long.
struct Patient<S> {
    stream: S,
    missing: usize,
    limit: Option<Pin<Box<Sleep>>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Patient<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        c: &mut Context<'_>,
        b: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = b.filled().len();
        let read = Pin::new(&mut self.stream).poll_read(c, b);
        if read.is_ready() {
            self.missing = self.missing.saturating_sub(b.filled().len() - before);
            if self.missing == 0 {
                self.limit = None;
            }
        } else if let Some(limit) = &mut self.limit {
            if limit.as_mut().poll(c).is_ready() {
                return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
            }
        }
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Patient<S> {
    fn poll_write(mut self: Pin<&mut Self>, c: &mut Context<'_>, b: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(c, b)
    }
    fn poll_flush(mut self: Pin<&mut Self>, c: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(c)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, c: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(c)
    }
}

/// Serves until `stop` is done, then finishes the open requests.
pub async fn run<L>(mut listener: L, router: axum::Router, stop: impl Future<Output = ()>)
where
    L: Listener<Addr = SocketAddr>,
{
    let most = connections();
    let slots = Arc::new(Semaphore::new(most));
    let guests = Guests::default();
    let open = GracefulShutdown::new();
    let mut builder = Builder::new(TokioExecutor::new());
    builder.http1().timer(TokioTimer::new()).header_read_timeout(HEADERS).max_buf_size(HEAD);
    let alive = Duration::from_secs(30);
    let http2 = &mut builder.http2();
    http2.timer(TokioTimer::new()).keep_alive_interval(alive).keep_alive_timeout(alive);
    http2.max_concurrent_streams(STREAMS).max_header_list_size(HEADERS_2);
    tokio::pin!(stop);
    loop {
        // Without a free slot, new connections wait in the queue of the system.
        let next = async {
            let slot = slots.clone().acquire_owned().await.expect("the semaphore stays open");
            (slot, listener.accept().await)
        };
        let (slot, (stream, from)) = tokio::select! {
            next = next => next,
            _ = &mut stop => break,
        };
        let from = from.ip().to_canonical();
        // An ingress is one address too, so it may use most of them.
        let Some(guest) = guests.enter(from, most * 3 / 4) else { continue };
        let io = Patient { stream, missing: PREFACE, limit: Some(Box::pin(tokio::time::sleep(FIRST))) };
        let service = TowerToHyperService::new(router.clone().layer(axum::middleware::map_request(
            move |mut r: axum::extract::Request| async move {
                r.extensions_mut().insert(Source(from));
                let whole = if r.uri().path() == "/group/contents" { 24 * WHOLE } else { WHOLE };
                r.map(|body| {
                    let after = |t| Box::pin(tokio::time::sleep(t));
                    Body::new(Timed { body, part: after(PART), whole: after(whole) })
                })
            },
        )));
        let connection = builder.serve_connection(TokioIo::new(io), service).into_owned();
        let connection = open.watch(connection);
        tokio::spawn(async move {
            let _ = connection.await;
            drop((slot, guest));
        });
    }
    open.shutdown().await;
}
