//! Accepts connections. Slow or silent clients are disconnected, and there is a
//! limit on open connections, so that they cannot use up all files.
use axum::serve::Listener;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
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

/// Fails if the first byte takes too long.
struct Patient<S> {
    stream: S,
    limit: Option<Pin<Box<Sleep>>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Patient<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        c: &mut Context<'_>,
        b: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let read = Pin::new(&mut self.stream).poll_read(c, b);
        if read.is_ready() {
            self.limit = None;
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
    L: Listener,
{
    let slots = Arc::new(Semaphore::new(connections()));
    let open = GracefulShutdown::new();
    let mut builder = Builder::new(TokioExecutor::new());
    builder.http1().timer(TokioTimer::new()).header_read_timeout(HEADERS);
    let alive = Duration::from_secs(30);
    builder.http2().timer(TokioTimer::new()).keep_alive_interval(alive).keep_alive_timeout(alive);
    tokio::pin!(stop);
    loop {
        // Without a free slot, new connections wait in the queue of the system.
        let next = async {
            let slot = slots.clone().acquire_owned().await.expect("the semaphore stays open");
            (slot, listener.accept().await.0)
        };
        let (slot, stream) = tokio::select! {
            next = next => next,
            _ = &mut stop => break,
        };
        let io = Patient { stream, limit: Some(Box::pin(tokio::time::sleep(FIRST))) };
        let service = TowerToHyperService::new(router.clone());
        let connection = builder.serve_connection(TokioIo::new(io), service).into_owned();
        let connection = open.watch(connection);
        tokio::spawn(async move {
            let _ = connection.await;
            drop(slot);
        });
    }
    open.shutdown().await;
}
