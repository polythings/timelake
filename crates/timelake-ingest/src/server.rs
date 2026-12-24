//! Serving HTTP to clients that may be broken or unfriendly. axum's own server waits for each of them
//! for good, and for any number of them; here, what one can take is limited, also before it has shown
//! a token.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::map_response;
use axum::response::Response;
use axum::serve::Listener;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Sleep;

/// The most bytes a request's headers have. A connection's buffer can be twice that, since it is
/// checked after a read. It is memory outside the pipeline's limits, and a client needs no token to
/// fill it.
const MAX_HEADERS: usize = 64 * 1024;

/// What clients may take of a server.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// How long a request's headers may take, and how long a client may take nothing of its answer.
    /// Also closes a connection without requests.
    pub client_timeout: Duration,
    /// Connections open at a time. The next one waits in the system's queue.
    pub max_connections: usize,
    /// How long the requests under way may take once the server stops.
    pub stop_timeout: Duration,
}

/// Answers requests until `stop` resolves, then finishes those it has.
pub(crate) async fn serve(
    mut listener: TcpListener,
    routes: Router,
    limits: Limits,
    stop: impl Future<Output = ()> + Send,
) {
    let routes = routes.layer(map_response(close_refused));
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(limits.client_timeout)
        .max_header_size(MAX_HEADERS)
        .max_buf_size(MAX_HEADERS);
    let places = Arc::new(Semaphore::new(limits.max_connections.min(Semaphore::MAX_PERMITS)));
    let (open, mut connections) = (GracefulShutdown::new(), JoinSet::new());
    let accept = async {
        // Without a free place, the next one waits in the system's queue.
        while let Ok(place) = places.clone().acquire_owned().await {
            // axum's: after an error it goes on, a second later if the process has no file handle left.
            let (stream, _) = Listener::accept(&mut listener).await;
            let stream = TokioIo::new(WriteTimeout::new(stream, limits.client_timeout));
            let connection = open.watch(http.serve_connection(stream, TowerToHyperService::new(routes.clone())));
            connections.spawn(async move {
                if let Err(e) = connection.await {
                    tracing::debug!("an HTTP connection ended: {e}");
                }
                drop(place);
            });
            // Forgets those that ended.
            while connections.try_join_next().is_some() {}
        }
    };
    tokio::select! {
        () = accept => {}
        () = stop => {}
    }
    // Whoever connects from now on is refused, and doesn't wait.
    drop(listener);
    finish(open.shutdown(), connections, limits.stop_timeout).await;
}

/// Waits until the connections have `ended`, and closes those that still haven't after `limit`: one bad
/// client must not keep the program from ending.
async fn finish(ended: impl Future<Output = ()>, mut connections: JoinSet<()>, limit: Duration) {
    if tokio::time::timeout(limit, ended).await.is_err() {
        while connections.try_join_next().is_some() {}
        tracing::warn!("closing {} HTTP connections that didn't end within {limit:?}", connections.len());
    }
    connections.shutdown().await;
}

/// Ends the connection with an answer that anyone can get without a token. Else a client could keep its
/// place for good with such requests.
async fn close_refused(mut response: Response) -> Response {
    if matches!(
        response.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
    ) {
        response.headers_mut().insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

/// A stream whose writes fail once the other side has taken nothing for `limit`. hyper has no such
/// limit: with a client that sends requests and doesn't read the answers, it waits for good.
#[derive(Debug)]
struct WriteTimeout<S> {
    stream: S,
    limit: Duration,
    /// Runs while a write waits.
    waiting: Option<Pin<Box<Sleep>>>,
}

impl<S> WriteTimeout<S> {
    fn new(stream: S, limit: Duration) -> Self {
        Self { stream, limit, waiting: None }
    }

    fn limited<T>(&mut self, cx: &mut Context<'_>, written: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if written.is_ready() {
            self.waiting = None;
            return written;
        }
        let limit = self.limit;
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        waiting.as_mut().poll(cx).map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for WriteTimeout<S> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut this.stream).poll_write(cx, buf);
        this.limited(cx, written)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let written = Pin::new(&mut this.stream).poll_write_vectored(cx, bufs);
        this.limited(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    /// Without a limit: a TCP stream has nothing to flush.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let done = Pin::new(&mut this.stream).poll_shutdown(cx);
        this.limited(cx, done)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;

    /// Far longer than what is waited for takes.
    const SOON: Duration = Duration::from_secs(20);

    #[tokio::test]
    async fn a_connection_that_does_not_end_is_closed() {
        let mut connections = JoinSet::new();
        let (held, closed) = tokio::sync::oneshot::channel::<()>();
        connections.spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        let finished = finish(std::future::pending(), connections, Duration::from_millis(50));
        tokio::time::timeout(SOON, finished).await.expect("it waits for good");
        assert!(closed.await.is_err());
    }

    #[tokio::test]
    async fn a_write_waits_only_as_long_as_nothing_is_read() {
        let limit = Duration::from_secs(2);
        let (server, mut client) = duplex(4);
        let mut server = WriteTimeout::new(server, limit);
        // Slower than the limit in all, but never for as long at a time.
        let reader = tokio::spawn(async move {
            let mut read = [0; 4];
            for _ in 0..7 {
                tokio::time::sleep(limit / 4).await;
                client.read_exact(&mut read).await.unwrap();
            }
            client
        });
        server.write_all(&[1; 28]).await.unwrap();
        let _client = reader.await.unwrap();
        let started = tokio::time::Instant::now();
        let written = tokio::time::timeout(SOON, server.write_all(&[1; 20])).await;
        let error = written.expect("it waits for good").unwrap_err();
        assert!(error.kind() == io::ErrorKind::TimedOut && started.elapsed() >= limit, "{error}");
    }
}
