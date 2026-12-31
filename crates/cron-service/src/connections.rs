//! Accepts HTTP connections and limits what an idle or malicious client can
//! hold on to: how many connections there are, and how long each may wait for
//! its client, whether that is to send a request or to read an answer.
//!
//! The server that comes with axum, our web framework, does not have these
//! limits. That is why this file uses hyper, the library that axum is built on.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;
use tokio_util::sync::CancellationToken;

pub struct Limits {
    /// Connections beyond this many wait to be accepted.
    pub max_connections: usize,
    pub header_timeout: Duration,
    pub write_timeout: Duration,
}

/// How long a connection may go without a complete request header. This also
/// limits how long it may be idle, so it is longer than the 60 seconds for
/// which load balancers commonly keep idle connections. If this side closed
/// one first, the balancer could be sending a request on it at that moment.
pub const HEADER_TIMEOUT: Duration = Duration::from_secs(75);

/// The most that the first line and the headers of a request can have. The longest
/// that a call needs is about 7 KB, for a URL of a target with all of its characters
/// escaped, and what is in front of the service may add some headers.
///
/// Each connection has a buffer that can grow to this size before anybody knows who
/// the client is. All of them together have to fit into memory.
const MAX_HEAD_BYTES: usize = 32 * 1024;

/// How long a client may take to read what has been sent to it.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long to wait after a failure to accept, which usually means that the
/// process has too many files open.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Serves `router` until `stop` is cancelled, then waits for the requests in
/// progress.
pub async fn serve(listener: TcpListener, router: Router, limits: Limits, stop: CancellationToken) {
    let slots = Arc::new(Semaphore::new(limits.max_connections));
    let shutdown = GracefulShutdown::new();
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(limits.header_timeout)
        .max_buf_size(MAX_HEAD_BYTES);

    while let Some(Some((stream, slot))) = stop.run_until_cancelled(accept(&listener, &slots)).await
    {
        let service = TowerToHyperService::new(router.clone());
        let stream = WriteDeadline::new(stream, limits.write_timeout);
        let connection = http.serve_connection(TokioIo::new(stream), service);
        let connection = shutdown.watch(connection);
        tokio::spawn(async move {
            let _slot = slot;
            if let Err(error) = connection.await {
                tracing::debug!(%error, "a connection ended with an error");
            }
        });
    }
    drop(listener);
    shutdown.shutdown().await;
}

/// Takes the next connection as soon as the server is below its limit. Until
/// then, new ones wait outside this process.
async fn accept(
    listener: &TcpListener,
    slots: &Arc<Semaphore>,
) -> Option<(TcpStream, OwnedSemaphorePermit)> {
    let slot = slots.clone().acquire_owned().await.ok()?;
    loop {
        match listener.accept().await {
            Ok((stream, _)) => return Some((stream, slot)),
            Err(error) => {
                tracing::warn!(%error, "could not accept a connection");
                tokio::time::sleep(ACCEPT_PAUSE).await;
            }
        }
    }
}

/// Fails a stream whose peer is too slow to take what was written.
///
/// hyper flushes the stream when it has handed over everything it had to send.
/// The time runs from the first write that had to wait until then. Counting
/// from the last progress instead would let a peer that takes a little at a
/// time go on for ever.
struct WriteDeadline {
    stream: TcpStream,
    timeout: Duration,
    waiting: Option<Pin<Box<Sleep>>>,
}

impl WriteDeadline {
    fn new(stream: TcpStream, timeout: Duration) -> Self {
        Self {
            stream,
            timeout,
            waiting: None,
        }
    }

    /// Turns a write that is still waiting into an error once its time is up.
    fn or_too_late(
        &mut self,
        written: Poll<io::Result<usize>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            return written;
        }
        let timeout = self.timeout;
        let timer = self
            .waiting
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(timer.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl AsyncWrite for WriteDeadline {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write(cx, bytes);
        self.or_too_late(written, cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        parts: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.stream).poll_write_vectored(cx, parts);
        self.or_too_late(written, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
        self.waiting = None;
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl AsyncRead for WriteDeadline {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

#[cfg(test)]
mod tests {
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nhost: x\r\n\r\n";

    /// Too much for the buffers of a connection.
    const BIG: usize = 30_000_000;

    fn limits(max_connections: usize) -> Limits {
        Limits {
            max_connections,
            header_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(60),
        }
    }

    async fn start(limits: Limits) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new()
            .route("/", get(async || "ok"))
            .route("/big", get(async || vec![0; BIG]));
        let stop = CancellationToken::new();
        tokio::spawn(serve(listener, router, limits, stop));
        address
    }

    async fn is_answered(stream: &mut TcpStream) -> bool {
        let mut answer = [0; 12];
        let read = stream.read_exact(&mut answer);
        match tokio::time::timeout(Duration::from_millis(300), read).await {
            Ok(result) => result.is_ok() && &answer == b"HTTP/1.1 200",
            Err(_) => false,
        }
    }

    #[tokio::test]
    async fn an_unfinished_request_is_cut_off() {
        let address = start(Limits {
            header_timeout: Duration::from_millis(100),
            ..limits(10)
        })
        .await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let mut rest = Vec::new();
        let closed = stream.read_to_end(&mut rest);
        let closed = tokio::time::timeout(Duration::from_secs(10), closed).await;
        assert!(closed.is_ok(), "the connection stayed open");
    }

    /// The client does not send the end of them, so nothing else would stop it.
    #[tokio::test]
    async fn headers_that_are_too_long_are_refused() {
        let address = start(limits(10)).await;
        for (length, expected) in [(30_000, "200 OK"), (40_000, "431 Request Header Fields")] {
            let mut stream = TcpStream::connect(address).await.unwrap();
            let head = format!("GET / HTTP/1.1\r\nhost: x\r\na: {}", "a".repeat(length));
            stream.write_all(head.as_bytes()).await.unwrap();
            if length < MAX_HEAD_BYTES {
                stream.write_all(b"\r\n\r\n").await.unwrap();
            }
            let mut answer = [0; 40];
            let read = stream.read(&mut answer);
            let read = tokio::time::timeout(Duration::from_secs(10), read).await;
            let answer = String::from_utf8_lossy(&answer[..read.unwrap().unwrap()]).into_owned();
            assert!(answer.contains(expected), "{length}: {answer}");
        }
    }

    #[tokio::test]
    async fn connections_beyond_the_limit_wait() {
        let address = start(limits(1)).await;
        let mut first = TcpStream::connect(address).await.unwrap();
        first.write_all(REQUEST).await.unwrap();
        assert!(is_answered(&mut first).await);

        let mut second = TcpStream::connect(address).await.unwrap();
        second.write_all(REQUEST).await.unwrap();
        assert!(!is_answered(&mut second).await);
        drop(first);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(is_answered(&mut second).await);
    }

    const BIG_REQUEST: &[u8] = b"GET /big HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n";

    #[tokio::test]
    async fn a_client_that_does_not_read_is_cut_off() {
        let address = start(Limits {
            write_timeout: Duration::from_millis(500),
            ..limits(1)
        })
        .await;
        let mut stuck = TcpStream::connect(address).await.unwrap();
        stuck.write_all(BIG_REQUEST).await.unwrap();
        let mut second = TcpStream::connect(address).await.unwrap();
        second.write_all(REQUEST).await.unwrap();
        assert!(!is_answered(&mut second).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(is_answered(&mut second).await);
    }

    /// Reading a little at a time does not keep the connection either.
    #[tokio::test]
    async fn a_client_that_reads_too_slowly_is_cut_off() {
        let address = start(Limits {
            write_timeout: Duration::from_millis(500),
            ..limits(1)
        })
        .await;
        let mut slow = TcpStream::connect(address).await.unwrap();
        slow.write_all(BIG_REQUEST).await.unwrap();
        let mut buffer = vec![0; 200_000];
        let mut total = 0;
        while let Ok(count @ 1..) = slow.read(&mut buffer).await {
            total += count;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(total < BIG, "all of it was sent");
    }

    #[tokio::test]
    async fn a_client_that_reads_gets_a_long_answer() {
        let address = start(limits(1)).await;
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(BIG_REQUEST).await.unwrap();
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.unwrap();
        assert!(answer.len() > BIG);
    }
}
