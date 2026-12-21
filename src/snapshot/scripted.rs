//! An in-memory repository for the fetch tests. Every connection the
//! client opens is a `tokio::io::duplex` pair whose far end plays the
//! next scripted reply, so a test runs on the paused clock with no
//! socket and reads the attempt times off that clock.

use std::collections::VecDeque;
use std::future::{ready, Ready};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::http::Fetcher;

/// One move of the repository on a connection, after it has read the
/// request head.
pub(super) enum Step {
    /// Write these bytes.
    Send(Vec<u8>),
    /// Stay quiet for this long, then go on.
    Wait(Duration),
    /// Stay quiet until the client lets go of the connection.
    Stall,
}

/// The scripted repository: one reply per connection, in order. A
/// connection past the script, like one whose steps have run out, is
/// closed.
pub(super) struct Repository {
    replies: Mutex<VecDeque<Vec<Step>>>,
    seen: Mutex<Vec<(Instant, String)>>,
    connections: Mutex<JoinSet<()>>,
}

impl Repository {
    pub(super) fn new(replies: Vec<Vec<Step>>) -> Arc<Self> {
        Arc::new(Repository {
            replies: Mutex::new(replies.into()),
            seen: Mutex::new(Vec::new()),
            connections: Mutex::new(JoinSet::new()),
        })
    }

    /// A client whose every connection reaches this repository.
    pub(super) fn fetcher(self: &Arc<Self>) -> Fetcher {
        let executor = hyper_util::rt::TokioExecutor::new();
        Fetcher::Scripted(
            hyper_util::client::legacy::Client::builder(executor)
                .build(Connector(Arc::clone(self))),
        )
    }

    /// When each request arrived, on the test's clock.
    pub(super) fn arrivals(&self) -> Vec<Instant> {
        let seen = self.seen.lock().unwrap();
        seen.iter().map(|(at, _)| *at).collect()
    }

    /// The head of every request, in arrival order.
    pub(super) fn requests(&self) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        seen.iter().map(|(_, head)| head.clone()).collect()
    }

    /// Wait until every connection has ended. A `Step::Stall` ends only
    /// when the client closes its side, so this never returns while the
    /// client still holds a stalled connection.
    pub(super) async fn released(&self) {
        let mut connections = std::mem::take(&mut *self.connections.lock().unwrap());
        while connections.join_next().await.is_some() {}
    }

    async fn serve(self: Arc<Self>, mut wire: DuplexStream) {
        let reply = self.replies.lock().unwrap().pop_front();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if wire.read(&mut byte).await.unwrap_or(0) == 0 {
                return;
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        self.seen.lock().unwrap().push((Instant::now(), head));
        for step in reply.unwrap_or_default() {
            match step {
                Step::Send(bytes) => {
                    if wire.write_all(&bytes).await.is_err() {
                        return;
                    }
                }
                Step::Wait(quiet) => tokio::time::sleep(quiet).await,
                Step::Stall => while wire.read(&mut byte).await.unwrap_or(0) != 0 {},
            }
        }
    }
}

/// The connector behind `Repository::fetcher`.
#[derive(Clone)]
pub(in crate::snapshot) struct Connector(Arc<Repository>);

impl tower::Service<hyper::Uri> for Connector {
    type Response = TokioIo<Wire>;
    type Error = std::io::Error;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: hyper::Uri) -> Self::Future {
        let (near, far) = tokio::io::duplex(16 * 1024);
        let repository = Arc::clone(&self.0);
        let mut connections = self.0.connections.lock().unwrap();
        connections.spawn(repository.serve(far));
        ready(Ok(TokioIo::new(Wire(near))))
    }
}

/// The client's end of a scripted connection.
pub(in crate::snapshot) struct Wire(DuplexStream);

impl Connection for Wire {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// A response head with a declared `Content-Length`, which the body a
/// test sends after it need not honour.
pub(super) fn head(status: &str, headers: &str, declared: usize) -> Vec<u8> {
    format!("HTTP/1.1 {status}\r\n{headers}Content-Length: {declared}\r\nConnection: close\r\n\r\n")
        .into_bytes()
}

/// A response head in chunked transfer coding, which declares no
/// length. `chunks` and then `LAST_CHUNK` make its body.
pub(super) fn chunked_head(status: &str, headers: &str) -> Vec<u8> {
    format!("HTTP/1.1 {status}\r\n{headers}Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        .into_bytes()
}

/// `body` as chunks of up to 1,000 bytes, without the last-chunk marker.
pub(super) fn chunks(body: &[u8]) -> Vec<u8> {
    let mut coded = Vec::new();
    for chunk in body.chunks(1_000) {
        coded.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        coded.extend_from_slice(chunk);
        coded.extend_from_slice(b"\r\n");
    }
    coded
}

/// The marker that ends a chunked body.
pub(super) const LAST_CHUNK: &[u8] = b"0\r\n\r\n";
