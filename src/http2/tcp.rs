//! The TCP connections under the channels of [`super::dialing`].

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Instant, Sleep};
use tonic::codegen::{http::Uri, BoxFuture, Service, StdError};

/// Connects within a limit. The peer of an `https` address has to say its first word within
/// the same one, or the stream fails, and the TLS handshake with it.
///
/// tonic's own limit covers the handshake as well, but a call that it ends says `UNKNOWN`.
/// An error of the stream is one of the connection, which says `UNAVAILABLE`.
#[derive(Clone)]
pub(super) struct Within {
    tcp: HttpConnector,
    limit: Duration,
}

impl Within {
    pub(super) fn new(limit: Duration) -> Self {
        let mut tcp = HttpConnector::new();
        // The endpoint does the TLS of an `https` address.
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        // Shared among the addresses of a name, so one that is dead leaves time for the next.
        tcp.set_connect_timeout(Some(limit));
        Self { tcp, limit }
    }
}

impl Service<Uri> for Within {
    type Response = TokioIo<Answered>;
    type Error = StdError;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.tcp.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let ends = Instant::now() + self.limit;
        let waits = uri.scheme_str() == Some("https");
        let tcp = self.tcp.call(uri);
        Box::pin(async move {
            Ok(TokioIo::new(Answered {
                tcp: tcp.await?.into_inner(),
                until: waits.then(|| Box::pin(tokio::time::sleep_until(ends))),
            }))
        })
    }
}

/// A stream that fails if its peer has said nothing by a certain time.
pub(super) struct Answered {
    tcp: TcpStream,
    /// Nothing once the peer has said something.
    until: Option<Pin<Box<Sleep>>>,
}

impl AsyncRead for Answered {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = Pin::new(&mut self.tcp).poll_read(cx, buf);
        let Some(until) = &mut self.until else {
            return read;
        };
        if read.is_ready() {
            self.until = None;
            return read;
        }
        until.as_mut().poll(cx).map(|()| {
            let error = "the peer took the connection and said nothing";
            Err(io::Error::new(io::ErrorKind::TimedOut, error))
        })
    }
}

impl AsyncWrite for Answered {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
