//! The TCP connections under the channels of [`super::dialing`].

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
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
    /// Set for a channel that must not connect again.
    only: Option<Arc<OnlyConnection>>,
}

/// The one connection of a channel of [`super::dialing_once`].
#[derive(Debug, Default)]
pub struct OnlyConnection {
    /// The peer has said something. Before that nothing can have come from it, and
    /// another dial is as good.
    answered: AtomicBool,
    over: AtomicBool,
}

impl OnlyConnection {
    /// The peer had answered, and the connection is gone. A call that fails because of it finds this
    /// already said, and every later one of the channel fails too, unsent.
    pub fn is_over(&self) -> bool {
        self.over.load(Ordering::SeqCst)
    }

    /// Nobody calls over it any more. A connection whose peer never said a word stays as it is.
    pub(crate) fn ends(&self) {
        let answered = self.answered.load(Ordering::SeqCst);
        self.over.fetch_or(answered, Ordering::SeqCst);
    }
}

impl Within {
    pub(super) fn new(limit: Duration) -> Self {
        let mut tcp = HttpConnector::new();
        // The endpoint does the TLS of an `https` address.
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        // Shared among the addresses of a name, so one that is dead leaves time for the next.
        tcp.set_connect_timeout(Some(limit));
        Self {
            tcp,
            limit,
            only: None,
        }
    }

    pub(super) fn once(limit: Duration, only: Arc<OnlyConnection>) -> Self {
        Self {
            only: Some(only),
            ..Self::new(limit)
        }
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
        let only = self.only.clone();
        if let Some(only) = &only {
            only.ends();
            if only.is_over() {
                return Box::pin(async { Err("the connection of this channel is over".into()) });
            }
        }
        let tcp = self.tcp.call(uri);
        Box::pin(async move {
            Ok(TokioIo::new(Answered {
                tcp: tcp.await?.into_inner(),
                until: waits.then(|| Box::pin(tokio::time::sleep_until(ends))),
                only,
            }))
        })
    }
}

/// A stream that fails if its peer has said nothing by a certain time.
pub(super) struct Answered {
    tcp: TcpStream,
    /// Nothing once the peer has said something.
    until: Option<Pin<Box<Sleep>>>,
    only: Option<Arc<OnlyConnection>>,
}

impl Answered {
    /// `outcome`, noted if the stream failed.
    fn noted<T>(&self, outcome: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if let (Some(only), Poll::Ready(Err(_))) = (&self.only, &outcome) {
            only.ends();
        }
        outcome
    }
}

impl Drop for Answered {
    fn drop(&mut self) {
        if let Some(only) = &self.only {
            only.ends();
        }
    }
}

impl AsyncRead for Answered {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.tcp).poll_read(cx, buf);
        let read = self.noted(read);
        if let (Some(only), Poll::Ready(Ok(()))) = (&self.only, &read) {
            if buf.filled().len() > before {
                only.answered.store(true, Ordering::SeqCst);
            } else if buf.remaining() > 0 {
                // The peer has closed it.
                only.ends();
            }
        }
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
        let written = Pin::new(&mut self.tcp).poll_write(cx, buf);
        self.noted(written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs);
        self.noted(written)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let written = Pin::new(&mut self.tcp).poll_flush(cx);
        self.noted(written)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
