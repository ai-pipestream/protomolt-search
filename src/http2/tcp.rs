//! The TCP connections under the channels of [`super::dialing`].

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::{Instant, Sleep};
use tonic::codegen::{http::Uri, BoxFuture, Service, StdError};

use super::watch::{Watch, Watching};

/// Connects within a limit. The peer of an `https` address has to say its first word within
/// the same one, or the stream fails, and the TLS handshake with it.
///
/// tonic's own limit covers the handshake as well, but a call that it ends says `UNKNOWN`.
/// An error of the stream is one of the connection, which says `UNAVAILABLE`.
#[derive(Clone)]
pub(super) struct Within {
    tcp: HttpConnector,
    limit: Duration,
    watch: Option<Watch>,
    heard: Option<Arc<Notify>>,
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
            watch: None,
            heard: None,
        }
    }

    /// Its connections go on under `watch`.
    pub(super) fn watched(self, watch: Watch) -> Self {
        let watch = Some(watch);
        Self { watch, ..self }
    }

    /// `heard` learns of the first word of a peer.
    pub(super) fn telling(self, heard: Arc<Notify>) -> Self {
        let heard = Some(heard);
        Self { heard, ..self }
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
        let (watch, heard) = (self.watch.clone(), self.heard.clone());
        Box::pin(async move {
            Ok(TokioIo::new(Answered {
                tcp: tcp.await?.into_inner(),
                until: waits.then(|| Box::pin(tokio::time::sleep_until(ends))),
                watch: watch.map(Watch::begin),
                heard,
            }))
        })
    }
}

/// A stream that fails if its peer has said nothing by a certain time, or once its
/// [`Watch`] says that the connection is dead.
pub(super) struct Answered {
    tcp: TcpStream,
    /// Nothing once the peer has said something.
    until: Option<Pin<Box<Sleep>>>,
    watch: Option<Watching>,
    heard: Option<Arc<Notify>>,
}

impl Answered {
    /// An error if this stream has waited for too long.
    fn poll_given_up(&mut self, cx: &mut Context<'_>) -> Poll<io::Error> {
        let too_late = |why| Poll::Ready(io::Error::new(io::ErrorKind::TimedOut, why));
        if let Some(until) = &mut self.until {
            if until.as_mut().poll(cx).is_ready() {
                return too_late("the peer took the connection and said nothing");
            }
        }
        if let Some(watch) = &mut self.watch {
            if watch.poll_dead(&self.tcp, cx).is_ready() {
                return too_late("the connection is dead");
            }
        }
        Poll::Pending
    }

    /// `written`, or an error if the peer takes nothing any more.
    fn count_written(
        &mut self,
        written: Poll<io::Result<usize>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        match &written {
            Poll::Pending => return self.poll_given_up(cx).map(Err),
            Poll::Ready(Ok(bytes)) => {
                if let Some(watch) = &mut self.watch {
                    watch.written += *bytes as u64;
                }
            }
            Poll::Ready(Err(_)) => {}
        }
        written
    }
}

impl AsyncRead for Answered {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        if Pin::new(&mut self.tcp).poll_read(cx, buf)?.is_pending() {
            return self.poll_given_up(cx).map(Err);
        }
        self.until = None;
        let read = buf.filled().len() - before;
        if let Some(watch) = &mut self.watch {
            watch.read += read as u64;
        }
        if let Some(heard) = self.heard.take_if(|_| read != 0) {
            heard.notify_one();
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Answered {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.tcp).poll_write(cx, buf);
        self.count_written(written, cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs);
        self.count_written(written, cx)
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
