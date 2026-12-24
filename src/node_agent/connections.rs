//! Accepted connections a placed shard's owner can close.
//!
//! tonic serves each accepted connection in a task of its own, so ending
//! the server task closes only the listener: an established HTTP/2
//! connection would keep calling the dropped shard. Each accepted stream
//! here watches one shared signal. Once it is raised, every read and
//! write on the stream fails, so the connection ends and a request on it
//! gets a transport error, not an answer. Only [`ConnectionCloser::close`]
//! raises it: a closer dropped without it (the agent itself dropped at
//! shutdown) leaves its connections to finish their calls.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_stream::wrappers::{TcpListenerStream, WatchStream};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::{Connected, TcpConnectInfo};

/// The owner's side: [`Self::close`] ends every connection accepted
/// under it. Dropping it closes none.
pub(super) struct ConnectionCloser(watch::Sender<bool>);

impl ConnectionCloser {
    pub(super) fn new() -> Self {
        ConnectionCloser(watch::channel(false).0)
    }

    pub(super) fn close(&self) {
        self.0.send_replace(true);
    }

    /// The listener's accepted streams, with `TCP_NODELAY` set, each
    /// closed when this closer is.
    pub(super) fn incoming(
        &self,
        listener: TcpListener,
    ) -> impl Stream<Item = io::Result<ClosableStream>> {
        let closed = self.0.subscribe();
        TcpListenerStream::new(listener).map(move |accepted| {
            accepted.map(|stream| {
                let _ = stream.set_nodelay(true);
                ClosableStream {
                    inner: stream,
                    signal: Some(WatchStream::new(closed.clone())),
                    closed: false,
                }
            })
        })
    }
}

/// An accepted stream that fails every read and write once its closer
/// is raised.
pub(super) struct ClosableStream {
    inner: TcpStream,
    /// None once the closer is gone: nothing can close the stream then.
    signal: Option<WatchStream<bool>>,
    closed: bool,
}

impl ClosableStream {
    /// Fail once the signal is raised or its sender is gone. Polling the
    /// signal registers the task's waker, so a connection waiting on a
    /// read is woken when the shard is dropped.
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        while !self.closed {
            let Some(signal) = self.signal.as_mut() else {
                return Ok(());
            };
            match Pin::new(signal).poll_next(cx) {
                Poll::Ready(Some(closed)) => self.closed = closed,
                Poll::Ready(None) => self.signal = None,
                Poll::Pending => return Ok(()),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "the shard this connection served was dropped",
        ))
    }
}

impl AsyncRead for ClosableStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for ClosableStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl Connected for ClosableStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}
