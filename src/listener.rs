//! A TCP listener whose port is free once its owner is gone.

use std::io;
use std::ops::Deref;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::net::TcpListener;

mod accepted;

pub(crate) use accepted::Accepted;
use accepted::Guests;

/// A listener that ends when it is dropped.
///
/// Closing a listener ends it only when nothing else has the open socket, and
/// until then nobody can bind the port. Others can have it for a moment: a child
/// process between fork and exec, and any program that looks at this process's open
/// files, as `lsof` and process monitors do. The drop therefore ends the listening by
/// name, so the next bind succeeds at once whoever else has the socket. What it has
/// accepted goes on. The socket can't be taken out, so nobody is handed one that ends
/// here.
pub(crate) struct OwnedListener(TcpListener);

impl OwnedListener {
    /// The connections that it accepts, without a delay of small writes. It ends with the
    /// stream.
    pub(crate) fn incoming(self) -> impl tokio_stream::Stream<Item = io::Result<Accepted>> {
        Incoming {
            listener: self,
            guests: Guests::default(),
        }
    }
}

impl From<TcpListener> for OwnedListener {
    fn from(listener: TcpListener) -> Self {
        OwnedListener(listener)
    }
}

impl Deref for OwnedListener {
    type Target = TcpListener;

    fn deref(&self) -> &TcpListener {
        &self.0
    }
}

impl Drop for OwnedListener {
    fn drop(&mut self) {
        end_listening(&self.0);
    }
}

struct Incoming {
    listener: OwnedListener,
    guests: Guests,
}

impl tokio_stream::Stream for Incoming {
    type Item = io::Result<Accepted>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.listener
            .poll_accept(cx)
            .map_ok(|(tcp, peer)| {
                let _ = tcp.set_nodelay(true);
                self.guests.welcome(tcp, peer.ip())
            })
            .map(Some)
    }
}

/// End the listening on this socket for everybody who has it. The close that follows
/// ends it where this call can't.
#[cfg(unix)]
pub(crate) fn end_listening(listener: &impl std::os::fd::AsRawFd) {
    // SAFETY: the caller has the listener open through this call, so the number names
    // its socket.
    unsafe { libc::shutdown(listener.as_raw_fd(), libc::SHUT_RDWR) };
}

#[cfg(not(unix))]
pub(crate) fn end_listening<L>(_listener: &L) {}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::test_support::share_listener;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn the_port_is_free_while_a_child_still_has_the_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = share_listener(addr.port());
        drop(listener);
        let taken = TcpListener::bind(addr).await.unwrap_err();
        assert_eq!(taken.kind(), io::ErrorKind::AddrInUse);
        drop(shared);

        let listener = OwnedListener::from(TcpListener::bind(addr).await.unwrap());
        let _shared = share_listener(addr.port());
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut incoming = Box::pin(listener.incoming());
        let accepted = tokio_stream::StreamExt::next(&mut incoming).await;
        let mut accepted = accepted.unwrap().unwrap();
        drop(incoming);
        TcpListener::bind(addr).await.unwrap();

        // What it accepted goes on.
        client.write_all(b"still here").await.unwrap();
        let mut read = [0; 10];
        accepted.read_exact(&mut read).await.unwrap();
        assert_eq!(&read, b"still here");
    }
}
