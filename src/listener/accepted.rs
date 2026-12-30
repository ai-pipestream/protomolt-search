//! Accepted connections whose peer has come again, though the old one never ended.
//!
//! A peer that lost its network for a while, or whose connection something in between
//! forgot, dials again and goes on. The old connection says nothing, and with it stays what
//! its calls hold, such as a shard's claim for one writer. The peer's next call must not
//! wait for that until a ping has gone without an answer for the whole of its limit.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::futures::OwnedNotified;
use tokio::sync::Notify;
use tokio::time::{Instant, Sleep};
use tonic::transport::server::{Connected, TcpConnectInfo};

use crate::tcp_state::{ask_each, ask_no_more, attempts_without_answer};

/// How often a connection in doubt is looked at, and its peer asked.
const LOOK: Duration = Duration::from_secs(1);
/// So many attempts in a row that nobody answered are taken for a dead connection.
const LOST: u8 = 3;

/// The open connections of a listener by the address of their peer.
#[derive(Clone, Default)]
pub(super) struct Guests(Arc<Mutex<HashMap<IpAddr, Vec<Arc<Notify>>>>>);

impl Guests {
    /// `tcp`, just accepted. The older connections of the same address learn that their peer
    /// has come again.
    pub(super) fn welcome(&self, tcp: TcpStream, peer: IpAddr) -> Accepted {
        let came_again = Arc::new(Notify::new());
        let mut open = self.open();
        let of_peer = open.entry(peer).or_default();
        for older in &*of_peer {
            older.notify_one();
        }
        of_peer.push(Arc::clone(&came_again));
        drop(open);
        Accepted {
            tcp,
            told: Box::pin(Arc::clone(&came_again).notified_owned()),
            doubt: None,
            came_again,
            peer,
            guests: self.clone(),
        }
    }

    fn open(&self) -> MutexGuard<'_, HashMap<IpAddr, Vec<Arc<Notify>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A connection that fails once its peer has come again and answers nothing on this one.
/// A peer that is there answers at once, also when it takes nothing or its process stands
/// still, because its operating system does that.
pub(crate) struct Accepted {
    tcp: TcpStream,
    came_again: Arc<Notify>,
    /// Ready when the peer has come again.
    told: Pin<Box<OwnedNotified>>,
    doubt: Option<Doubt>,
    peer: IpAddr,
    guests: Guests,
}

impl Drop for Accepted {
    fn drop(&mut self) {
        let mut open = self.guests.open();
        if let Some(of_peer) = open.get_mut(&self.peer) {
            of_peer.retain(|one| !Arc::ptr_eq(one, &self.came_again));
            if of_peer.is_empty() {
                open.remove(&self.peer);
            }
        }
    }
}

impl Accepted {
    /// Ready with an error once the connection is dead.
    fn poll_dead(&mut self, cx: &mut Context<'_>) -> Poll<io::Error> {
        loop {
            let Some(doubt) = &mut self.doubt else {
                std::task::ready!(self.told.as_mut().poll(cx));
                self.told = Box::pin(Arc::clone(&self.came_again).notified_owned());
                ask_each(&self.tcp, LOOK);
                self.doubt = Some(Doubt::new(attempts_without_answer(&self.tcp)));
                continue;
            };
            std::task::ready!(doubt.look.as_mut().poll(cx));
            doubt.look.as_mut().reset(Instant::now() + LOOK);
            match doubt.judge(attempts_without_answer(&self.tcp)) {
                Verdict::Open => {}
                Verdict::Alive => {
                    ask_no_more(&self.tcp);
                    self.doubt = None;
                }
                Verdict::Dead => {
                    let why = "the peer has come again and answers nothing on this connection";
                    return Poll::Ready(io::Error::new(io::ErrorKind::TimedOut, why));
                }
            }
        }
    }

    /// `outcome`, or an error if it has to wait for a connection that is dead.
    fn unless_dead<T>(
        &mut self,
        outcome: Poll<io::Result<T>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<T>> {
        match outcome {
            Poll::Pending => self.poll_dead(cx).map(Err),
            outcome => outcome,
        }
    }
}

/// What is known of a connection since its peer has come again.
struct Doubt {
    look: Pin<Box<Sleep>>,
    /// The attempts that had no answer when the peer came. The line may have been cut off
    /// until then, so they prove nothing without a later one.
    before: u8,
    /// Those at the last look. The answer to the latest had a whole look to come.
    last: u8,
    /// The looks in a row that found nothing without an answer.
    quiet: u8,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Open,
    Alive,
    Dead,
}

impl Doubt {
    fn new(before: u8) -> Self {
        Self {
            look: Box::pin(tokio::time::sleep(LOOK)),
            before,
            last: before,
            quiet: 0,
        }
    }

    /// What a look says that finds `now` attempts in a row without an answer.
    fn judge(&mut self, now: u8) -> Verdict {
        let last = std::mem::replace(&mut self.last, now);
        self.quiet = if now == 0 { self.quiet + 1 } else { 0 };
        if now < last || self.quiet == LOST {
            // Only an answer sets the count back, and the peer was asked meanwhile.
            return Verdict::Alive;
        }
        match last >= LOST && last > self.before {
            true => Verdict::Dead,
            false => Verdict::Open,
        }
    }
}

impl Connected for Accepted {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.tcp.connect_info()
    }
}

impl AsyncRead for Accepted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let read = Pin::new(&mut self.tcp).poll_read(cx, buf);
        self.unless_dead(read, cx)
    }
}

impl AsyncWrite for Accepted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.tcp).poll_write(cx, buf);
        self.unless_dead(written, cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs);
        self.unless_dead(written, cx)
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

#[cfg(test)]
#[path = "accepted_tests.rs"]
mod tests;
