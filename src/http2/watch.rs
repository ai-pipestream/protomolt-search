//! Finds out that an open connection is dead though nobody said so: the machine at the
//! other end lost its power, or something in between forgot the connection.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::{Instant, Sleep};
use tonic::transport::Endpoint;

use super::tcp::Within;

/// How often a connection is looked at.
const LOOK: Duration = Duration::from_secs(1);
/// A connection that brings nothing for so long is pinged, so a live one is never silent
/// for much longer.
const PING: Duration = Duration::from_secs(2);
/// After so long without a word, the peer is asked over another connection.
const SUSPICIOUS: Duration = Duration::from_secs(4);
/// hyper gives a connection up when a ping has no answer. Behind a large message on a slow
/// line that takes as long as it takes, so the watch decides instead.
const NEVER: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// The bytes a second of the slowest line that is not taken for a dead one. A tunnel or a
/// proxy can take megabytes at once and pass them on at that pace, and a ping waits behind
/// them.
const SLOWEST: u64 = 32 << 10;

/// `endpoint` with the pings that a [`Watch`] relies on.
pub(super) fn pinging(endpoint: Endpoint) -> Endpoint {
    endpoint
        .http2_keep_alive_interval(PING)
        .keep_alive_timeout(NEVER)
        .keep_alive_while_idle(true)
}

/// Makes the connections to `endpoint`, and watches them.
pub(super) fn connector(endpoint: &Endpoint, limit: Duration) -> Within {
    let peer = endpoint.clone().connect_timeout(limit);
    Within::new(limit).watched(Watch { peer, limit })
}

/// What a connection is watched with.
#[derive(Clone)]
pub(super) struct Watch {
    peer: Endpoint,
    /// How long a ping may stay without an answer.
    limit: Duration,
}

impl Watch {
    pub(super) fn begin(self) -> Watching {
        Watching {
            watch: self,
            look: Box::pin(tokio::time::sleep(LOOK)),
            read: 0,
            written: 0,
            came: 0,
            confirmed: 0,
            sent: 0,
            on_its_way: 0,
            silent: Duration::ZERO,
            asked: None,
            dead_at: None,
        }
    }

    /// Whether the peer says something on a new connection.
    async fn answers_another(self) -> bool {
        let heard = Arc::new(Notify::new());
        let connector = Within::new(self.limit).telling(Arc::clone(&heard));
        let answered = async {
            // The word can follow the connect, so the connection stays open until then.
            let connected = self.peer.connect_with_connector(connector).await;
            if connected.is_ok() {
                heard.notified().await;
            }
            connected.is_ok()
        };
        let answered = tokio::time::timeout(self.limit, answered).await;
        answered.unwrap_or(false)
    }
}

/// A connection under a [`Watch`].
pub(super) struct Watching {
    watch: Watch,
    look: Pin<Box<Sleep>>,
    /// The bytes that were read from the connection, and written to it.
    pub(super) read: u64,
    pub(super) written: u64,
    /// The bytes that had come, those that the other end had confirmed, and all that were
    /// sent, at the last look.
    came: u64,
    confirmed: u64,
    sent: u64,
    /// What would still be on its way over the slowest line. No more than the peer's window
    /// can be.
    on_its_way: u64,
    /// Counted in looks, not by the clock: a machine that stood still itself has not heard
    /// a silence.
    silent: Duration,
    asked: Option<Pin<Box<dyn Future<Output = bool> + Send>>>,
    /// The peer has answered another connection, and this one is dead if it is silent for
    /// so long.
    dead_at: Option<Duration>,
}

impl Watching {
    /// Ready once the connection is dead.
    pub(super) fn poll_dead(&mut self, tcp: &TcpStream, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            if let Some(Poll::Ready(answered)) = self.asked.as_mut().map(|it| it.as_mut().poll(cx))
            {
                self.asked = None;
                self.dead_at = answered
                    .then(|| self.at_the_next_attempt() + self.behind_a_proxy(is_unanswered(tcp)));
            }
            std::task::ready!(self.look.as_mut().poll(cx));
            self.look.as_mut().reset(Instant::now() + LOOK);
            if self.has_moved(tcp) {
                continue;
            }
            self.silent += LOOK;
            let limit = PING + self.watch.limit;
            if self.silent >= self.dead_at.map_or(limit, |dead_at| dead_at.min(limit)) {
                return Poll::Ready(());
            }
            let is_told = self.asked.is_some() || self.dead_at.is_some();
            if self.silent >= SUSPICIOUS && !is_told {
                self.asked = Some(Box::pin(self.watch.clone().answers_another()));
            }
        }
    }

    /// When a ping that was lost has been sent again. The peer is there, but the line may
    /// have been cut off until now. TCP doubles its wait with each attempt, so the next one
    /// comes before the ping has been on its way for twice as long as now.
    fn at_the_next_attempt(&self) -> Duration {
        self.silent + self.silent.saturating_sub(PING) + LOOK
    }

    /// How long a proxy may still need for what it has taken. Nothing if there is none: then
    /// the ping, or a part of what is before it, has been sent and `is_unanswered`.
    fn behind_a_proxy(&self, is_unanswered: bool) -> Duration {
        match is_unanswered {
            true => Duration::ZERO,
            false => Duration::from_secs(self.on_its_way / SLOWEST),
        }
    }

    /// Whether the connection has shown that it is alive since the last look: a byte has
    /// come, or some of what waited then has arrived and the rest still waits, with a ping
    /// behind it. Once all of it has arrived the peer can answer. That it arrived proves
    /// nothing, because something in between can confirm it and pass nothing on.
    fn has_moved(&mut self, tcp: &TcpStream) -> bool {
        let (unread, unconfirmed) = queued(tcp);
        let came = self.read + unread;
        let confirmed = self.written.saturating_sub(unconfirmed);
        let still_waits = confirmed < self.sent;
        let has_moved = came != self.came || (still_waits && confirmed != self.confirmed);
        let new = self.written - self.sent;
        self.on_its_way = self.on_its_way.saturating_sub(SLOWEST) + new;
        self.on_its_way = self.on_its_way.min(crate::H2_CONN_WINDOW.into());
        self.came = came;
        self.confirmed = confirmed;
        self.sent = self.written;
        if has_moved {
            self.silent = Duration::ZERO;
            self.asked = None;
            self.dead_at = None;
        }
        has_moved
    }
}

/// The bytes that `tcp` has for us and nobody has read, and those that its peer has not
/// confirmed.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn queued(tcp: &TcpStream) -> (u64, u64) {
    use std::os::fd::AsRawFd;

    let of = |request| {
        let mut bytes: libc::c_int = 0;
        // SAFETY: both requests write one int to where the pointer leads, and the stream
        // keeps its descriptor open.
        match unsafe { libc::ioctl(tcp.as_raw_fd(), request, &mut bytes) } {
            0 => u64::try_from(bytes).unwrap_or(0),
            _ => 0,
        }
    };
    (of(libc::FIONREAD), of(libc::TIOCOUTQ))
}

/// Whether the other end of `tcp` has not confirmed what was sent to it, or not said whether
/// it has room again when it was asked. One that is there does both at once, also when it
/// takes nothing for a while.
#[cfg(target_os = "linux")]
fn is_unanswered(tcp: &TcpStream) -> bool {
    use std::os::fd::AsRawFd;

    let mut info = std::mem::MaybeUninit::<libc::tcp_info>::zeroed();
    let size = std::mem::size_of::<libc::tcp_info>();
    let mut size = libc::socklen_t::try_from(size).expect("a small structure");
    let (level, option) = (libc::IPPROTO_TCP, libc::TCP_INFO);
    let to = info.as_mut_ptr().cast();
    // SAFETY: the kernel writes at most `size` bytes to where `to` leads, and the stream
    // keeps its descriptor open. The structure holds integers only, so what is left at zero
    // is valid.
    let info = unsafe {
        libc::getsockopt(tcp.as_raw_fd(), level, option, to, &mut size);
        info.assume_init()
    };
    info.tcpi_unacked > 0 || info.tcpi_probes > 0
}

/// Elsewhere nobody knows, and a proxy gets its time.
#[cfg(not(target_os = "linux"))]
fn is_unanswered(_tcp: &TcpStream) -> bool {
    false
}

/// Elsewhere only what comes counts, once it is read.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn queued(_tcp: &TcpStream) -> (u64, u64) {
    (0, 0)
}

#[cfg(test)]
#[path = "watch_tests.rs"]
mod tests;
