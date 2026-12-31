//! HTTP/2 settings of the listeners a process serves, and of its connection to
//! the control plane.

use std::time::Duration;

#[cfg(feature = "net")]
use tonic::transport::{Endpoint, Server};

#[cfg(feature = "net")]
mod channel;
#[cfg(feature = "net")]
mod tcp;
#[cfg(feature = "net")]
mod watch;
#[cfg(feature = "net")]
pub use channel::Channel;
#[cfg(feature = "net")]
pub use tcp::OnlyConnection;

/// Why a request failed of which its peer has taken nothing.
#[cfg(feature = "net")]
#[derive(Debug)]
struct NeverTaken(Box<dyn std::error::Error + Send + Sync>);

#[cfg(feature = "net")]
impl std::fmt::Display for NeverTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(feature = "net")]
impl std::error::Error for NeverTaken {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

/// Whether the peer has taken nothing of the request that failed with `status`: no
/// connection came up, or the one there was took no more. `false` when that is not known.
#[cfg(feature = "net")]
pub(crate) fn was_never_taken(status: &tonic::Status) -> bool {
    let first = std::error::Error::source(status);
    std::iter::successors(first, |error| error.source()).any(|error| error.is::<NeverTaken>())
}

/// Without a network there is no connection that could break before a call is taken.
#[cfg(not(feature = "net"))]
pub(crate) fn was_never_taken(_status: &tonic::Status) -> bool {
    false
}

/// How a process finds out that the machine at the other end of a connection is
/// gone. A client that closes its connection is noticed at once; one that lost its power or its
/// network says nothing, and its streams would stay open, with everything
/// that waits for them, until the operating system gives the connection up.
///
/// The server pings each connection every `interval` and closes it when a
/// ping is not answered within `timeout`. The client's HTTP/2 stack answers
/// pings by itself, so a client that is alive and reads slowly, or not at
/// all, keeps its connection. For the connections that a process dials itself, see
/// [`watching`]; those between Raft members ping in this way, too ([`calling`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keepalive {
    pub interval: Duration,
    pub timeout: Duration,
}

/// Milliseconds between two pings, unless configured.
pub const DEFAULT_KEEPALIVE_MS: u32 = 10_000;
/// Milliseconds a ping may stay unanswered, unless configured: gRPC's own
/// default for a server.
pub const DEFAULT_KEEPALIVE_TIMEOUT_MS: u32 = 20_000;

impl Keepalive {
    pub fn from_millis(interval: u32, timeout: u32) -> Self {
        Self {
            interval: Duration::from_millis(interval.into()),
            timeout: Duration::from_millis(timeout.into()),
        }
    }
}

impl Default for Keepalive {
    fn default() -> Self {
        Self::from_millis(DEFAULT_KEEPALIVE_MS, DEFAULT_KEEPALIVE_TIMEOUT_MS)
    }
}

/// `endpoint` with the same keepalive. A call whose server is gone fails then, and
/// would wait for its answer for good without it.
#[cfg(feature = "net")]
pub fn calling(endpoint: Endpoint, keepalive: Keepalive) -> Endpoint {
    endpoint
        .connect_timeout(keepalive.timeout)
        .http2_keep_alive_interval(keepalive.interval)
        .keep_alive_timeout(keepalive.timeout)
        .keep_alive_while_idle(true)
}

/// A channel that connects to `endpoint` with its first call, within `limit`, and again
/// after a failure.
///
/// The limit covers the TLS handshake too. `Endpoint::connect_lazy` bounds the TCP
/// connect only, and pings start after the handshake. A peer that accepts and then says
/// nothing would keep every call of the channel waiting for good, although it is back.
/// Each call that waits for such a dial fails with `UNAVAILABLE`, as one that is refused,
/// and a call that is made after that dials again.
#[cfg(feature = "net")]
pub fn dialing(endpoint: Endpoint, limit: Duration) -> Channel {
    Channel::over(endpoint.connect_timeout(limit), tcp::Within::new(limit))
}

/// As [`dialing`], and an open connection that has died without a word is noticed after
/// some seconds and dialed again. Its calls fail with an error then.
///
/// Nothing more than silence tells a dead connection from one that is cut off for a
/// while. A silent one is given up soon if another connection to the same peer gets an
/// answer, and else once a ping has been without one for `limit`. A slow one is not
/// silent, however long a ping has to wait behind a large message on it. What a proxy in
/// between has taken is not seen to arrive, so it is given the time of a very slow line,
/// within `limit`.
#[cfg(feature = "net")]
pub fn watching(endpoint: Endpoint, limit: Duration) -> Channel {
    let connector = watch::connector(&endpoint, limit);
    let endpoint = watch::pinging(endpoint).connect_timeout(limit);
    Channel::over(endpoint, connector)
}

/// As [`watching`], but connected when this returns, or an error.
#[cfg(feature = "net")]
pub async fn watched(
    endpoint: Endpoint,
    limit: Duration,
) -> Result<Channel, tonic::transport::Error> {
    let connector = watch::connector(&endpoint, limit);
    let endpoint = watch::pinging(endpoint).connect_timeout(limit);
    Channel::connected(endpoint, connector).await
}

/// As [`watching`], but with one connection in its life, for a caller that asks a server
/// something that holds until the server ends. The next server at the address is never
/// reached by this channel: once the connection is lost, a call fails with `UNAVAILABLE`,
/// unsent, and [`OnlyConnection::is_over`] says why.
#[cfg(feature = "net")]
pub fn dialing_once(
    endpoint: Endpoint,
    limit: Duration,
) -> (Channel, std::sync::Arc<OnlyConnection>) {
    let only = std::sync::Arc::<OnlyConnection>::default();
    let connector = watch::connector(&endpoint, limit).once(only.clone());
    let endpoint = watch::pinging(endpoint).connect_timeout(limit);
    (Channel::over(endpoint, connector), only)
}

/// As [`dialing`], but connected when this returns, or an error.
#[cfg(feature = "net")]
pub async fn dialed(
    endpoint: Endpoint,
    limit: Duration,
) -> Result<Channel, tonic::transport::Error> {
    let endpoint = endpoint.connect_timeout(limit);
    Channel::connected(endpoint, tcp::Within::new(limit)).await
}

/// `call`, failed once it has waited `keepalive.timeout` for its answer: for a
/// call that a live server answers at once, such as `Health`. Over a connection
/// that is up, a process that is stopped answers neither the call nor, in its
/// own place, a ping; this limit does not take the ping's word for it.
#[cfg(feature = "net")]
pub async fn within<T, E: std::fmt::Display>(
    keepalive: Keepalive,
    what: &str,
    call: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, String> {
    match tokio::time::timeout(keepalive.timeout, call).await {
        Ok(answer) => answer.map_err(|error| format!("{what}: {error}")),
        Err(_) => Err(format!(
            "{what}: no answer within {} ms",
            keepalive.timeout.as_millis()
        )),
    }
}

/// `server` with the process's flow-control windows and keepalive.
#[cfg(feature = "net")]
pub fn serving(server: Server, keepalive: Keepalive) -> Server {
    server
        .initial_stream_window_size(crate::H2_STREAM_WINDOW)
        .initial_connection_window_size(crate::H2_CONN_WINDOW)
        .http2_keepalive_interval(Some(keepalive.interval))
        .http2_keepalive_timeout(Some(keepalive.timeout))
}
