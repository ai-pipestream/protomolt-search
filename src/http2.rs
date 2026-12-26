//! HTTP/2 settings of the listeners a process serves.

use std::time::Duration;

#[cfg(feature = "net")]
use tonic::transport::Server;

/// How a listener finds out that a client's machine is gone. A client that
/// closes its connection is noticed at once; one that lost its power or its
/// network says nothing, and its streams would stay open, with everything
/// that waits for them, until the operating system gives the connection up.
///
/// The server pings each connection every `interval` and closes it when a
/// ping is not answered within `timeout`. The client's HTTP/2 stack answers
/// pings by itself, so a client that is alive and reads slowly, or not at
/// all, keeps its connection.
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

/// `server` with the process's flow-control windows and keepalive.
#[cfg(feature = "net")]
pub fn serving(server: Server, keepalive: Keepalive) -> Server {
    server
        .initial_stream_window_size(crate::H2_STREAM_WINDOW)
        .initial_connection_window_size(crate::H2_CONN_WINDOW)
        .http2_keepalive_interval(Some(keepalive.interval))
        .http2_keepalive_timeout(Some(keepalive.timeout))
}
