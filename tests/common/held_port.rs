//! A loopback port that belongs to one test until the test is done with it.
//!
//! A test that needs an address nobody answers, or a port for a process it
//! starts, must not bind port 0, note the number and drop the socket. The
//! kernel then hands the same number to the next program that asks for any
//! free port, one time in about 7,000 on a default Linux, and the test talks
//! to a server of another test.

use std::net::SocketAddr;

use tokio::net::TcpSocket;

/// A port held by a socket that is bound and never listens. The kernel gives
/// the port to nobody who asks for a free one, and refuses every connection
/// to it.
///
/// The socket carries `SO_REUSEADDR`, as every listener of std and tokio does
/// on Unix. That lets a server started for this test bind the port by its
/// number while it is held (Linux allows it as long as neither of the two
/// sockets listens yet). Connections are refused before that server listens
/// and again after it is gone.
pub struct HeldPort {
    _socket: TcpSocket,
    /// The loopback address held.
    pub addr: SocketAddr,
}

/// Hold a free loopback port until the value drops.
pub fn hold() -> HeldPort {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    HeldPort {
        addr: socket.local_addr().unwrap(),
        _socket: socket,
    }
}
