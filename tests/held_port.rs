//! `tests/common/held_port.rs` keeps a port for one test: nobody who asks
//! for a free port gets it, a connection to it is refused, and a server that
//! binds it by its number still can.

#[path = "common/held_port.rs"]
mod held_port;

use std::io::ErrorKind;
use std::net::{SocketAddr, TcpListener, TcpStream};

fn refused(addr: SocketAddr) -> bool {
    TcpStream::connect(addr).is_err_and(|error| error.kind() == ErrorKind::ConnectionRefused)
}

/// Linux picks the port of such a listener from about 7,000. So 60,000 of
/// them would find a port that was only noted and let go, in all but one run
/// of 5,000.
#[test]
fn a_held_port_goes_to_nobody_who_asks_for_a_free_one() {
    let held = held_port::hold();
    for _ in 0..60_000 {
        let other = TcpListener::bind("127.0.0.1:0").unwrap();
        assert_ne!(other.local_addr().unwrap(), held.addr);
    }
    assert!(refused(held.addr));
}

/// As a test does that starts a server, stops it and starts it again.
#[test]
fn a_server_binds_a_held_port_by_its_number() {
    let held = held_port::hold();
    for round in 0..2 {
        assert!(refused(held.addr), "round {round}: refused before it");
        let server = TcpListener::bind(held.addr).unwrap();
        TcpStream::connect(held.addr).unwrap();
        drop(server);
    }
    assert!(refused(held.addr), "refused after the last one");
}
