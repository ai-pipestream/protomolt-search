//! Listener ports for the placed shards of a test's node.
//!
//! A placed shard keeps its port over a restart of its node. While the node is
//! down, the port is free, and if the system chose it, the system can choose it
//! again: for the next test that asks for any free port or that connects
//! somewhere. The shard then doesn't open. So a node of a test gets a run of
//! ports that the system never chooses and that no other test gets.

use std::net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket};
use std::sync::Mutex;

use crate::listener::end_listening;

/// Where the first run begins.
const FIRST: u16 = 10_240;

/// The ports of a run. The first one is its guard.
const RUN: u16 = 16;

/// The guards of the runs that this process has. Each listens until the process
/// ends, which is how another test process sees that the run is taken.
static GUARDS: Mutex<Vec<TcpListener>> = Mutex::new(Vec::new());

/// The `replica_listen` address for a node of a test: the first of 15 loopback
/// ports that are free now and that no other caller gets, in this process or in
/// another one, before this process ends.
///
/// # Panics
///
/// If no such run is left.
pub fn replica_listen() -> SocketAddr {
    let mut guards = GUARDS.lock().expect("replica port guards");
    let from = guards.last().map_or(FIRST, |last| port_of(last) + RUN);
    let end = first_port_the_system_chooses();
    let mut runs = (from..end.saturating_sub(RUN)).step_by(usize::from(RUN));
    let guard = runs
        .find_map(free_run)
        .unwrap_or_else(|| panic!("no run of {RUN} free ports from {from} up to {end}"));
    let first = port_of(&guard) + 1;
    guards.push(guard);
    (Ipv4Addr::LOCALHOST, first).into()
}

/// The guard of the run that begins at `first`, if all of its ports are free.
/// Whoever has the guard is the only one to look at the others. Each of these listeners
/// is ended by name: a child process that starts meanwhile can have a copy of the
/// socket, and the shard that opens there next would find the port taken.
fn free_run(first: u16) -> Option<TcpListener> {
    let guard = TcpListener::bind((Ipv4Addr::LOCALHOST, first)).ok()?;
    let is_free = |port: u16| {
        TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok_and(|it| {
            end_listening(&it);
            true
        }) && UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
    };
    (first + 1..first + RUN).all(is_free).then_some(guard)
}

fn port_of(listener: &TcpListener) -> u16 {
    listener.local_addr().expect("a bound address").port()
}

/// The lowest port that the system gives to whoever asks for any free one, and
/// to outgoing connections.
fn first_port_the_system_chooses() -> u16 {
    // Without this file the system is not Linux, and the others begin at 49,152.
    let Ok(range) = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range") else {
        return 49_152;
    };
    let first = range.split_whitespace().next().map(str::parse);
    first.expect("a range of ports").expect("a port")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The ports of the run that `replica_listen` returned the address of.
    fn run_of(listen: SocketAddr) -> std::ops::Range<u16> {
        listen.port()..listen.port() + RUN - 1
    }

    #[test]
    fn the_system_gives_no_port_of_a_run_to_anybody() {
        let run = run_of(replica_listen());
        assert!(run.end <= first_port_the_system_chooses());
        for _ in 0..1_000 {
            let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            assert!(!run.contains(&port_of(&other)));
        }
    }

    #[test]
    fn no_two_callers_get_the_same_port() {
        let calls = (0..8).map(|_| std::thread::spawn(replica_listen));
        let calls: Vec<_> = calls.collect();
        let mut firsts: Vec<u16> = calls
            .into_iter()
            .map(|call| call.join().unwrap().port())
            .collect();
        firsts.sort();
        assert!(firsts.windows(2).all(|two| two[1] - two[0] >= RUN));
    }

    /// Another process sees that a run is taken, also while none of its other
    /// ports is in use.
    #[test]
    fn the_guard_alone_keeps_a_run() {
        let run = run_of(replica_listen());
        let mut others = run.clone();
        assert!(others.all(|port| TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()));
        assert!(free_run(run.start - 1).is_none());
    }
}
