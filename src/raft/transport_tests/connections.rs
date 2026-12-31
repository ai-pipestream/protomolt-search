//! The connections of a node to a peer, seen by a proxy in front of that one.

use super::*;
use crate::http2::Keepalive;
use crate::raft::transport::{Isolation, Pings, TonicNetworkFactory};
use crate::raft::ControlRaft;
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{InstallSnapshotRequest, VoteRequest};
use openraft::{BasicNode, SnapshotMeta, Vote};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::{TcpListener, TcpStream};

struct Proxy {
    addr: SocketAddr,
    connections: Arc<AtomicUsize>,
    /// The connections up to this one stay open, and nothing passes them.
    silent: tokio::sync::watch::Sender<usize>,
    accepts: tokio::task::JoinHandle<()>,
}

impl Proxy {
    async fn before(peer: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let (silent, hears) = tokio::sync::watch::channel(0);
        let count = Arc::clone(&connections);
        let accepts = tokio::spawn(async move {
            // They end with this task, and with them what a silent one keeps open.
            let mut passes_on = tokio::task::JoinSet::new();
            loop {
                let (mut from, _) = listener.accept().await.unwrap();
                let number = count.fetch_add(1, Ordering::SeqCst) + 1;
                let mut hears = hears.clone();
                passes_on.spawn(async move {
                    let mut to = TcpStream::connect(peer).await.unwrap();
                    let is_silent = async {
                        let _ = hears.wait_for(|silent| *silent >= number).await;
                    };
                    let has_ended = tokio::select! {
                        biased;
                        () = is_silent => false,
                        _ = tokio::io::copy_bidirectional(&mut from, &mut to) => true,
                    };
                    if !has_ended {
                        std::future::pending::<()>().await;
                    }
                });
            }
        });
        Self {
            addr,
            connections,
            silent,
            accepts,
        }
    }

    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

/// The networks of node 1, as the library asks for them.
fn networks(cluster: &Cluster, pings: Pings) -> TonicNetworkFactory {
    TonicNetworkFactory::new(
        1,
        Arc::clone(&cluster.directory),
        client_tls("node-1"),
        transport(1, &cluster.directory).limits,
        pings,
        Isolation::default(),
        cluster_config().timing_agreement(),
    )
}

fn same_pings(on_both: Keepalive) -> Pings {
    Pings {
        for_calls: on_both,
        for_snapshots: on_both,
    }
}

/// Those of a member that notices a silent peer within some 0.2 s, and lets a chunk of a
/// snapshot take as long as `chunk_ms`.
fn short_for_calls(chunk_ms: u64) -> Pings {
    let config = HostConfig {
        election_timeout_min_ms: 50,
        election_timeout_max_ms: 100,
        install_snapshot_timeout_ms: chunk_ms,
        ..cluster_config()
    };
    config.peer_pings()
}

/// A chunk of a snapshot of a term that is over, so node 2 answers with its own vote.
fn old_chunk(bytes: usize) -> InstallSnapshotRequest<ControlRaft> {
    InstallSnapshotRequest {
        vote: Vote::new_committed(0, 1),
        meta: SnapshotMeta {
            snapshot_id: format!("0-{bytes}-{:064}", 0),
            ..Default::default()
        },
        offset: 0,
        data: vec![0; bytes],
        done: false,
    }
}

/// Node 2 refuses a vote for a term that is over, and that is an answer.
async fn ask(networks: &mut TonicNetworkFactory, at: SocketAddr, limit: Duration) -> bool {
    let peer = BasicNode {
        addr: at.to_string(),
    };
    let mut network = networks.new_client(2, &peer).await;
    let vote = VoteRequest::new(Vote::new(0, 1), None);
    // The library stops waiting by itself, too.
    let answer = tokio::time::timeout(limit, network.vote(vote, RPCOption::new(limit)));
    let answer = answer.await.map_err(|_| ());
    answer.is_ok_and(|answer| answer.is_ok_and(|answer| !answer.vote_granted))
}

/// Each read barrier asks over a network of its own. If each of those connected, a
/// busy machine would have to do a TLS handshake with every voter for each admission,
/// within one heartbeat.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn short_calls_to_a_peer_share_one_connection() {
    let cluster = three_voters("one-connection").await;
    let peer = cluster.host(2).listen_addr().unwrap();
    let proxy = Proxy::before(peer).await;
    let mut networks = networks(&cluster, same_pings(Keepalive::default()));
    for _ in 0..5 {
        assert!(ask(&mut networks, proxy.addr, Duration::from_secs(10)).await);
    }
    assert_eq!(proxy.connections(), 1);
    // The peer is at another address now.
    let moved = Proxy::before(peer).await;
    assert!(ask(&mut networks, moved.addr, Duration::from_secs(10)).await);
    assert_eq!((proxy.connections(), moved.connections()), (1, 1));
    proxy.accepts.abort();
    moved.accepts.abort();
    cluster.shutdown().await;
}

/// Heartbeats must not wait behind the chunks of a snapshot, so those have a connection
/// of their own, one for all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_does_not_go_over_the_connection_of_the_short_calls() {
    let cluster = three_voters("snapshot-connection").await;
    let proxy = Proxy::before(cluster.host(2).listen_addr().unwrap()).await;
    let mut networks = networks(&cluster, same_pings(Keepalive::default()));
    let limit = Duration::from_secs(10);
    let peer = BasicNode {
        addr: proxy.addr.to_string(),
    };
    let mut network = networks.new_client(2, &peer).await;
    for connections in [1, 2, 2] {
        assert!(ask(&mut networks, proxy.addr, limit).await);
        assert_eq!(proxy.connections(), connections);
        let answer = network.install_snapshot(old_chunk(16), RPCOption::new(limit));
        let answer = answer.await;
        assert!(answer.unwrap().vote > Vote::new_committed(0, 1));
    }
    proxy.accepts.abort();
    cluster.shutdown().await;
}

/// A line for one connection. It brings the peer this many bytes in a second, and the
/// answers at once.
async fn slow_line(peer: SocketAddr, rate: usize) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let passes_on = tokio::spawn(async move {
        let (from, _) = listener.accept().await.unwrap();
        let to = TcpStream::connect(peer).await.unwrap();
        let (mut asks, mut hears) = from.into_split();
        let (mut answers, mut takes) = to.into_split();
        let there = async {
            let mut part = vec![0; rate / 50];
            while let Ok(read @ 1..) = asks.read(&mut part).await {
                takes.write_all(&part[..read]).await.unwrap();
                tokio::time::sleep(Duration::from_secs(1) * read as u32 / rate as u32).await;
            }
        };
        let _ = tokio::join!(there, tokio::io::copy(&mut answers, &mut hears));
    });
    (addr, passes_on)
}

/// A ping waits behind the chunk that is on its way. On a slow line that is long after
/// a peer that answers no short call would be given up. The connection has to last until
/// the chunk itself takes too long, or each try would begin it anew and none would end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_line_brings_a_whole_chunk_over() {
    let cluster = three_voters("slow-line").await;
    let peer = cluster.host(2).listen_addr().unwrap();
    // It takes about two seconds.
    let (at, line) = slow_line(peer, 200_000).await;
    let mut networks = networks(&cluster, short_for_calls(60_000));
    let peer = BasicNode {
        addr: at.to_string(),
    };
    let mut network = networks.new_client(2, &peer).await;
    let option = RPCOption::new(Duration::from_secs(60));
    let answer = network.install_snapshot(old_chunk(400_000), option).await;
    assert!(answer.unwrap().vote > Vote::new_committed(0, 1));
    line.abort();
    cluster.shutdown().await;
}

/// The peer takes the connection and says nothing, not even its part of the TLS
/// handshake: its process hangs, or the machine dies right then. No ping finds that out,
/// because there is no HTTP/2 connection yet. Once the peer is back, it is reached. That
/// is so for the first connection, and for the one that replaces a dead one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_hangs_in_the_handshake_is_reached_again() {
    let cluster = three_voters("dead-handshake").await;
    let proxy = Proxy::before(cluster.host(2).listen_addr().unwrap()).await;
    let mut networks = networks(&cluster, same_pings(Keepalive::from_millis(50, 50)));
    for _ in 0..2 {
        let silent = proxy.connections() + 1;
        proxy.silent.send_replace(silent);
        assert!(!ask(&mut networks, proxy.addr, Duration::from_millis(100)).await);
        let again =
            async { while !ask(&mut networks, proxy.addr, Duration::from_millis(500)).await {} };
        let again = tokio::time::timeout(Duration::from_secs(60), again).await;
        again.expect("every call waits behind the handshake that nobody answers");
        assert!(proxy.connections() > silent);
    }
    proxy.accepts.abort();
    cluster.shutdown().await;
}

/// Nothing comes back on the shared connection, and nobody closes it. The node finds
/// that out and connects again, or the peer would stay lost although it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_connection_to_a_peer_is_replaced() {
    let cluster = three_voters("dead-connection").await;
    let proxy = Proxy::before(cluster.host(2).listen_addr().unwrap()).await;
    // The time that a chunk may take is far more than this test waits.
    let mut networks = networks(&cluster, short_for_calls(600_000));
    assert!(ask(&mut networks, proxy.addr, Duration::from_secs(10)).await);
    proxy.silent.send_replace(1);
    let again =
        async { while !ask(&mut networks, proxy.addr, Duration::from_millis(500)).await {} };
    let again = tokio::time::timeout(Duration::from_secs(60), again).await;
    again.expect("the node goes on asking over the dead connection");
    assert!(proxy.connections() > 1);
    proxy.accepts.abort();
    cluster.shutdown().await;
}

/// The same for the connection of the snapshots. The leader sends the next chunk over
/// it again and again, and the member would never get the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_connection_for_snapshots_is_replaced() {
    let cluster = three_voters("dead-snapshot-connection").await;
    let proxy = Proxy::before(cluster.host(2).listen_addr().unwrap()).await;
    let mut networks = networks(&cluster, same_pings(Keepalive::from_millis(50, 50)));
    let peer = BasicNode {
        addr: proxy.addr.to_string(),
    };
    let mut network = networks.new_client(2, &peer).await;
    let mut arrives = async |limit| {
        let sent = network.install_snapshot(old_chunk(16), RPCOption::new(limit));
        let sent = tokio::time::timeout(limit, sent).await;
        sent.is_ok_and(|answer| answer.is_ok())
    };
    assert!(arrives(Duration::from_secs(10)).await);
    proxy.silent.send_replace(1);
    let again = async { while !arrives(Duration::from_millis(500)).await {} };
    let again = tokio::time::timeout(Duration::from_secs(60), again).await;
    again.expect("the node goes on sending over the dead connection");
    assert!(proxy.connections() > 1);
    proxy.accepts.abort();
    cluster.shutdown().await;
}
