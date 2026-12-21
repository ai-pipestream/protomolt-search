//! The listener ports placed shards take under a fixed base port.

use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};

use crate::node::{NodeConfig, NodeServiceImpl};

use super::{NodeAgent, NodeAgentConfig, PlacedShard, ServedShard};

/// A port below the ephemeral range that is free with the two above it,
/// for TCP and for UDP. Every call searches a window of its own, so tests
/// running side by side do not pick the same ports.
fn free_port_run() -> u16 {
    static WINDOW: AtomicU16 = AtomicU16::new(0);
    let window = WINDOW.fetch_add(1, Ordering::Relaxed);
    let start = 20_000 + (std::process::id() % 8_000) as u16 + window * 64;
    let free = |port: u16| tcp_free(port) && udp_free(port);
    (start..start + 64)
        .step_by(3)
        .find(|base| (*base..*base + 3).all(free))
        .expect("three free consecutive ports")
}

fn tcp_free(port: u16) -> bool {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
}

fn udp_free(port: u16) -> bool {
    UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
}

/// Wait for something another task does, such as a spawned bind.
async fn eventually(what: &str, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("node-agent-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn agent(data_dir: &Path, base: u16, configured: Vec<ServedShard>) -> NodeAgent {
    let config = NodeAgentConfig {
        node_id: "a".to_string(),
        control_addr: "http://127.0.0.1:1".to_string(),
        collection: String::new(),
        failure_domain: "rack-a".to_string(),
        data_dir: data_dir.to_path_buf(),
        node_addr: "http://127.0.0.1:1".to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: (Ipv4Addr::LOCALHOST, base).into(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: NodeConfig::default(),
        phrase_index: None,
        tls: None,
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
    };
    NodeAgent::new(config, configured)
}

/// Place a new shard and return the port its listener bound.
async fn place(agent: &NodeAgent, shard_id: &str) -> Result<u16, String> {
    let placed = PlacedShard {
        shard_id: shard_id.to_string(),
        ..Default::default()
    };
    let addr = agent.serve_placed(placed).await?;
    let port = super::placed::listener_port(&addr).expect("a placed address ends in its port");
    assert_eq!(addr, format!("http://127.0.0.1:{port}"));
    assert_eq!(agent.placed(shard_id).map(|placed| placed.port), Some(port));
    Ok(port)
}

#[tokio::test]
async fn a_dropped_shards_port_is_taken_by_the_next_placement() {
    let dir = data_dir("dropped-port");
    let base = free_port_run();
    let agent = agent(&dir, base, Vec::new());
    assert_eq!(place(&agent, "r0").await, Ok(base));
    assert_eq!(place(&agent, "r1").await, Ok(base + 1));
    assert_eq!(agent.drop_placed("r0").await, Ok(Some(dir.join("r0"))));
    // One placed shard is left, on base + 1; base is the lowest free port.
    assert_eq!(place(&agent, "r2").await, Ok(base));
    assert_eq!(place(&agent, "r3").await, Ok(base + 2));
    assert_eq!(agent.drop_placed("r1").await, Ok(Some(dir.join("r1"))));
    assert_eq!(place(&agent, "r4").await, Ok(base + 1));
    assert_eq!(agent.drop_placed("r1").await, Ok(None));
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_configured_shards_port_is_not_given_to_a_placed_shard() {
    let dir = data_dir("configured-port");
    let base = free_port_run();
    let node = NodeServiceImpl::new(None, NodeConfig::default());
    let configured = ServedShard::configured("s0", node, format!("127.0.0.1:{}", base + 1), None);
    let agent = agent(&dir, base, vec![configured]);
    assert_eq!(place(&agent, "r0").await, Ok(base));
    assert_eq!(place(&agent, "r1").await, Ok(base + 2));
    let refusal = agent.drop_placed("s0").await.unwrap_err();
    assert!(refusal.contains("configured statically"), "{refusal}");
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_dropped_shards_signal_socket_closes_with_its_listener() {
    let dir = data_dir("dropped-signal-socket");
    let base = free_port_run();
    let agent = agent(&dir, base, Vec::new());
    assert_eq!(place(&agent, "r0").await, Ok(base));
    eventually("r0's signal lane is bound", || !udp_free(base)).await;
    assert_eq!(agent.drop_placed("r0").await, Ok(Some(dir.join("r0"))));
    assert!(
        udp_free(base) && tcp_free(base),
        "the dropped shard holds neither socket of its port"
    );
    // The next shard on that port gets the signal lane, not the leftovers
    // of the shard before it.
    assert_eq!(place(&agent, "r1").await, Ok(base));
    eventually("r1's signal lane is bound", || !udp_free(base)).await;
    agent.stop();
    eventually("the stopped agent's sockets close", || {
        udp_free(base) && tcp_free(base)
    })
    .await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_port_held_outside_this_agent_is_passed_over() {
    let dir = data_dir("foreign-port");
    let base = free_port_run();
    // Another collection's agent on this node, or another process.
    let foreign = TcpListener::bind((Ipv4Addr::LOCALHOST, base + 1)).unwrap();
    let agent = agent(&dir, base, Vec::new());
    assert_eq!(place(&agent, "r0").await, Ok(base));
    assert_eq!(place(&agent, "r1").await, Ok(base + 2));
    drop(foreign);
    assert_eq!(place(&agent, "r2").await, Ok(base + 1));
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_restart_keeps_each_shards_port_and_places_around_them() {
    let dir = data_dir("restart-ports");
    let base = free_port_run();
    let before = agent(&dir, base, Vec::new());
    assert_eq!(place(&before, "r0").await, Ok(base));
    assert_eq!(place(&before, "r1").await, Ok(base + 1));
    assert_eq!(before.drop_placed("r0").await, Ok(Some(dir.join("r0"))));
    assert_eq!(place(&before, "r2").await, Ok(base));
    before.stop();
    eventually("the stopped agent's listeners close", || {
        tcp_free(base) && tcp_free(base + 1)
    })
    .await;

    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r1", "r2"]);
    let port = |shard_id: &str| after.placed(shard_id).map(|placed| placed.port);
    assert_eq!((port("r1"), port("r2")), (Some(base + 1), Some(base)));
    assert_eq!(place(&after, "r3").await, Ok(base + 2));
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
