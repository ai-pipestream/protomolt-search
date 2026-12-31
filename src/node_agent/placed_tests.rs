//! The listener ports placed shards take under a fixed base port.

use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::path::{Path, PathBuf};

use crate::node::{NodeConfig, NodeServiceImpl};

use super::{NodeAgent, NodeAgentConfig, PlacedShard, ServedShard};

#[cfg(unix)]
#[path = "../../tests/common/file_modes.rs"]
mod file_modes;

/// The first of 15 ports that only the calling test has.
pub(super) fn free_port_run() -> u16 {
    crate::harness::replica_listen().port()
}

pub(super) fn tcp_free(port: u16) -> bool {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port));
    listener.is_ok_and(|it| {
        crate::listener::end_listening(&it);
        true
    })
}

fn udp_free(port: u16) -> bool {
    drop(crate::test_support::lock_handoff());
    UdpSocket::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
}

/// Wait for something another task does, such as a spawned bind.
pub(super) async fn eventually(what: &str, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

pub(super) fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("node-agent-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub(super) fn agent(data_dir: &Path, base: u16, configured: Vec<ServedShard>) -> NodeAgent {
    agent_with(data_dir, base, configured, NodeConfig::default())
}

/// [`agent`], placing shards from `template`.
pub(super) fn agent_with(
    data_dir: &Path,
    base: u16,
    configured: Vec<ServedShard>,
    template: NodeConfig,
) -> NodeAgent {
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
        template,
        phrase_index: None,
        tls: None,
        max_message_bytes: crate::MAX_MESSAGE_BYTES,
        keepalive: Default::default(),
    };
    let agent = NodeAgent::new(config, configured);
    agent.inner.grants.stand_still();
    agent
}

/// Place a new shard and return the port its listener bound.
pub(super) async fn place(agent: &NodeAgent, shard_id: &str) -> Result<u16, String> {
    let placed = PlacedShard {
        shard_id: shard_id.to_string(),
        leads: true,
        open: true,
        ..Default::default()
    };
    let addr = agent.serve_placed(placed).await?;
    let port = super::ports::listener_port(&addr).expect("a placed address ends in its port");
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
    assert_eq!(
        agent.drop_placed("r0").await,
        Ok(Some(agent.shard_dir("r0").unwrap()))
    );
    // One placed shard is left, on base + 1; base is the lowest free port.
    assert_eq!(place(&agent, "r2").await, Ok(base));
    assert_eq!(place(&agent, "r3").await, Ok(base + 2));
    assert_eq!(
        agent.drop_placed("r1").await,
        Ok(Some(agent.shard_dir("r1").unwrap()))
    );
    assert_eq!(place(&agent, "r4").await, Ok(base + 1));
    assert_eq!(agent.drop_placed("r1").await, Ok(None));
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a fixed port the system chooses one, and the record keeps it.
#[tokio::test]
async fn a_port_that_the_system_chose_is_in_the_record() {
    let dir = data_dir("any-port");
    let agent = agent(&dir, 0, Vec::new());
    let port = place(&agent, "r0").await.unwrap();
    let record = PlacedShard::load(&agent.shard_dir("r0").unwrap());
    assert_eq!(record.unwrap().map(|placed| placed.port), Some(port));
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// The next start serves every directory with a shard's record in it, however
/// little of the shard is left.
#[cfg(unix)]
#[tokio::test]
async fn a_removal_that_stops_half_way_leaves_nothing_to_serve() {
    use std::os::unix::fs::PermissionsExt;
    let _modes = file_modes::FileModesCount::begin();
    let dir = data_dir("half-removed");
    let agent = agent(&dir, 0, Vec::new());
    place(&agent, "r0").await.unwrap();
    let place = agent.shard_dir("r0").unwrap();
    let locked = place.join("locked");
    std::fs::create_dir(&locked).unwrap();
    std::fs::write(locked.join("file"), "").unwrap();
    let permit = |dir: &Path, mode| {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    permit(&locked, 0o500);
    let removed = agent.drop_placed("r0").await;
    assert!(removed.is_err(), "{removed:?}");
    assert!(!place.exists());
    let rest = dir.join("unnamed/removed-by-agent/r0");
    let next = self::agent(&dir, 0, Vec::new());
    assert_eq!(next.open_placed().await, Ok(Vec::new()));
    permit(&rest.join("locked"), 0o700);
    // Somebody moved this one away and may want it back.
    let by_hand = dir.join("unnamed/removed/r1");
    std::fs::create_dir_all(&by_hand).unwrap();
    std::fs::write(by_hand.join("shard.docs"), "their rows").unwrap();
    assert_eq!(next.open_placed().await, Ok(Vec::new()));
    assert!(!rest.exists());
    assert!(by_hand.join("shard.docs").exists());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The node went on after a removal that stopped half way, and the plan placed
/// and dropped a shard of that name once more.
#[tokio::test]
async fn a_removal_takes_the_rest_of_an_earlier_one_along() {
    let dir = data_dir("removed-again");
    let agent = agent(&dir, 0, Vec::new());
    place(&agent, "r0").await.unwrap();
    let place = agent.shard_dir("r0").unwrap();
    let rest = dir.join("unnamed/removed-by-agent/r0");
    std::fs::create_dir_all(&rest).unwrap();
    std::fs::write(rest.join("file"), "").unwrap();
    assert_eq!(agent.drop_placed("r0").await, Ok(Some(place.clone())));
    assert!(!place.exists());
    assert!(!rest.exists());
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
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
    assert_eq!(
        agent.drop_placed("r0").await,
        Ok(Some(agent.shard_dir("r0").unwrap()))
    );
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
    assert_eq!(
        before.drop_placed("r0").await,
        Ok(Some(before.shard_dir("r0").unwrap()))
    );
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

/// A copy keeps its source's slot limit when placed and after a restart,
/// whatever the node's template says.
#[tokio::test]
async fn a_copy_keeps_its_sources_slot_limit() {
    let dir = data_dir("copy-limit");
    let base = free_port_run();
    let action = crate::pb::PlacementAction {
        shard_id: "r0".to_string(),
        target_generation: 1,
        ..Default::default()
    };
    let source = crate::pb::ShardReplicaState {
        shard_id: "r0".to_string(),
        slot_offset: 4096,
        slot_limit: Some(8192),
        ..Default::default()
    };
    let limit_of = |agent: &NodeAgent| {
        let node = agent.served("r0").expect("served").node;
        async move {
            crate::pb::node_service_server::NodeService::health(
                &node,
                tonic::Request::new(crate::pb::HealthRequest {}),
            )
            .await
            .unwrap()
            .into_inner()
            .slot_limit
        }
    };
    let before = agent(&dir, base, Vec::new());
    let placed = before.copy_placement(&action, &source);
    assert_eq!(placed.slot_limit, Some(8192));
    before.serve_placed(placed).await.unwrap();
    assert_eq!(limit_of(&before).await, Some(8192));
    before.stop();
    eventually("the stopped agent's listener closes", || tcp_free(base)).await;

    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["r0"]);
    assert_eq!(limit_of(&after).await, Some(8192));
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// The offline step gives a placed shard without a limit one, which it
/// serves after a restart; it refuses a missing shard, a limit at its
/// offset, and a change to a limit already stated.
#[tokio::test]
async fn an_unlimited_placed_shard_gets_a_limit_from_the_offline_step() {
    let dir = data_dir("set-limit");
    let base = free_port_run();
    let before = agent(&dir, base, Vec::new());
    let placed = PlacedShard {
        shard_id: "old".to_string(),
        slot_offset: 4096,
        ..Default::default()
    };
    before.serve_placed(placed).await.unwrap();
    before.stop();
    eventually("the stopped agent's listener closes", || tcp_free(base)).await;

    let set = super::set_placed_slot_limit;
    let err = set(&dir, "", "missing", 8192).unwrap_err();
    assert!(err.contains("no placed shard \"missing\""), "{err}");
    let err = set(&dir, "", "old", 4096).unwrap_err();
    assert!(
        err.contains("slot limit 4096 is not above its slot offset 4096"),
        "{err}"
    );
    assert_eq!(set(&dir, "", "old", 8192).unwrap().slot_limit, Some(8192));
    assert_eq!(set(&dir, "", "old", 8192).unwrap().slot_limit, Some(8192));
    let err = set(&dir, "", "old", 9000).unwrap_err();
    assert!(err.contains("already states slot limit 8192"), "{err}");

    let after = agent(&dir, base, Vec::new());
    assert_eq!(after.open_placed().await.unwrap(), ["old"]);
    let node = after.served("old").expect("served").node;
    let health = crate::pb::node_service_server::NodeService::health(
        &node,
        tonic::Request::new(crate::pb::HealthRequest {}),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(health.slot_limit, Some(8192));
    after.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A client connected before `DROP_REPLICA` gets a transport
/// error after it, both on a new call over its old connection and on a
/// stream that was open across the drop, not an answer from the dropped
/// shard.
#[tokio::test]
async fn a_client_connected_before_the_drop_gets_no_answer_after_it() {
    use crate::pb::node_service_client::NodeServiceClient;
    use crate::pb::{AddDocumentsRequest, HealthRequest};

    let dir = data_dir("dropped-connections");
    let base = free_port_run();
    let agent = agent(&dir, base, Vec::new());
    assert_eq!(place(&agent, "r0").await, Ok(base));
    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{base}"))
        .await
        .unwrap();
    client.health(HealthRequest {}).await.unwrap();
    // A client stream held open across the drop. The channel holds one
    // message: a second place frees up only once the call has taken the
    // first into its request body, which says the stream is under way
    // without waiting on the clock.
    let (tx, rx) = tokio::sync::mpsc::channel::<AddDocumentsRequest>(1);
    tx.send(AddDocumentsRequest::default()).await.unwrap();
    let mut streaming = client.clone();
    let open_stream = tokio::spawn(async move {
        streaming
            .add_documents(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
    });
    let started = tx.reserve().await.unwrap();
    drop(started);

    assert_eq!(
        agent.drop_placed("r0").await,
        Ok(Some(agent.shard_dir("r0").unwrap()))
    );
    let answer = client.health(HealthRequest {}).await;
    assert_transport_error("a new call on the old connection", answer.map(drop));
    drop(tx);
    let answer = open_stream.await.unwrap();
    assert_transport_error("the stream open across the drop", answer.map(drop));
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// `answer` failed in transport, not as a status the shard returned.
fn assert_transport_error(call: &str, answer: Result<(), tonic::Status>) {
    let status = answer.expect_err(call);
    eprintln!("{call}: {status:?}");
    assert!(
        matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::Unknown
        ),
        "{call}: {status:?}"
    );
}

/// Dropping one placed shard closes only its own connections: a client
/// of another placed shard, connected before the drop, still gets
/// answers over its old connection.
#[tokio::test]
async fn dropping_one_placed_shard_leaves_another_shards_connections_open() {
    use crate::pb::node_service_client::NodeServiceClient;
    use crate::pb::HealthRequest;

    let dir = data_dir("drop-one-of-two");
    let base = free_port_run();
    let agent = agent(&dir, base, Vec::new());
    assert_eq!(place(&agent, "r0").await, Ok(base));
    assert_eq!(place(&agent, "r1").await, Ok(base + 1));
    let connect = |port: u16| NodeServiceClient::connect(format!("http://127.0.0.1:{port}"));
    let mut dropped = connect(base).await.unwrap();
    let mut kept = connect(base + 1).await.unwrap();
    dropped.health(HealthRequest {}).await.unwrap();
    kept.health(HealthRequest {}).await.unwrap();

    assert_eq!(
        agent.drop_placed("r0").await,
        Ok(Some(agent.shard_dir("r0").unwrap()))
    );
    let answer = dropped.health(HealthRequest {}).await;
    assert_transport_error("the removed shard", answer.map(drop));
    kept.health(HealthRequest {})
        .await
        .expect("the other placed shard answers on its old connection");
    agent.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// An ordinary shutdown lets a call in flight on a placed shard finish:
/// `stop` ends the listener, not the accepted connections, and neither
/// does dropping the agent afterwards.
#[tokio::test]
async fn a_call_in_flight_at_shutdown_finishes() {
    use crate::pb::node_service_client::NodeServiceClient;
    use crate::pb::{AddDocumentsRequest, HealthRequest};

    let dir = data_dir("stop-drains");
    let base = free_port_run();
    let (analysis, _analysis_server) = crate::harness::mock_analysis::start_mock_analysis().await;
    let template = NodeConfig {
        analysis_addr: Some(analysis),
        ..NodeConfig::default()
    };
    let agent = agent_with(&dir, base, Vec::new(), template);
    assert_eq!(place(&agent, "r0").await, Ok(base));
    agent.takes_writes_for(&["r0"]);
    let mut client = NodeServiceClient::connect(format!("http://127.0.0.1:{base}"))
        .await
        .unwrap();
    client.health(HealthRequest {}).await.unwrap();
    // As in the drop test: the second send completes once the call has
    // taken the first message into its request body.
    let (tx, rx) = tokio::sync::mpsc::channel::<AddDocumentsRequest>(1);
    let document = || AddDocumentsRequest {
        text: "alpha beta".to_string(),
        ..Default::default()
    };
    tx.send(document()).await.unwrap();
    let mut streaming = client.clone();
    let in_flight = tokio::spawn(async move {
        streaming
            .add_documents(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
    });
    tx.send(document()).await.unwrap();

    // As the binary does: `NodeAgent::run` stops the agent and returns,
    // and with it goes the last copy of the agent and of its closers.
    agent.stop();
    drop(agent);
    drop(tx);
    let added = in_flight
        .await
        .unwrap()
        .expect("the call in flight at shutdown finishes")
        .into_inner();
    assert_eq!(added.added, 2);
    let _ = std::fs::remove_dir_all(&dir);
}
