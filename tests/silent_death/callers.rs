//! Everyone who dials another process gives a dead connection up. The first connection of
//! each line here is dead from the start, and the later ones are well.

use std::future::Future;

use pipestream_search::analyzer::analyze_document;
use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::harness::nodelay_incoming;
use pipestream_search::http2::Keepalive;
use pipestream_search::node_agent::{NodeAgent, NodeAgentConfig};
use pipestream_search::replication::{sync_once_within, ReplicaCursor};
use pipestream_search::security::ToolClient;
use pipestream_search::snapshot::export_snapshot;

use super::*;

#[path = "../common/dir.rs"]
pub mod dir;
use dir::{tempdir, TestDir};

/// A line to `server` whose first connection is dead.
pub async fn begins_dead(server: &str) -> (watch::Sender<State>, Line) {
    let (state, seen) = watch::channel(State {
        dead: 1,
        ..State::default()
    });
    (state, Line::to(server, None, seen).await)
}

/// A node that logs its writes. Its files last as long as the directory.
async fn logging_node(tag: &str) -> (String, TestDir) {
    let dir = tempdir(tag);
    let config = NodeConfig {
        index_path: Some(dir.join("shard.tv")),
        wal: true,
        ..Default::default()
    };
    (start_empty_node(config).await.0, dir)
}

/// `call` fails soon.
pub async fn ends<T: std::fmt::Debug, E: std::fmt::Debug>(
    call: impl Future<Output = Result<T, E>>,
) {
    let ended = tokio::time::timeout(SOON, call).await;
    ended
        .expect("it waits for the dead connection")
        .unwrap_err();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_of_a_replica_ends() {
    let (primary, _rows) = logging_node("silent-death-primary").await;
    let (replica, _copy) = logging_node("silent-death-replica").await;
    // The replica asks the primary for its health first, over a connection of its own.
    let (state, line) = begins_dead(&primary).await;
    state.send_modify(|state| (state.dead, state.spared) = (2, 1));
    let cursor = ReplicaCursor {
        primary: line.addr.clone(),
        replica,
        ..Default::default()
    };
    ends(sync_once_within(&cursor, Keepalive::default(), None)).await;
    let next = sync_once_within(&cursor, Keepalive::default(), None);
    next.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_for_an_image_ends() {
    let (node, _rows) = logging_node("silent-death-image").await;
    let (_state, line) = begins_dead(&node).await;
    let dir = tempdir("silent-death-image-out");
    ends(export_snapshot(&line.addr, &dir)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tool_and_an_analysis_end() {
    let server = node().await;
    let tool = async {
        let (_state, line) = begins_dead(&server).await;
        let tool = ToolClient::from_args([]).unwrap();
        let mut client = NodeServiceClient::new(tool.channel(&line.addr).unwrap());
        ends(is_healthy(&mut client)).await;
        the_next_is_answered(&mut client).await;
    };
    let analysis = async {
        let (_state, line) = begins_dead(&server).await;
        ends(analyze_document(&line.addr, "some text", None)).await;
        let next = analyze_document(&line.addr, "some text", None).await;
        // It reaches the server, which has no analysis.
        assert_eq!(next.unwrap_err().code(), Code::Unimplemented);
    };
    tokio::join!(tool, analysis);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_reaches_its_control_plane_again() {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let service = ClusterControlService::new(plane).into_server(1 << 20);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let server = tonic::transport::Server::builder().add_service(service);
    tokio::spawn(server.serve_with_incoming(nodelay_incoming(listener)));
    let (state, seen) = watch::channel(State::default());
    let line = Line::to(&addr, None, seen).await;
    let dir = tempdir("silent-death-agent");
    let config = NodeAgentConfig {
        node_id: "a".into(),
        control_addr: line.addr.clone(),
        collection: String::new(),
        failure_domain: "rack-a".into(),
        data_dir: dir.join("data"),
        node_addr: "http://127.0.0.1:9".into(),
        advertise_host: "127.0.0.1".into(),
        replica_listen: "127.0.0.1:0".parse().unwrap(),
        lease_ms: 60_000,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 0,
        scan_parallel: 1,
        template: NodeConfig::default(),
        phrase_index: None,
        tls: None,
        max_message_bytes: pipestream_search::MAX_MESSAGE_BYTES,
        keepalive: Keepalive::default(),
    };
    let agent = NodeAgent::new(config, Vec::new());
    agent.plan().await.unwrap();
    dies(&state, &line);
    ends(agent.plan()).await;
    while let Err(error) = agent.plan().await {
        assert!(error.contains("operation was canceled"), "{error}");
    }
    agent.stop();
}
