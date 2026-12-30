//! A peer that takes a connection and says nothing, not even its part of the TLS
//! handshake, as a process that hangs does. Whoever dials it over TLS must give that up
//! and reach the peer once it is well again. In a test program of its own, because the
//! client's certificates are the whole process's.

use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::http2::{dialing, Keepalive};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::node_agent::{NodeAgent, NodeAgentConfig};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{ClusterHealthRequest, HealthRequest};
use pipestream_search::replication::{sync_once_within, ReplicaCursor};
use pipestream_search::security::{
    apply_client_tls, install_client_tls, process_client_tls, ClientTls, ServerTls,
};
use pipestream_search::snapshot::export_snapshot;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tonic::transport::server::Router;
use tonic::transport::Endpoint;

#[path = "common/dir.rs"]
mod dir;
#[path = "silent_tls_peer/operators.rs"]
mod operators;
#[path = "silent_tls_peer/text_analysis.rs"]
mod text_analysis;
use dir::{tempdir, TestDir};

/// How long a peer may say nothing here.
const KEEPALIVE: Keepalive = Keepalive {
    interval: Duration::from_millis(500),
    timeout: Duration::from_millis(500),
};
/// Far more than any of the dials needs to give up and to begin again.
const LONG: Duration = Duration::from_secs(40);

fn pem(name: &str) -> Vec<u8> {
    let certs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/certs");
    std::fs::read(certs.join(name)).unwrap()
}

/// A listener before a server with TLS. The first connections that it takes get no
/// answer, and stay open.
struct Gate {
    addr: String,
    silent: Arc<AtomicUsize>,
    /// How long the others wait for their first answer.
    late_ms: Arc<AtomicU64>,
    /// All connections so far.
    taken: Arc<AtomicUsize>,
}

impl Gate {
    async fn before(
        services: impl FnOnce(tonic::transport::Server) -> Router,
        silent: usize,
    ) -> Self {
        install_client_tls(Some(ClientTls {
            ca_pem: pem("ca.pem"),
            identity_pem: Some((pem("client.pem"), pem("client.key.pem"))),
            domain: Some("localhost".to_string()),
        }));
        let tls = ServerTls {
            cert_pem: pem("server.pem"),
            key_pem: pem("server.key.pem"),
            client_ca_pem: Some(pem("ca.pem")),
        };
        let behind = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = behind.local_addr().unwrap();
        let server = tonic::transport::Server::builder();
        let server = server.tls_config(tls.server_config(true).unwrap()).unwrap();
        let incoming = pipestream_search::harness::nodelay_incoming(behind);
        tokio::spawn(services(server).serve_with_incoming(incoming));
        let gate = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("https://{}", gate.local_addr().unwrap());
        let silent = Arc::new(AtomicUsize::new(silent));
        let left = Arc::clone(&silent);
        let (late_ms, taken) = (Arc::<AtomicU64>::default(), Arc::<AtomicUsize>::default());
        let (late, count) = (Arc::clone(&late_ms), Arc::clone(&taken));
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (mut from, _) = gate.accept().await.unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                let late = Duration::from_millis(late.load(Ordering::SeqCst));
                let less = |left: usize| left.checked_sub(1);
                if left
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, less)
                    .is_ok()
                {
                    held.push(from);
                    continue;
                }
                tokio::spawn(async move {
                    tokio::time::sleep(late).await;
                    let mut to = TcpStream::connect(to).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                });
            }
        });
        Self {
            addr,
            silent,
            late_ms,
            taken,
        }
    }
}

fn shard(dir: PathBuf) -> NodeConfig {
    NodeConfig {
        index_path: Some(dir.join("shard.tv")),
        wal: true,
        ..Default::default()
    }
}

/// The node's files last as long as the directory.
async fn gated_node(tag: &str) -> (Gate, TestDir) {
    let dir = tempdir(tag);
    let node = NodeServiceImpl::open(shard(dir.to_path_buf()), None).unwrap();
    let service = node.into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let gate = Gate::before(|mut server| server.add_service(service), 1).await;
    (gate, dir)
}

/// `call`, again and again, each for no longer than a caller waits, until it succeeds.
async fn reached<F: Future<Output = bool>>(what: &str, mut call: impl FnMut() -> F) {
    let again = async {
        while !tokio::time::timeout(Duration::from_secs(2), call())
            .await
            .unwrap_or(false)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let again = tokio::time::timeout(LONG, again).await;
    again.unwrap_or_else(|_| panic!("{what} waits for the dead handshake for good"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_reaches_its_node_again() {
    let (gate, _dir) = gated_node("silent-tls-coordinator").await;
    let coordinator = CoordinatorServiceImpl::new(vec![gate.addr.clone()]);
    reached("the coordinator", || async {
        let request = tonic::Request::new(ClusterHealthRequest::default());
        let health = SearchService::cluster_health(&coordinator, request).await;
        health.is_ok_and(|health| health.into_inner().targets.iter().all(|it| it.reachable))
    })
    .await;
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
}

/// A node that has not called its control plane yet.
async fn node_of_a_gated_plane(tag: &str) -> (Gate, NodeAgent, TestDir) {
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let service = ClusterControlService::new(plane).into_server(1 << 20);
    let gate = Gate::before(|mut server| server.add_service(service), 1).await;
    let dir = tempdir(tag);
    let config = NodeAgentConfig {
        node_id: "a".into(),
        control_addr: gate.addr.clone(),
        collection: String::new(),
        failure_domain: "rack-a".into(),
        data_dir: dir.join("data"),
        node_addr: "https://127.0.0.1:9".into(),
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
        keepalive: KEEPALIVE,
    };
    let agent = NodeAgent::new(config, Vec::new());
    (gate, agent, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_reaches_the_control_plane_again() {
    let (gate, agent, _dir) = node_of_a_gated_plane("silent-tls-agent").await;
    reached("the node", || async { agent.register().await.is_ok() }).await;
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
    agent.stop();

    let (gate, agent, _dir) = node_of_a_gated_plane("silent-tls-plan").await;
    reached("the plan", || async { agent.plan().await.is_ok() }).await;
    assert_eq!(gate.silent.load(Ordering::SeqCst), 0);
    agent.stop();
}

/// Nobody ends a pass of a replica from outside, and its node does nothing else for the
/// shard meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_of_a_replica_ends() {
    for silent in ["the primary", "the copy"] {
        let (primary, _rows) = gated_node("silent-tls-primary").await;
        let (replica, _copy) = gated_node("silent-tls-replica").await;
        let well = if silent == "the copy" {
            &primary
        } else {
            &replica
        };
        well.silent.store(0, Ordering::SeqCst);
        let cursor = ReplicaCursor {
            primary: primary.addr.clone(),
            replica: replica.addr.clone(),
            ..Default::default()
        };
        let pass = tokio::time::timeout(LONG, sync_once_within(&cursor, KEEPALIVE, None)).await;
        let pass = pass.unwrap_or_else(|_| panic!("the pass waits for {silent} for good"));
        pass.unwrap_err();
        sync_once_within(&cursor, KEEPALIVE, None).await.unwrap();
    }
}

/// The same for an image that a node is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_for_an_image_ends() {
    let (node, _rows) = gated_node("silent-tls-image").await;
    let dir = tempdir("silent-tls-image-out");
    let image = tokio::time::timeout(LONG, export_snapshot(&node.addr, &dir)).await;
    image
        .expect("the call waits for the dead handshake for good")
        .unwrap_err();
}

/// One dial decides over all calls that wait for it. If each had one of its own, the last
/// of them would wait for ten.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_that_wait_for_one_handshake_end_together() {
    const SILENT: usize = 100;
    let (gate, _dir) = gated_node("silent-tls-together").await;
    gate.silent.store(SILENT, Ordering::SeqCst);
    let endpoint = Endpoint::from_shared(gate.addr.clone()).unwrap();
    let endpoint = apply_client_tls(endpoint, process_client_tls()).unwrap();
    let client = NodeServiceClient::new(dialing(endpoint, KEEPALIVE.timeout));
    let mut calls = JoinSet::new();
    for _ in 0..10 {
        let mut client = client.clone();
        calls.spawn(async move { client.health(HealthRequest {}).await });
    }
    let ended = tokio::time::timeout(LONG, calls.join_all()).await;
    for answer in ended.expect("the calls wait for the dead handshake for good") {
        assert_eq!(answer.unwrap_err().code(), tonic::Code::Unavailable);
    }
    // The second dial begins before the other calls hear of the first.
    let dials = SILENT - gate.silent.load(Ordering::SeqCst);
    assert!(dials <= 2, "{dials} dials");
    gate.silent.store(0, Ordering::SeqCst);
    client.clone().health(HealthRequest {}).await.unwrap();
}

/// So Raft members call each other: one call after the other, each for less time than a far
/// or busy peer needs for its first word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn short_calls_reach_a_peer_with_a_slow_handshake() {
    const PATIENCE: Duration = Duration::from_millis(250);
    for late in [300, 600] {
        let (gate, _dir) = gated_node("silent-tls-slow").await;
        gate.silent.store(0, Ordering::SeqCst);
        gate.late_ms.store(late, Ordering::SeqCst);
        let taken = gate.taken.load(Ordering::SeqCst);
        let endpoint = Endpoint::from_shared(gate.addr.clone()).unwrap();
        let endpoint = apply_client_tls(endpoint, process_client_tls()).unwrap();
        let client = NodeServiceClient::new(dialing(endpoint, 2 * LONG));
        let calls = async {
            loop {
                let mut client = client.clone();
                let call = client.health(HealthRequest {});
                if let Ok(answer) = tokio::time::timeout(PATIENCE, call).await {
                    return answer;
                }
            }
        };
        let answer = tokio::time::timeout(LONG, calls).await;
        answer.expect("no call reaches the peer").unwrap();
        assert_eq!(gate.taken.load(Ordering::SeqCst) - taken, 1, "{late} ms");
    }
}
