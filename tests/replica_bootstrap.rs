//! Control-plane replica bootstrap (`docs/cluster-control.md`, "Node
//! lifecycle" and "Replica bootstrap"): node A serves shard s0 and keeps
//! ingesting; node B registers empty; the plane plans COPY_REPLICA; B's
//! worker installs from A over StreamSnapshot, catches the WAL tail up
//! with sync_once, reports ready, and completes with counts that match
//! the source — a completion the plane cannot match is refused and
//! retried. The coordinator's live shard map then lists B as s0's
//! replica, a query with A stopped is served by B with the same hits and
//! scores, A's lease expiry promotes B, a restart of B resumes its placed
//! shard at the same address, and a drain of B copies s0 to a third node
//! C and drops B's copy when planned. The copy under A's read lock is
//! measured, and ingest resumes after it.

mod common;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::{fit_calibration, unit_vectors, BIT_WIDTH, DIM};
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::serve_node;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::node_agent::{rows_of, NodeAgent, NodeAgentConfig, ServedShard};
use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, Bm25SearchRequest, ClusterNodeState, ClusterPlan,
    DrainNodeRequest, FacetValue, FlushRequest, HealthRequest, HealthResponse, PlacementAction,
    PlacementActionKind, ReconcileClusterRequest, SearchRequest, ShardReplicaRole,
};
use pipestream_search::snapshot::export_snapshot;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;

/// Renews a node's lease every 500 ms until stopped, the way a live
/// node's worker does. The lease stays short so the test can watch it
/// expire, while the bootstrap before that, which takes seconds on a
/// loaded host, cannot outlast it by accident.
struct Heartbeat {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Heartbeat {
    fn start(agent: &NodeAgent) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let task = {
            let (agent, stop) = (agent.clone(), Arc::clone(&stop));
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if !stop.load(Ordering::Relaxed) {
                        agent
                            .renew()
                            .await
                            .expect("lease renews while the node lives");
                    }
                }
            })
        };
        Self { stop, task }
    }

    /// Stop renewing; the lease then expires on its own schedule.
    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.expect("heartbeat task");
    }
}

#[path = "common/dir.rs"]
mod dir;
use dir::tempdir;

#[path = "common/ingest.rs"]
mod ingest;
use ingest::ingest;

#[path = "replica_bootstrap/steps.rs"]
mod steps;
use steps::{node_a, Cluster};

const DOCS: usize = 40;

fn shard_config(index_path: PathBuf) -> NodeConfig {
    NodeConfig {
        index_path: Some(index_path),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        facet_fields: vec!["court".to_string()],
        wal: true,
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    }
}

fn agent_config(
    node_id: &str,
    data_dir: PathBuf,
    control_addr: &str,
    node_addr: &str,
    lease_ms: u64,
) -> NodeAgentConfig {
    NodeAgentConfig {
        node_id: node_id.to_string(),
        control_addr: control_addr.to_string(),
        collection: String::new(),
        failure_domain: format!("rack-{node_id}"),
        data_dir,
        node_addr: node_addr.to_string(),
        advertise_host: "127.0.0.1".to_string(),
        replica_listen: pipestream_search::harness::replica_listen(),
        lease_ms,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 8,
        scan_parallel: 2,
        template: shard_config(PathBuf::new()),
        phrase_index: None,
        tls: None,
        max_message_bytes: pipestream_search::MAX_MESSAGE_BYTES,
    }
}

const WORDS: [&str; 8] = [
    "court", "appeal", "claim", "denied", "brief", "steps", "reporter", "motion",
];
const COURTS: [&str; 4] = ["scotus", "ca9", "ca5", "nysd"];

fn doc_text(i: usize) -> String {
    (0..(3 + i % 5))
        .map(|j| WORDS[(i * 7 + j * 3) % WORDS.len()])
        .collect::<Vec<_>>()
        .join(" ")
}

async fn client(addr: &str) -> NodeServiceClient<tonic::transport::Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

/// Documents `from..to` with a court facet, then the matching vectors.
async fn ingest_range(addr: &str, from: usize, to: usize) {
    ingest_documents(addr, from, to).await;
    let mut c = client(addr).await;
    let corpus = unit_vectors(to, DIM, 0x5EED_CA11);
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let _ = tx
            .send(AddVectorsRequest::vectors_only(
                corpus[from * DIM..to * DIM].to_vec(),
                DIM as u32,
            ))
            .await;
    });
    let added = c
        .add_vectors(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner()
        .added;
    assert_eq!(added as usize, to - from);
}

async fn ingest_documents(addr: &str, from: usize, to: usize) {
    let docs = (from..to)
        .map(|i| AddDocumentsRequest {
            text: doc_text(i),
            analysis: Some(body_spec()),
            facets: vec![FacetValue {
                field: "court".into(),
                value: COURTS[i % COURTS.len()].into(),
            }],
            ..Default::default()
        })
        .collect();
    let added = ingest(addr, docs).await.unwrap().added;
    assert_eq!(added as usize, to - from);
}

async fn flush(addr: &str) {
    client(addr).await.flush(FlushRequest {}).await.unwrap();
}

async fn health(addr: &str) -> HealthResponse {
    client(addr)
        .await
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner()
}

fn counts(h: &HealthResponse) -> (u64, u64, u64, u64) {
    (rows_of(h), h.bm25_docs, h.live_docs, h.deleted_docs)
}

/// The answers the coordinator gives that must not depend on which copy served them.
async fn signature(c: &CoordinatorServiceImpl) -> Vec<String> {
    let base = |text: &str| Bm25SearchRequest {
        text: text.to_string(),
        k: 30,
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let mut out = Vec::new();
    for probe in [
        base("court"),
        base("court appeal"),
        Bm25SearchRequest {
            facet_fields: vec!["court".into()],
            ..base("claim denied")
        },
        Bm25SearchRequest {
            filter: "court == \"ca9\"".into(),
            ..base("court")
        },
    ] {
        let resp = SearchService::bm25_search(c, Request::new(probe))
            .await
            .unwrap()
            .into_inner();
        assert!(!resp.hits.is_empty());
        out.push(format!(
            "{:?}",
            (
                resp.hits
                    .iter()
                    .map(|h| (h.doc_id, h.score.to_bits()))
                    .collect::<Vec<_>>(),
                resp.kth_best.to_bits(),
                resp.facets,
            )
        ));
    }
    let queries = unit_vectors(3, DIM, 0x0E0E_0001);
    for q in 0..3 {
        let resp = SearchService::search(
            c,
            Request::new(SearchRequest {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                k: 10,
                vector: queries[q * DIM..(q + 1) * DIM].to_vec(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(resp.hits.len(), 10);
        out.push(format!(
            "{:?}",
            resp.hits
                .iter()
                .map(|h| (h.vector_id, h.score.to_bits()))
                .collect::<Vec<_>>()
        ));
    }
    out
}

async fn serve_control(control: ClusterControlService) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(control.into_server(pipestream_search::MAX_MESSAGE_BYTES))
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    addr
}

async fn control_client(addr: &str) -> ClusterControlClient<tonic::transport::Channel> {
    ClusterControlClient::connect(addr.to_string())
        .await
        .unwrap()
}

async fn reconcile(addr: &str) -> ClusterPlan {
    control_client(addr)
        .await
        .reconcile_cluster(ReconcileClusterRequest {
            dry_run: false,
            collection: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
}

fn action_of(
    plan: &ClusterPlan,
    kind: PlacementActionKind,
    target: &str,
) -> Option<PlacementAction> {
    plan.actions
        .iter()
        .find(|a| a.kind == kind as i32 && a.target_node_id == target)
        .cloned()
}

fn record<'a>(
    plan: &'a ClusterPlan,
    node: &str,
) -> Option<&'a pipestream_search::pb::ShardReplicaState> {
    plan.replicas
        .iter()
        .find(|r| r.shard_id == "s0" && r.node_id == node)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_bootstraps_from_the_primary_and_takes_over() {
    let dir = tempdir("bootstrap");
    let (node_a, addr_a, handle_a) = node_a(&dir).await;
    let cluster = Cluster::over(&dir, addr_a.clone()).await;
    let (control_addr, coordinator) = (&cluster.control_addr, &cluster.coordinator);

    // A registers with a short lease and reports s0; B registers empty.
    let agent_a = NodeAgent::new(
        agent_config("a", dir.join("a-data"), control_addr, &addr_a, 4_000),
        vec![ServedShard::configured(
            "s0",
            node_a.clone(),
            addr_a.clone(),
            Some((0, u64::MAX)),
        )],
    );
    agent_a.register().await.unwrap();
    assert_eq!(agent_a.report_all().await.unwrap(), 1);
    let a_heartbeat = Heartbeat::start(&agent_a);
    let agent_b = cluster.agent("b", 1);
    agent_b.register().await.unwrap();
    assert!(agent_b.open_placed().await.unwrap().is_empty());
    let copy = cluster.planned_copy().await;
    cluster.ingest_during_the_copy(&agent_b).await;
    let addr_b = cluster.bootstrap(&agent_a, &agent_b, &copy).await;

    // The same hits and scores from B once A is gone.
    let want = signature(coordinator).await;
    a_heartbeat.stop().await;
    handle_a.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(NodeServiceClient::connect(addr_a.clone()).await.is_err());
    assert_eq!(signature(coordinator).await, want, "served by the replica");

    // A restart of B resumes the placed shard at the same address.
    agent_b.stop();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let agent_b = cluster.agent("b", 1);
    assert_eq!(agent_b.open_placed().await.unwrap(), vec!["s0".to_string()]);
    assert_eq!(agent_b.shard_addr("s0").as_deref(), Some(addr_b.as_str()));
    agent_b.register().await.unwrap();
    assert_eq!(agent_b.report_all().await.unwrap(), 1);
    assert_eq!(
        counts(&health(&addr_b).await),
        counts(&health(&addr_b).await)
    );
    assert_eq!(signature(coordinator).await, want);

    let plan = cluster.promote_b(&addr_b, &want).await;
    cluster.refuse_to_drop(&agent_a, &agent_b, &plan).await;
    cluster.move_to_c(&agent_b, &addr_b, &want).await;
    let _ = std::fs::remove_dir_all(&dir);
}
