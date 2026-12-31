//! Real nodes, node agents, a durable control plane and a coordinator in
//! one process, for the failover runs of `promotion_failover.rs`. A node
//! is lost by its lease ending; the node itself may live on.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::common::{fit_calibration, unit_vectors, BIT_WIDTH, DIM};
use crate::dir::{tempdir, TestDir};
use crate::ingest::ingest;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{embedded_backend_request, serve_node, test_embedding};
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::node_agent::{rows_of, NodeAgent, NodeAgentConfig, ServedShard};
use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, ClusterPlan, DeleteDocumentsRequest, FlushRequest,
    HealthRequest, HealthResponse, ReconcileClusterRequest, ShardReplicaRole,
};
use tokio::net::TcpListener;
use tonic::transport::Channel;

pub const DOCS: usize = 40;
/// The disk that every node here reports, bytes and bytes in use: the same for
/// all, so the plane chooses a target by node id and not by what was written on
/// the shared disk between two reports.
pub const DISK: (u64, u64) = (1 << 40, 1 << 30);

/// Renews a node's lease every 500 ms until stopped, as a live node's
/// worker does.
pub struct Heartbeat {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Heartbeat {
    pub fn start(agent: &NodeAgent) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (agent, flag) = (agent.clone(), Arc::clone(&stop));
        let task = tokio::spawn(async move {
            while !flag.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if !flag.load(Ordering::Relaxed) {
                    agent
                        .renew()
                        .await
                        .expect("the lease renews while the node lives");
                }
            }
        });
        Self { stop, task }
    }

    /// Stop renewing; the lease then ends on its own schedule.
    pub async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.expect("heartbeat task");
    }
}

/// A copy of the folder `from` at `to`, as a backup holds one.
pub fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let copy = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_folder(&entry.path(), &copy);
        } else {
            std::fs::copy(entry.path(), copy).unwrap();
        }
    }
}

pub fn shard_config(index_path: PathBuf) -> NodeConfig {
    NodeConfig {
        index_path: Some(index_path),
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
        wal: true,
        vector_embedding: test_embedding(DIM),
        ..Default::default()
    }
}

pub fn agent_config(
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
        replica_listen: "127.0.0.1:0".parse().unwrap(),
        lease_ms,
        report_ms: 10_000,
        reconcile_ms: 10_000,
        lag_bound: 8,
        scan_parallel: 2,
        template: shard_config(PathBuf::new()),
        phrase_index: None,
        tls: None,
        max_message_bytes: pipestream_search::MAX_MESSAGE_BYTES,
        keepalive: Default::default(),
    }
}

pub async fn client(addr: &str) -> NodeServiceClient<Channel> {
    NodeServiceClient::connect(addr.to_string()).await.unwrap()
}

pub async fn ingest_documents(addr: &str, rows: std::ops::Range<usize>) {
    let expected = rows.len() as u64;
    let docs = rows
        .map(|i| AddDocumentsRequest {
            text: format!("court appeal row {i}"),
            analysis: Some(body_spec()),
            ..Default::default()
        })
        .collect();
    assert_eq!(ingest(addr, docs).await.unwrap().added, expected);
}

/// The documents `rows`, then their vectors.
pub async fn ingest_rows(addr: &str, rows: std::ops::Range<usize>) {
    let added = rows.len();
    ingest_documents(addr, rows).await;
    add_vectors(addr, added).await;
}

async fn fill(addr: &str) {
    ingest_rows(addr, 0..DOCS).await;
    flush(addr).await;
}

/// `rows` vectors in one batch.
pub async fn add_vectors(addr: &str, rows: usize) {
    let vectors = unit_vectors(rows, DIM, 0x5EED_CA11);
    let batch = AddVectorsRequest::vectors_only(
        vectors,
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    let c = client(addr).await;
    let added = pipestream_search::harness::add_vectors(&c, tokio_stream::iter([batch]))
        .await
        .unwrap();
    assert_eq!(added.into_inner().added as usize, rows);
}

pub async fn configure(addr: &str) {
    let corpus = unit_vectors(2_000, DIM, 0xCA11_0001);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    let request = embedded_backend_request(DIM, BIT_WIDTH, &shift, &scale);
    client(addr)
        .await
        .configure_vector_backend(request)
        .await
        .unwrap();
}

pub async fn flush(addr: &str) {
    client(addr).await.flush(FlushRequest {}).await.unwrap();
}

pub async fn delete(addr: &str, ids: std::ops::Range<u64>) {
    let request = DeleteDocumentsRequest {
        expected_wal_generation: None,
        doc_ids: ids.collect(),
    };
    client(addr).await.delete_documents(request).await.unwrap();
}

pub async fn health(addr: &str) -> HealthResponse {
    let mut c = client(addr).await;
    c.health(HealthRequest {}).await.unwrap().into_inner()
}

/// (rows, documents, live documents, deleted documents).
pub async fn counts(addr: &str) -> (u64, u64, u64, u64) {
    let h = health(addr).await;
    (rows_of(&h), h.bm25_docs, h.live_docs, h.deleted_docs)
}

/// Serve `node` at `addr` (`http://host:port`), the address a stopped
/// node answered at: a machine replaced under its old address.
pub async fn serve_node_at(node: NodeServiceImpl, addr: &str) -> tokio::task::JoinHandle<()> {
    let host = addr.strip_prefix("http://").expect("an http:// address");
    let listener = TcpListener::bind(host).await.unwrap();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(NodeServiceImpl::into_server(
                node,
                pipestream_search::MAX_MESSAGE_BYTES,
            ))
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener))
            .await;
    })
}

/// Abort `server`. Its address is free once this returns: the task has ended, and
/// dropped its listener. `abort` alone returns before that.
pub async fn stop(server: &tokio::task::AbortHandle) {
    server.abort();
    let began = std::time::Instant::now();
    while !server.is_finished() {
        assert!(began.elapsed() < Duration::from_secs(5), "a server ran on");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether the node behind [`serve_node_dying_after_a_read`] still answers: once
/// `armed`, it reads out one log and then stops answering `Health`.
#[derive(Clone, Default)]
pub struct DiesAfterARead {
    pub armed: Arc<AtomicBool>,
    read: Arc<AtomicBool>,
}

#[derive(Clone)]
struct Dying<S> {
    inner: S,
    state: DiesAfterARead,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Dying<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for Dying<S>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
        > + Clone
        + Send
        + 'static,
    S::Future: Send,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tonic::codegen::BoxFuture<S::Response, S::Error>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), S::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let path = request.uri().path();
        let state = &self.state;
        if state.armed.load(Ordering::SeqCst) && path.ends_with("/ReadWal") {
            state.read.store(true, Ordering::SeqCst);
        }
        if state.read.load(Ordering::SeqCst) && path.ends_with("/Health") {
            let gone = tonic::Status::unavailable("the node is gone");
            return Box::pin(async move { Ok(gone.into_http()) });
        }
        let mut inner = self.inner.clone();
        Box::pin(async move { inner.call(request).await })
    }
}

/// [`serve_node_at`], with a node that dies when `state` says so: right after a
/// copy has read its log, before the copy asks how that log came about.
pub async fn serve_node_dying_after_a_read(
    node: NodeServiceImpl,
    addr: &str,
    state: DiesAfterARead,
) -> tokio::task::JoinHandle<()> {
    let host = addr.strip_prefix("http://").expect("an http:// address");
    let listener = TcpListener::bind(host).await.unwrap();
    let inner = NodeServiceImpl::into_server(node, pipestream_search::MAX_MESSAGE_BYTES);
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(Dying { inner, state })
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener))
            .await;
    })
}

pub async fn serve_control(control: ClusterControlService) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(control.into_server(pipestream_search::MAX_MESSAGE_BYTES))
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener)),
    );
    addr
}

pub async fn control_client(addr: &str) -> ClusterControlClient<Channel> {
    ClusterControlClient::connect(addr.to_string())
        .await
        .unwrap()
}

pub async fn reconcile(addr: &str) -> ClusterPlan {
    let request = ReconcileClusterRequest {
        dry_run: false,
        collection: String::new(),
    };
    let mut c = control_client(addr).await;
    c.reconcile_cluster(request).await.unwrap().into_inner()
}

pub fn policy(rf: usize) -> ControlPolicy {
    ControlPolicy {
        lease_ms: 60_000,
        replication_factor: rf,
        split_rows: u64::MAX,
        merge_rows: 0,
        compact_segments: u32::MAX,
        compact_tombstone_ppm: 1_000_000,
        history_limit: 8,
    }
}

/// The role `node` holds for `shard` in `plan`.
pub fn role(plan: &ClusterPlan, shard: &str, node: &str) -> &'static str {
    let held = plan
        .replicas
        .iter()
        .find(|r| r.shard_id == shard && r.node_id == node);
    match held {
        Some(r) if r.role == ShardReplicaRole::Primary as i32 => "primary",
        Some(_) => "replica",
        None => "none",
    }
}

/// The reasons the plan refused its actions, joined.
pub fn refusals(plan: &ClusterPlan) -> String {
    let reasons: Vec<&str> = plan
        .refused_actions
        .iter()
        .map(|r| r.reason.as_str())
        .collect();
    reasons.join("\n")
}

/// Hash ranges for `n` shards (one or two).
pub fn ranges(n: usize) -> Vec<(u64, u64)> {
    match n {
        1 => vec![(0, u64::MAX)],
        _ => vec![(0, u64::MAX / 2), (u64::MAX / 2 + 1, u64::MAX)],
    }
}

/// Node a serving `shards` filled shards, with a plane of replication
/// factor `rf` and a coordinator publishing its routes.
pub struct Cluster {
    pub dir: TestDir,
    pub coordinator: CoordinatorServiceImpl,
    pub control: String,
    pub a: NodeAgent,
    pub addrs_a: Vec<String>,
    pub servers_a: Vec<tokio::task::AbortHandle>,
    pub nodes_a: Vec<NodeServiceImpl>,
}

pub async fn cluster(tag: &str, shards: usize, rf: usize, lease_a: u64) -> Cluster {
    let dir = tempdir(tag);
    let (mut addrs_a, mut servers_a, mut nodes_a) = (vec![], vec![], vec![]);
    for s in 0..shards {
        let mut config = shard_config(dir.join(format!("a{s}/shard")));
        config.slot_offset = (s as u64) * 1_000_000;
        let node = NodeServiceImpl::open(config, None).unwrap();
        let (addr, server) = serve_node(node.clone()).await;
        configure(&addr).await;
        fill(&addr).await;
        addrs_a.push(addr);
        servers_a.push(server.abort_handle());
        nodes_a.push(node);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs_a.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(1)
        .with_hot_topology(ranges(shards).into_iter().map(Some).collect())
        .unwrap();
    let plane = DurableControlPlane::open(dir.join("control.json"), policy(rf)).unwrap();
    let routes = coordinator.current_topology_routes();
    plane.bootstrap_topology(1, &routes).unwrap();
    let service = ClusterControlService::new(plane).with_coordinator(coordinator.clone());
    let control = serve_control(service).await;
    let served = (0..shards).map(|s| {
        let range = Some(ranges(shards)[s]);
        ServedShard::configured(
            format!("s{s}"),
            nodes_a[s].clone(),
            addrs_a[s].clone(),
            range,
        )
    });
    let config = agent_config("a", dir.join("a-data"), &control, &addrs_a[0], lease_a);
    let a = NodeAgent::new(config, served.collect());
    a.report_disk(DISK.0, DISK.1);
    a.register().await.unwrap();
    assert_eq!(a.report_all().await.unwrap(), shards);
    Cluster {
        dir,
        coordinator,
        control,
        a,
        addrs_a,
        servers_a,
        nodes_a,
    }
}

impl Cluster {
    /// A node `id` with no shard of its own, registered and serving
    /// whatever copies its data directory already holds.
    pub async fn placed_agent(&self, id: &str, lease: u64) -> NodeAgent {
        self.placed_agent_with(id, lease, Default::default()).await
    }

    /// [`Cluster::placed_agent`], whose calls to other nodes and to the plane
    /// go unanswered for at most what `keepalive` allows.
    pub async fn placed_agent_with(
        &self,
        id: &str,
        lease: u64,
        keepalive: pipestream_search::http2::Keepalive,
    ) -> NodeAgent {
        let data = self.dir.join(format!("{id}-data"));
        let mut config = agent_config(id, data, &self.control, &format!("http://{id}:1"), lease);
        config.keepalive = keepalive;
        let agent = NodeAgent::new(config, Vec::new());
        agent.report_disk(DISK.0, DISK.1);
        agent.register().await.unwrap();
        agent.open_placed().await.unwrap();
        agent
    }

    /// Reconcile and run `agent` until it has completed `n` copies.
    pub async fn copies(&self, agent: &NodeAgent, n: usize) {
        for _ in 0..10 {
            reconcile(&self.control).await;
            let _ = agent.run_once().await;
            self.a.report_all().await.unwrap();
            let _ = agent.run_once().await;
            agent.report_all().await.unwrap();
            if agent.stats().copies_completed.load(Ordering::Relaxed) as usize == n {
                return;
            }
        }
        panic!("the copies were not made");
    }

    /// Node a's processes stop answering; its lease then ends. Its addresses are
    /// free once this returns.
    pub async fn kill_a(&self) {
        self.servers_a.iter().for_each(|server| server.abort());
        for server in &self.servers_a {
            stop(server).await;
        }
    }

    /// Node a's server of shard `s` stops, as in [`stop`].
    pub async fn stop_server(&self, s: usize) {
        stop(&self.servers_a[s]).await;
    }

    /// The address the coordinator writes shard `s` to.
    pub fn route(&self, s: usize) -> String {
        self.coordinator.current_topology_routes()[s].addr.clone()
    }
}
