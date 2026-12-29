//! The `--control-reconcile-ms` timer on a coordinator whose listener
//! demands client certificates: the serving binary over real TLS. The timer is
//! the process acting on its own state, so it reconciles without a
//! certificate and without counting as a `ReconcileCluster` call, while
//! the same call from the network still needs membership.

#[path = "common/dir.rs"]
mod dir;
#[path = "common/held_port.rs"]
mod held_port;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::search_service_client::SearchServiceClient;
use pipestream_search::pb::{
    ClusterHealthRequest, ClusterHealthResponse, ClusterNodeState, ClusterPlan,
    GetClusterPlanRequest, LogPosition, NodeCapacity, ReconcileClusterRequest, RegisterNodeRequest,
    ReportShardRequest, ShardReplicaRole, ShardReplicaState,
};
use pipestream_search::security::ClientTls;
use pipestream_search::test_support::ForkGuarded;
use tonic::transport::{Channel, Endpoint};
use tonic::Code;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
/// The lease of the node that goes silent: twice the shortest the control
/// plane grants, so a loaded host still gets both nodes joined inside it.
const SILENT_LEASE_MS: u64 = 2_000;
const PRIMARY: &str = "https://127.0.0.1:9";
const REPLICA: &str = "https://127.0.0.1:10";

fn cert(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/certs")
        .join(name)
}

fn client_tls(identity: Option<(&str, &str)>) -> ClientTls {
    let pem = |name: &str| std::fs::read(cert(name)).unwrap();
    ClientTls {
        ca_pem: pem("ca.pem"),
        identity_pem: identity.map(|(cert, key)| (pem(cert), pem(key))),
        domain: Some("localhost".to_string()),
    }
}

fn channel(addr: &str, tls: &ClientTls) -> Channel {
    let endpoint = Endpoint::from_shared(addr.to_string()).unwrap();
    pipestream_search::security::apply_client_tls(endpoint, Some(tls))
        .unwrap()
        .connect_lazy()
}

/// The coordinator process, killed on drop so a failed assertion leaves
/// nothing running.
struct Coordinator {
    child: Child,
    stderr: PathBuf,
}

impl Coordinator {
    /// A coordinator with cluster control whose listener verifies client
    /// certificates and whose reconcile timer ticks every 50 ms.
    fn spawn(dir: &Path, listen: u16, metrics: u16) -> Self {
        let shard_map = dir.join("shards.toml");
        std::fs::write(
            &shard_map,
            format!(
                "generation = 1\n[[shards]]\naddr = \"127.0.0.1:9\"\nhash_lo = 0\nhash_hi = {}\n",
                u64::MAX
            ),
        )
        .unwrap();
        let stderr = dir.join("coordinator.stderr");
        let flag = |name: &str, path: PathBuf| format!("--{name}={}", path.display());
        let mut command = Command::new(BIN);
        command
            .arg("--role=coordinator")
            .arg(format!("--coord-listen=127.0.0.1:{listen}"))
            .arg(format!("--metrics-listen=127.0.0.1:{metrics}"))
            .arg(flag("shard-map", shard_map))
            .arg(flag("control-state", dir.join("control.json")))
            .arg("--control-reconcile-ms=50")
            .arg(flag("tls-cert", cert("server.pem")))
            .arg(flag("tls-key", cert("server.key.pem")))
            .arg(flag("tls-client-ca", cert("ca.pem")))
            .arg(flag("tls-ca", cert("ca.pem")))
            .arg(flag("tls-client-cert", cert("client.pem")))
            .arg(flag("tls-client-key", cert("client.key.pem")))
            .arg("--tls-domain=localhost")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap());
        // The child's configuration is its flags alone.
        for (key, _) in std::env::vars() {
            if key.starts_with("PIPESTREAM_SEARCH_") {
                command.env_remove(key);
            }
        }
        let child = command.spawn_guarded().expect("spawn pipestream-search");
        Self { child, stderr }
    }

    fn stderr(&self) -> String {
        std::fs::read_to_string(&self.stderr).unwrap_or_default()
    }

    /// Fail with the child's stderr when it is no longer running.
    fn assert_running(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!("the coordinator exited ({status}): {}", self.stderr());
        }
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The cluster plan as a member reads it, polled until `done` accepts it.
async fn plan_when(
    coordinator: &mut Coordinator,
    member: &mut ClusterControlClient<Channel>,
    what: &str,
    done: impl Fn(&ClusterPlan) -> bool,
) -> ClusterPlan {
    let give_up = Instant::now() + Duration::from_secs(30);
    loop {
        coordinator.assert_running();
        let read = member.get_cluster_plan(GetClusterPlanRequest::default());
        let last = match read.await {
            Ok(plan) if done(plan.get_ref()) => return plan.into_inner(),
            Ok(plan) => format!("{:?}", plan.into_inner()),
            Err(status) => status.to_string(),
        };
        assert!(
            Instant::now() < give_up,
            "{what}; last answer: {last}; coordinator stderr: {}",
            coordinator.stderr()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The live coordinator's health once it serves `generation` or later. A
/// tick saves the plan before it publishes it, so a plan read in between
/// is one step ahead of the coordinator.
async fn live_at(
    coordinator: &mut Coordinator,
    member: Channel,
    generation: u64,
) -> ClusterHealthResponse {
    let mut search = SearchServiceClient::new(member);
    let give_up = Instant::now() + Duration::from_secs(30);
    loop {
        coordinator.assert_running();
        let health = search
            .cluster_health(ClusterHealthRequest::default())
            .await
            .unwrap()
            .into_inner();
        if health.topology_generation >= generation {
            return health;
        }
        assert!(
            Instant::now() < give_up,
            "generation {generation} was planned but never published; live {}; \
             coordinator stderr: {}",
            health.topology_generation,
            coordinator.stderr()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Register `node_id` at `addr` and report its ready copy of the one
/// shard; the plan that report produced. Nothing renews the lease
/// afterwards.
async fn join(
    member: &mut ClusterControlClient<Channel>,
    node_id: &str,
    addr: &str,
    role: ShardReplicaRole,
    lease_ms: u64,
) -> ClusterPlan {
    let lease = member
        .register_node(RegisterNodeRequest {
            node_id: node_id.into(),
            addr: addr.into(),
            capacity: Some(NodeCapacity {
                disk_bytes: 1_000,
                failure_domain: format!("az-{node_id}"),
                ..Default::default()
            }),
            lease_ms,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    member
        .report_shard(ReportShardRequest {
            node_id: node_id.into(),
            lease_token: lease.lease_token,
            number: 1,
            replica: Some(ShardReplicaState {
                shard_id: "s0".into(),
                generation: 7,
                hash_hi: u64::MAX,
                rows: 10,
                role: role as i32,
                ready: true,
                scoring_fingerprint: "score-v1".into(),
                analysis_fingerprint: "analysis-v1".into(),
                immutable_segments: 1,
                // Both copies at the same log position: the replica holds
                // every write the primary acknowledged, so it may be promoted.
                log_position: Some(LogPosition {
                    wal_generation: 1,
                    clock: 10,
                    log_id: "silent-log".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
}

/// `turbovec_requests_total{rpc="reconcile_cluster"}` on the metrics page.
fn reconcile_rpc_arrivals(metrics: u16) -> u64 {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", metrics)).unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: metrics\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut page = String::new();
    stream.read_to_string(&mut page).unwrap();
    let row = "turbovec_requests_total{rpc=\"reconcile_cluster\"} ";
    page.lines()
        .find_map(|line| line.strip_prefix(row))
        .unwrap_or_else(|| panic!("no reconcile_cluster arrivals row on the metrics page: {page}"))
        .trim()
        .parse()
        .unwrap()
}

/// Whether the timer has expired the primary, promoted the replica into
/// the published route and moved the topology past `served`.
fn promoted_past(served: u64) -> impl Fn(&ClusterPlan) -> bool {
    move |plan| {
        let state_of = |id: &str| plan.nodes.iter().find(|node| node.node_id == id).unwrap();
        state_of("silent").state == ClusterNodeState::Expired as i32
            && state_of("kept").state == ClusterNodeState::Active as i32
            && plan.topology_generation > served
            && plan.topology.len() == 1
            && plan.topology[0].addr == REPLICA
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reconcile_timer_works_on_a_coordinator_that_demands_client_certificates() {
    let dir = dir::tempdir("reconcile");
    // Held until the test ends: the coordinator binds them by number.
    let (held_listen, held_metrics) = (held_port::hold(), held_port::hold());
    let (listen, metrics) = (held_listen.addr.port(), held_metrics.addr.port());
    let mut coordinator = Coordinator::spawn(&dir, listen, metrics);
    let addr = format!("https://127.0.0.1:{listen}");
    let member_channel = channel(&addr, &client_tls(Some(("client.pem", "client.key.pem"))));
    let mut member = ClusterControlClient::new(member_channel.clone());
    plan_when(&mut coordinator, &mut member, "never served", |_| true).await;

    // The primary's node is heard from once; the replica's lease outlives
    // the test. After these two joins the test only reads plans, so only
    // the timer can notice the primary's lease run out.
    let (primary, replica) = (ShardReplicaRole::Primary, ShardReplicaRole::Replica);
    join(&mut member, "silent", PRIMARY, primary, SILENT_LEASE_MS).await;
    let joined = join(&mut member, "kept", REPLICA, replica, 60_000).await;
    assert_eq!(joined.topology[0].addr, PRIMARY, "{joined:?}");
    assert_eq!(joined.topology[0].replica, REPLICA, "{joined:?}");
    let served = joined.topology_generation;

    let plan = plan_when(
        &mut coordinator,
        &mut member,
        "the reconcile timer never promoted the replica of the silent primary",
        promoted_past(served),
    )
    .await;
    // The promotion is published: the live coordinator fans out under it.
    let live = live_at(&mut coordinator, member_channel, plan.topology_generation).await;
    assert_eq!(live.topology_generation, plan.topology_generation);
    assert_eq!(live.targets[0].addr, REPLICA);

    // The timer is not a ReconcileCluster call.
    assert_eq!(reconcile_rpc_arrivals(metrics), 0);

    // From the network the same step still needs a client certificate.
    let mut anonymous = ClusterControlClient::new(channel(&addr, &client_tls(None)));
    let refused = anonymous
        .reconcile_cluster(ReconcileClusterRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unauthenticated);
    assert!(
        refused.message().contains("not membership"),
        "{}",
        refused.message()
    );
    assert_eq!(reconcile_rpc_arrivals(metrics), 1);
}
