//! The `--control-reconcile-ms` timer on a coordinator whose listener
//! demands client certificates: the serving binary over real TLS. The timer is
//! the process acting on its own state, so it reconciles without a
//! certificate and without counting as a `ReconcileCluster` call, while
//! the same call from the network still needs membership.

#[path = "common/dir.rs"]
mod dir;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::pb::cluster_control_client::ClusterControlClient;
use pipestream_search::pb::{
    ClusterNodeState, ClusterPlan, GetClusterPlanRequest, ReconcileClusterRequest,
    RegisterNodeRequest,
};
use pipestream_search::security::ClientTls;
use pipestream_search::test_support::ForkGuarded;
use tonic::transport::{Channel, Endpoint};
use tonic::Code;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
/// The shortest lease the control plane grants.
const LEASE_MS: u64 = 1_000;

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

fn control_client(addr: &str, tls: &ClientTls) -> ClusterControlClient<Channel> {
    let endpoint = Endpoint::from_shared(addr.to_string()).unwrap();
    let endpoint = pipestream_search::security::apply_client_tls(endpoint, Some(tls)).unwrap();
    ClusterControlClient::new(endpoint.connect_lazy())
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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
            Ok(plan) => format!("{:?}", plan.into_inner().nodes),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reconcile_timer_expires_leases_on_a_coordinator_that_demands_client_certificates() {
    let dir = dir::tempdir("reconcile");
    let (listen, metrics) = (free_port(), free_port());
    let mut coordinator = Coordinator::spawn(&dir, listen, metrics);
    let addr = format!("https://127.0.0.1:{listen}");
    let mut member = control_client(&addr, &client_tls(Some(("client.pem", "client.key.pem"))));
    plan_when(&mut coordinator, &mut member, "never served", |_| true).await;

    // A node registers and is never heard from again. Nobody else calls
    // the control plane, so only the timer can notice its lease run out.
    member
        .register_node(RegisterNodeRequest {
            node_id: "silent".into(),
            addr: "https://127.0.0.1:9".into(),
            lease_ms: LEASE_MS,
            ..Default::default()
        })
        .await
        .unwrap();
    let plan = plan_when(
        &mut coordinator,
        &mut member,
        "the reconcile timer never expired the silent node's lease",
        |plan| {
            plan.nodes
                .iter()
                .any(|node| node.state == ClusterNodeState::Expired as i32)
        },
    )
    .await;
    assert_eq!(plan.nodes.len(), 1);
    assert_eq!(plan.nodes[0].node_id, "silent");

    // The timer is not a ReconcileCluster call.
    assert_eq!(reconcile_rpc_arrivals(metrics), 0);

    // From the network the same step still needs a client certificate.
    let mut anonymous = control_client(&addr, &client_tls(None));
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
