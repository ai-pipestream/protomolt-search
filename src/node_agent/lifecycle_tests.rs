//! The lease loop's schedule, read off a plane reached over an in-memory
//! pipe under a paused clock: every wait is exact and nothing sleeps.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tonic::{Request, Response, Status};

use super::lifecycle::renew_interval;
use super::{NodeAgent, NodeAgentConfig};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::node::NodeConfig;
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::cluster_control_server::{ClusterControl, ClusterControlServer};
use crate::pb::{
    ClusterPlan, CompletePlacementActionRequest, DrainNodeRequest, GetClusterPlanRequest,
    NodeLease, PlanBalanceRequest, PlanBalanceResponse, ReconcileClusterRequest,
    RegisterNodeRequest, RenewNodeLeaseRequest, ReportShardRequest, RollbackClusterRequest,
};

/// A plane whose clock runs `ahead_ms` ahead of this host's. It grants
/// the scripted lease lengths in order, the last one from then on,
/// answers a renewal after `answer_after`, and notes when each renewal
/// arrived.
#[derive(Clone)]
struct ScriptedPlane {
    ahead_ms: i64,
    lengths: Arc<[u64]>,
    answer_after: Duration,
    grants: Arc<AtomicUsize>,
    renewed_at: Arc<Mutex<Vec<Instant>>>,
}

impl ScriptedPlane {
    fn new(ahead_ms: i64, lengths: &[u64]) -> Self {
        ScriptedPlane {
            ahead_ms,
            lengths: lengths.into(),
            answer_after: Duration::ZERO,
            grants: Arc::default(),
            renewed_at: Arc::default(),
        }
    }

    fn grant(&self, node_id: String) -> NodeLease {
        let nth = self.grants.fetch_add(1, Ordering::SeqCst);
        let lease_ms = self.lengths[nth.min(self.lengths.len() - 1)];
        let host_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        NodeLease {
            node_id,
            lease_token: 1,
            expires_unix_ms: (host_ms + self.ahead_ms) as u64 + lease_ms,
            control_revision: nth as u64 + 1,
            lease_ms,
        }
    }
}

type Plan = Result<Response<ClusterPlan>, Status>;

/// The answer to a call the lease loop never makes.
fn not_served<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented("not served by the scripted plane"))
}

#[tonic::async_trait]
impl ClusterControl for ScriptedPlane {
    async fn register_node(
        &self,
        request: Request<RegisterNodeRequest>,
    ) -> Result<Response<NodeLease>, Status> {
        Ok(Response::new(self.grant(request.into_inner().node_id)))
    }

    async fn renew_node_lease(
        &self,
        request: Request<RenewNodeLeaseRequest>,
    ) -> Result<Response<NodeLease>, Status> {
        self.renewed_at.lock().unwrap().push(Instant::now());
        tokio::time::sleep(self.answer_after).await;
        Ok(Response::new(self.grant(request.into_inner().node_id)))
    }

    async fn get_cluster_plan(&self, _: Request<GetClusterPlanRequest>) -> Plan {
        Ok(Response::new(ClusterPlan::default()))
    }

    async fn drain_node(&self, _: Request<DrainNodeRequest>) -> Plan {
        not_served()
    }

    async fn report_shard(&self, _: Request<ReportShardRequest>) -> Plan {
        not_served()
    }

    async fn complete_placement_action(&self, _: Request<CompletePlacementActionRequest>) -> Plan {
        not_served()
    }

    async fn reconcile_cluster(&self, _: Request<ReconcileClusterRequest>) -> Plan {
        not_served()
    }

    async fn rollback_cluster(&self, _: Request<RollbackClusterRequest>) -> Plan {
        not_served()
    }

    async fn plan_balance(
        &self,
        _: Request<PlanBalanceRequest>,
    ) -> Result<Response<PlanBalanceResponse>, Status> {
        not_served()
    }
}

/// A channel to `plane` over an in-memory pipe.
fn channel_to<P: ClusterControl>(plane: ClusterControlServer<P>) -> Channel {
    let (near, far) = tokio::io::duplex(64 * 1024);
    tokio::spawn(
        Server::builder()
            .add_service(plane)
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(far))),
    );
    let mut near = Some(near);
    Endpoint::from_static("http://plane.invalid").connect_with_connector_lazy(tower::service_fn(
        move |_: Uri| {
            let near = near.take();
            async move {
                near.map(TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("the pipe is already taken"))
            }
        },
    ))
}

fn data_dir(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target/tmp")
        .join(format!("lease_loop_{tag}_{}_{nanos}", std::process::id()))
}

/// An agent with no shards that asks for the plane's own lease length
/// and whose report and worker timers stay out of the test's window.
fn agent_over(channel: Channel, tag: &str) -> NodeAgent {
    let agent = NodeAgent::new(
        NodeAgentConfig {
            node_id: "a".into(),
            control_addr: "http://plane.invalid".into(),
            collection: String::new(),
            failure_domain: "rack-a".into(),
            data_dir: data_dir(tag),
            node_addr: "http://127.0.0.1:1".into(),
            advertise_host: "127.0.0.1".into(),
            replica_listen: "127.0.0.1:0".parse().unwrap(),
            lease_ms: 0,
            report_ms: 86_400_000,
            reconcile_ms: 86_400_000,
            lag_bound: 0,
            scan_parallel: 1,
            template: NodeConfig::default(),
            phrase_index: None,
            tls: None,
            max_message_bytes: crate::MAX_MESSAGE_BYTES,
        },
        Vec::new(),
    );
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(channel));
    agent
}

/// Run the agent's loops for `run_for` and stop them.
async fn run_loops(agent: &NodeAgent, run_for: Duration) {
    let (stop, shutdown) = watch::channel(false);
    let loops = agent.start(shutdown);
    tokio::time::sleep(run_for).await;
    stop.send(true).unwrap();
    for handle in loops {
        handle.await.unwrap();
    }
    let _ = std::fs::remove_dir_all(&agent.inner.config.data_dir);
}

/// When the plane saw each renewal, as whole milliseconds after the
/// agent started.
async fn renewal_times(plane: ScriptedPlane, tag: &str, run_for: Duration) -> Vec<u128> {
    let agent = agent_over(channel_to(ClusterControlServer::new(plane.clone())), tag);
    let started = Instant::now();
    run_loops(&agent, run_for).await;
    let renewed_at = plane.renewed_at.lock().unwrap();
    renewed_at
        .iter()
        .map(|at| at.duration_since(started).as_millis())
        .collect()
}

fn every(step_ms: u128, count: u128) -> Vec<u128> {
    (1..=count).map(|nth| nth * step_ms).collect()
}

#[test]
fn the_wait_is_a_third_of_the_granted_length_and_never_zero() {
    assert_eq!(renew_interval(15_000), Duration::from_secs(5));
    assert_eq!(renew_interval(1_000), Duration::from_millis(333));
    assert_eq!(renew_interval(300_000), Duration::from_secs(100));
    assert_eq!(renew_interval(0), Duration::from_millis(200));
}

/// The plane's clock 40 s ahead of the node's, level with it, 14 s
/// behind and 20 s behind: a 15 s lease is renewed every 5 s under all
/// four.
#[tokio::test(start_paused = true)]
async fn a_clock_offset_between_node_and_plane_does_not_move_the_renewals() {
    for (ahead_ms, tag) in [
        (40_000, "ahead40"),
        (0, "level"),
        (-14_000, "behind14"),
        (-20_000, "behind20"),
    ] {
        let plane = ScriptedPlane::new(ahead_ms, &[15_000]);
        let seen = renewal_times(plane, tag, Duration::from_secs(61)).await;
        assert_eq!(seen, every(5_000, 12), "plane clock {ahead_ms} ms ahead");
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_granted_length_sets_the_next_wait() {
    let plane = ScriptedPlane::new(0, &[15_000, 15_000, 6_000]);
    let seen = renewal_times(plane, "regrant", Duration::from_secs(17)).await;
    assert_eq!(seen, [5_000, 10_000, 12_000, 14_000, 16_000]);
}

#[tokio::test(start_paused = true)]
async fn a_slow_answer_does_not_stretch_the_gap() {
    let plane = ScriptedPlane {
        answer_after: Duration::from_secs(2),
        ..ScriptedPlane::new(0, &[15_000])
    };
    let seen = renewal_times(plane, "slow", Duration::from_secs(31)).await;
    assert_eq!(seen, every(5_000, 6));
}

/// The real plane states the length it granted, and an agent that asked
/// for none renews on it.
#[tokio::test(start_paused = true)]
async fn the_planes_policy_length_drives_an_agent_that_asked_for_none() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 15_000,
        ..Default::default()
    });
    let service = ClusterControlService::new(plane).into_server(crate::MAX_MESSAGE_BYTES);
    let agent = agent_over(channel_to(service), "policy");
    run_loops(&agent, Duration::from_secs(61)).await;
    let stats = agent.stats();
    assert_eq!(stats.registrations.load(Ordering::Relaxed), 1);
    assert_eq!(stats.renewals.load(Ordering::Relaxed), 12);
    assert_eq!(agent.lease().unwrap().lease_ms, 15_000);
}
