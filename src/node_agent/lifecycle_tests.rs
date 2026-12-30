//! The lease loop's schedule, read off a plane reached over an in-memory
//! pipe under a paused clock: every wait is exact and nothing sleeps.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::transport::server::Router;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use tonic::{Code, Request, Response, Status};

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
    ShardReplicaState,
};

mod slow_answers;

type Meanwhile = Box<dyn FnOnce() + Send>;

/// A plane whose clock runs `ahead_ms` ahead of this host's. It grants
/// the scripted lease lengths in order, the last one from then on,
/// answers a registration after `register_after`, a renewal after
/// `answer_after` and a plan read after `plan_after`, is unavailable to
/// the first `unavailable` registrations, fails the renewal numbered in
/// `failed` with the code beside it, and notes when each renewal arrived.
/// Each plan read takes the next of `plans`, and an empty plan after them.
/// It notes each `completed` action and each `reported` copy, and refuses to
/// take a copy of the shards in `refused`.
#[derive(Clone)]
pub(super) struct ScriptedPlane {
    ahead_ms: i64,
    lengths: Arc<[u64]>,
    register_after: Duration,
    answer_after: Duration,
    plan_after: Duration,
    pub(super) unavailable: usize,
    pub(super) failed: Option<(usize, Code)>,
    /// The lease that each registration and renewal says the node goes by.
    pub(super) heard: Arc<Mutex<Vec<u64>>>,
    grants: Arc<AtomicUsize>,
    registrations: Arc<AtomicUsize>,
    renewed_at: Arc<Mutex<Vec<Instant>>>,
    pub(super) plans: Arc<Mutex<VecDeque<ClusterPlan>>>,
    pub(super) completed: Arc<Mutex<Vec<u64>>>,
    pub(super) reported: Arc<Mutex<Vec<ShardReplicaState>>>,
    pub(super) refused: &'static [&'static str],
    /// The next report finds that the lease has ended, and this happens meanwhile.
    pub(super) ends_the_lease: Arc<Mutex<Option<Meanwhile>>>,
}

impl ScriptedPlane {
    pub(super) fn new(ahead_ms: i64, lengths: &[u64]) -> Self {
        ScriptedPlane {
            ahead_ms,
            lengths: lengths.into(),
            register_after: Duration::ZERO,
            answer_after: Duration::ZERO,
            plan_after: Duration::ZERO,
            unavailable: 0,
            failed: None,
            heard: Arc::default(),
            grants: Arc::default(),
            registrations: Arc::default(),
            renewed_at: Arc::default(),
            plans: Arc::default(),
            completed: Arc::default(),
            reported: Arc::default(),
            refused: &[],
            ends_the_lease: Arc::default(),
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
            write_grants: Vec::new(),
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
        if self.registrations.fetch_add(1, Ordering::SeqCst) < self.unavailable {
            return Err(Status::unavailable("not yet"));
        }
        tokio::time::sleep(self.register_after).await;
        let request = request.into_inner();
        self.heard.lock().unwrap().push(request.grants_revision);
        Ok(Response::new(self.grant(request.node_id)))
    }

    async fn renew_node_lease(
        &self,
        request: Request<RenewNodeLeaseRequest>,
    ) -> Result<Response<NodeLease>, Status> {
        let nth = {
            let mut renewed_at = self.renewed_at.lock().unwrap();
            renewed_at.push(Instant::now());
            renewed_at.len() - 1
        };
        tokio::time::sleep(self.answer_after).await;
        if let Some((_, code)) = self.failed.filter(|(failed, _)| *failed == nth) {
            return Err(Status::new(code, "scripted"));
        }
        let request = request.into_inner();
        self.heard.lock().unwrap().push(request.grants_revision);
        Ok(Response::new(self.grant(request.node_id)))
    }

    async fn get_cluster_plan(&self, _: Request<GetClusterPlanRequest>) -> Plan {
        tokio::time::sleep(self.plan_after).await;
        let plan = self.plans.lock().unwrap().pop_front();
        Ok(Response::new(plan.unwrap_or_default()))
    }

    async fn drain_node(&self, _: Request<DrainNodeRequest>) -> Plan {
        not_served()
    }

    async fn report_shard(&self, request: Request<ReportShardRequest>) -> Plan {
        let replica = request.into_inner().replica.unwrap();
        if let Some(happens) = self.ends_the_lease.lock().unwrap().take() {
            happens();
            return Err(Status::failed_precondition("the lease has ended"));
        }
        if self.refused.contains(&replica.shard_id.as_str()) {
            return Err(Status::invalid_argument("scripted"));
        }
        self.reported.lock().unwrap().push(replica);
        Ok(Response::new(ClusterPlan::default()))
    }

    async fn complete_placement_action(
        &self,
        request: Request<CompletePlacementActionRequest>,
    ) -> Plan {
        let action_id = request.into_inner().action_id;
        self.completed.lock().unwrap().push(action_id);
        Ok(Response::new(ClusterPlan::default()))
    }

    async fn reconcile_cluster(&self, _: Request<ReconcileClusterRequest>) -> Plan {
        not_served()
    }

    async fn rollback_cluster(&self, _: Request<RollbackClusterRequest>) -> Plan {
        not_served()
    }

    async fn force_promote_replica(
        &self,
        _: Request<crate::pb::ForcePromoteReplicaRequest>,
    ) -> Plan {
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
pub(super) fn channel_to<P: ClusterControl>(plane: ClusterControlServer<P>) -> Channel {
    channel_over(Server::builder().add_service(plane))
}

pub(super) fn channel_over(services: Router) -> Channel {
    let (near, far) = tokio::io::duplex(64 * 1024);
    let far = tokio_stream::once(Ok::<_, std::io::Error>(far));
    tokio::spawn(services.serve_with_incoming(far));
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
pub(super) fn agent_over(channel: Channel, tag: &str) -> NodeAgent {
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
            keepalive: Default::default(),
        },
        Vec::new(),
    );
    *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(channel));
    agent
}

fn remove_data_dir(agent: &NodeAgent) {
    let _ = std::fs::remove_dir_all(&agent.inner.config.data_dir);
}

/// Wait for the loops, which must end without any more time passing:
/// a loop that outlives its shutdown fails here, at an hour's virtual
/// deadline if it never ends.
async fn ended_now(loops: Vec<tokio::task::JoinHandle<()>>) {
    let stopped = Instant::now();
    for handle in loops {
        tokio::time::timeout(Duration::from_secs(3_600), handle)
            .await
            .expect("a loop outlived shutdown")
            .unwrap();
    }
    assert_eq!(Instant::now(), stopped, "a loop ended late");
}

/// Run the agent's loops for `run_for` and stop them.
pub(super) async fn run_loops(agent: &NodeAgent, run_for: Duration) {
    let (stop, shutdown) = watch::channel(false);
    let loops = agent.start(shutdown).unwrap();
    tokio::time::sleep(run_for).await;
    stop.send(true).unwrap();
    ended_now(loops).await;
    remove_data_dir(agent);
}

/// When the plane saw each renewal, as whole milliseconds after the
/// agent started.
async fn renewal_times(plane: &ScriptedPlane, tag: &str, run_for: Duration) -> Vec<u128> {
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
fn the_wait_is_a_third_of_the_granted_length_and_at_least_the_floor() {
    assert_eq!(renew_interval(15_000), Duration::from_secs(5));
    assert_eq!(renew_interval(1_000), Duration::from_millis(333));
    assert_eq!(renew_interval(300_000), Duration::from_secs(100));
    assert_eq!(renew_interval(300), Duration::from_millis(200));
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
        let seen = renewal_times(&plane, tag, Duration::from_secs(61)).await;
        assert_eq!(seen, every(5_000, 12), "plane clock {ahead_ms} ms ahead");
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_granted_length_sets_the_next_wait() {
    let plane = ScriptedPlane::new(0, &[15_000, 15_000, 6_000]);
    let seen = renewal_times(&plane, "regrant", Duration::from_secs(17)).await;
    assert_eq!(seen, [5_000, 10_000, 12_000, 14_000, 16_000]);
}

#[tokio::test(start_paused = true)]
async fn a_slow_answer_does_not_stretch_the_gap() {
    let plane = ScriptedPlane {
        answer_after: Duration::from_secs(2),
        ..ScriptedPlane::new(0, &[15_000])
    };
    let seen = renewal_times(&plane, "slow", Duration::from_secs(29)).await;
    assert_eq!(seen, every(5_000, 5));
}

/// The plane takes 3 s to answer the registration. The first renewal is
/// timed from when the registration was sent, not from its answer.
#[tokio::test(start_paused = true)]
async fn a_slow_registration_answer_comes_out_of_the_first_wait() {
    let plane = ScriptedPlane {
        register_after: Duration::from_secs(3),
        ..ScriptedPlane::new(0, &[15_000])
    };
    let seen = renewal_times(&plane, "slowregister", Duration::from_secs(11)).await;
    assert_eq!(seen, [5_000, 10_000]);
}

/// The first registration fails and the second, a second later, is
/// granted. The first renewal is timed from the granted one.
#[tokio::test(start_paused = true)]
async fn a_retried_registration_times_the_first_wait_from_the_granted_attempt() {
    let plane = ScriptedPlane {
        unavailable: 1,
        ..ScriptedPlane::new(0, &[15_000])
    };
    let seen = renewal_times(&plane, "retried", Duration::from_secs(12)).await;
    assert_eq!(seen, [6_000, 11_000]);
    assert_eq!(plane.registrations.load(Ordering::SeqCst), 2);
}

/// The answer to the registration takes 12 s, and the lease can have begun before
/// that. The first renewal is already due when the lease loop starts, and goes out
/// then.
#[tokio::test(start_paused = true)]
async fn a_slow_registration_comes_out_of_the_first_wait() {
    let plane = ScriptedPlane {
        register_after: Duration::from_secs(12),
        ..ScriptedPlane::new(0, &[15_000])
    };
    let seen = renewal_times(&plane, "slowstart", Duration::from_secs(23)).await;
    assert_eq!(seen, [12_000, 17_000, 22_000]);
}

/// The plane refuses the first renewal as expired. The node registers
/// again in the same instant and waits on the lease that returns.
#[tokio::test(start_paused = true)]
async fn a_refused_renewal_registers_again_and_waits_on_the_new_lease() {
    let plane = ScriptedPlane {
        failed: Some((0, Code::FailedPrecondition)),
        ..ScriptedPlane::new(0, &[15_000, 6_000])
    };
    let seen = renewal_times(&plane, "refused", Duration::from_secs(10)).await;
    assert_eq!(seen, [5_000, 7_000, 9_000]);
    assert_eq!(plane.registrations.load(Ordering::SeqCst), 2);
}

/// Shutdown arrives while the node still waits for its registration, and
/// the first renewal is already due when the lease loop starts. A stopping
/// node does not send it.
#[tokio::test(start_paused = true)]
async fn a_node_stopped_during_a_slow_start_sends_no_renewal() {
    let plane = ScriptedPlane {
        register_after: Duration::from_secs(12),
        ..ScriptedPlane::new(0, &[15_000])
    };
    let served = ClusterControlServer::new(plane.clone());
    let agent = agent_over(channel_to(served), "stoppedstarting");
    let (stop, shutdown) = watch::channel(false);
    let loops = agent.start(shutdown).unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    stop.send(true).unwrap();
    for handle in loops {
        handle.await.unwrap();
    }
    assert!(plane.renewed_at.lock().unwrap().is_empty());
    remove_data_dir(&agent);
}

/// The plane is unavailable to the second renewal. The node keeps its lease, but its
/// shards take no more writes when that ends. So it tries again a second after it
/// sent the attempt that failed, or at once when that took longer, and goes on with
/// the 6 s length that the first renewal was granted.
#[tokio::test(start_paused = true)]
async fn a_failed_renewal_is_tried_again_after_a_second() {
    for (answer_after, expected) in [
        (1, [5_000, 7_000, 8_000, 10_000]),
        (1_500, [5_000, 7_000, 8_500, 10_500]),
    ] {
        let plane = ScriptedPlane {
            answer_after: Duration::from_millis(answer_after),
            failed: Some((1, Code::Unavailable)),
            ..ScriptedPlane::new(0, &[15_000, 6_000])
        };
        let tag = format!("failed-{answer_after}");
        let seen = renewal_times(&plane, &tag, Duration::from_millis(12_250)).await;
        assert_eq!(seen[..4], expected);
        assert_eq!(plane.registrations.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_dropped_shutdown_sender_ends_the_loops() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane)), "dropped");
    let (stop, shutdown) = watch::channel(false);
    let loops = agent.start(shutdown).unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    drop(stop);
    ended_now(loops).await;
    remove_data_dir(&agent);
}

/// A lease with no length is not taken: a registration fails and no
/// lease is held; a renewal fails and the held lease stays.
#[tokio::test(start_paused = true)]
async fn a_lease_that_states_no_length_is_not_taken() {
    let unstated = ScriptedPlane::new(0, &[0]);
    let agent = agent_over(channel_to(ClusterControlServer::new(unstated)), "nolength");
    let refusal = agent.register().await.unwrap_err();
    assert!(refusal.contains("states no length"), "{refusal}");
    assert!(agent.lease().is_none());
    remove_data_dir(&agent);

    let lapsing = ScriptedPlane::new(0, &[15_000, 0]);
    let agent = agent_over(channel_to(ClusterControlServer::new(lapsing)), "lapsing");
    agent.register().await.unwrap();
    let refusal = agent.renew().await.unwrap_err();
    assert!(refusal.contains("states no length"), "{refusal}");
    assert_eq!(agent.lease().unwrap().lease_ms, 15_000);
    assert_eq!(agent.stats().renewals.load(Ordering::Relaxed), 0);
    remove_data_dir(&agent);
}

/// The real plane's statement of its policy length reaches an agent that
/// asked for none, and the agent renews on it.
#[tokio::test(start_paused = true)]
async fn the_real_planes_policy_length_reaches_an_agent_that_asked_for_none() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 15_000,
        ..Default::default()
    })
    .with_a_still_clock();
    let service = ClusterControlService::new(plane).into_server(crate::MAX_MESSAGE_BYTES);
    let agent = agent_over(channel_to(service), "policy");
    run_loops(&agent, Duration::from_secs(61)).await;
    let stats = agent.stats();
    assert_eq!(stats.registrations.load(Ordering::Relaxed), 1);
    assert_eq!(stats.renewals.load(Ordering::Relaxed), 12);
    assert_eq!(agent.lease().unwrap().lease_ms, 15_000);
}
