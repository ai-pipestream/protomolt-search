//! The control plane starts over with an empty state, or comes back from an
//! older backup: which of its plans decide the roles of the copies here.

use super::lead_tests::{started_again, two_copies};
use super::lifecycle_tests::channel_to;
use super::moves_tests::{on_record_as_primary, Move};
use super::split::retry_tests::add_rows;
use super::NodeAgent;
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::node_service_client::NodeServiceClient;
use crate::pb::{HealthRequest, ShardReplicaRole};

/// What the health of the shard at `agent` says of the plans it does not take.
async fn plan_refused(agent: &NodeAgent) -> String {
    let addr = agent.shard_addr("s0").unwrap();
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let health = client.health(HealthRequest {}).await.unwrap();
    health.into_inner().plan_refused
}

/// Whether a client can write a row to the shard at `agent`.
async fn takes_a_row(agent: &NodeAgent) -> bool {
    let addr = agent.shard_addr("s0").unwrap();
    add_rows(&addr, &["by a client".into()]).await.is_ok()
}

/// The plane makes many plans: after weeks of running, its revision is high.
async fn many_plans(it: &Move) {
    for _ in 0..40 {
        it.c.register().await.unwrap();
        it.a.register().await.unwrap();
    }
    it.a.report_all().await.unwrap();
    it.c.report_all().await.unwrap();
}

/// `a` and `c` follow a plane with an empty state from now on.
async fn a_new_plane(it: &Move) -> ClusterControlClient<tonic::transport::Channel> {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    });
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    for agent in [&it.a, &it.c] {
        *agent.inner.control.lock().unwrap() = Some(ClusterControlClient::new(plane.clone()));
        agent.register().await.unwrap();
        agent.report_all().await.unwrap();
    }
    ClusterControlClient::new(plane)
}

/// The roles were decided at a high revision. The operator starts a plane with
/// an empty state and forces `c` to be the primary. Within a round `c` takes
/// rows and `a` takes none, with no restart; an answer that the old plane sends
/// late changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plane_that_starts_over_empty_is_followed_within_a_round() {
    let it = two_copies("plane-anew").await;
    many_plans(&it).await;
    let old = it.plan().await;
    it.a.lead_by(&old).await.unwrap();
    it.c.settle_moves(&old).await.unwrap();
    assert!(takes_a_row(&it.a).await && !takes_a_row(&it.c).await);
    let mut control = a_new_plane(&it).await;
    on_record_as_primary(&mut control, "s0", "c").await;
    let new = control.get_cluster_plan(crate::pb::GetClusterPlanRequest::default());
    let new = new.await.unwrap().into_inner();
    assert!(new.control_revision < old.control_revision, "{new:?}");
    assert_ne!(new.control_history, old.control_history);
    it.c.lead_once().await.unwrap();
    let _ = it.a.run_once().await;
    assert!(takes_a_row(&it.c).await, "the forced copy takes rows");
    assert!(!takes_a_row(&it.a).await, "the copy given up takes none");
    // The old plane answers late.
    it.a.lead_by(&old).await.unwrap();
    it.c.settle_moves(&old).await.unwrap();
    assert!(takes_a_row(&it.c).await && !takes_a_row(&it.a).await);
    assert!(
        plan_refused(&it.a).await.is_empty(),
        "one late answer is no restore"
    );
    it.a.stop();
    it.ended();
}

/// The plane comes back from a backup older than the plan that decided the
/// roles. Its plans keep its state's id, and the agent follows none of them:
/// the log and the shard's health say so until the agent starts again. One late
/// answer alone says nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plane_restored_from_an_older_backup_is_followed_after_a_restart() {
    let it = two_copies("plane-restored").await;
    let older = it.plan().await;
    many_plans(&it).await;
    let now = it.plan().await;
    assert_eq!(older.control_history, now.control_history);
    it.c.settle_moves(&now).await.unwrap();
    it.c.settle_moves(&older).await.unwrap();
    assert_eq!(plan_refused(&it.c).await, "", "one late answer");
    for _ in 0..3 {
        it.c.settle_moves(&older).await.unwrap();
        let why = plan_refused(&it.c).await;
        assert!(why.contains("older backup"), "{why}");
        assert!(why.contains("Start the agent again"), "{why}");
    }
    let again = started_again(&it, &it.c).await;
    again.settle_moves(&older).await.unwrap();
    assert_eq!(plan_refused(&again).await, "");
    it.a.stop();
    again.stop();
    it.ended();
}

/// Plans of the restored plane are refused, and its health says so. Once the
/// plane sends a plan the agent follows again, the health says so no longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refusal_is_not_said_any_more_once_a_plan_is_taken() {
    let it = two_copies("plane-taken-again").await;
    let older = it.plan().await;
    many_plans(&it).await;
    let now = it.plan().await;
    it.c.settle_moves(&now).await.unwrap();
    for _ in 0..2 {
        it.c.settle_moves(&older).await.unwrap();
    }
    assert!(plan_refused(&it.c).await.contains("older backup"));
    it.c.settle_moves(&now).await.unwrap();
    assert_eq!(plan_refused(&it.c).await, "", "a plan is taken again");
    it.a.stop();
    it.ended();
}

/// A plan from a plane that names no state is followed by no agent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_without_a_state_id_decides_no_role() {
    let it = two_copies("plane-unnamed").await;
    let mut plan = it.plan().await;
    plan.control_history.clear();
    for _ in 0..2 {
        it.c.settle_moves(&plan).await.unwrap();
    }
    let why = plan_refused(&it.c).await;
    assert!(why.contains("names no control state"), "{why}");
    it.a.stop();
    it.ended();
}

/// `a` was the primary, `c` took over, and `a` heard of it and follows. `a`
/// starts again and has not reached the plane yet: it has rows of its own, and
/// takes none from clients.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_former_primary_that_starts_again_takes_no_rows() {
    let it = two_copies("plane-former").await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    it.a.register().await.unwrap();
    let _ = it.a.run_once().await;
    assert!(!takes_a_row(&it.a).await, "a follows");
    let placed = it.a.placed("s0").unwrap();
    assert!(placed.leads && !placed.open, "{placed:?}");
    let a = started_again(&it, &it.a).await;
    assert!(!takes_a_row(&a).await, "both nodes take writes");
    assert!(it.takes_writes().await, "c does");
    a.stop();
    it.ended();
}

/// The agent writes down the new state before its plan decides anything. It
/// starts again, and the old plane answers first: that plan decides nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_agent_that_starts_again_does_not_go_back_to_a_plane_it_has_left() {
    let it = two_copies("plane-left-restart").await;
    let old = it.plan().await;
    let mut control = a_new_plane(&it).await;
    on_record_as_primary(&mut control, "s0", "c").await;
    it.c.lead_once().await.unwrap();
    assert!(takes_a_row(&it.c).await);
    let c = started_again(&it, &it.c).await;
    *c.inner.control.lock().unwrap() = Some(control);
    c.register().await.unwrap();
    assert!(
        takes_a_row(&c).await,
        "c takes rows from its record, with a lease"
    );
    for _ in 0..2 {
        c.settle_moves(&old).await.unwrap();
    }
    assert!(takes_a_row(&c).await, "the old plane closed c");
    let why = plan_refused(&c).await;
    assert!(why.contains("has left"), "{why}");
    it.a.stop();
    c.stop();
    it.ended();
}

/// A new plane's first plan names no copy of `s0` yet: the agent follows the new
/// state from then on, and the role of `s0` stays as it is. A late plan of the
/// old plane that makes `c` the primary does not open it, though nothing of the
/// new state has decided the role of `s0`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plane_left_for_another_decides_no_shard_any_more() {
    let it = two_copies("plane-left-shard").await;
    // What the old plane would answer late: `c` is the primary.
    let mut c_leads = it.plan().await;
    c_leads.control_revision += 1;
    for copy in &mut c_leads.replicas {
        let role = match copy.node_id == "c" {
            true => ShardReplicaRole::Primary,
            false => ShardReplicaRole::Replica,
        };
        copy.role = role as i32;
    }
    let plane = DurableControlPlane::in_memory(ControlPolicy::default());
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    let mut control = ClusterControlClient::new(plane);
    let first = control.get_cluster_plan(crate::pb::GetClusterPlanRequest::default());
    let first = first.await.unwrap().into_inner();
    assert!(first.replicas.is_empty());
    it.c.settle_moves(&first).await.unwrap();
    it.c.lead_by(&first).await.unwrap();
    assert!(!takes_a_row(&it.c).await, "an empty plan changed the role");
    it.c.lead_by(&c_leads).await.unwrap();
    assert!(!takes_a_row(&it.c).await, "the old plane opened c");
    let c = started_again(&it, &it.c).await;
    c.lead_by(&c_leads).await.unwrap();
    assert!(
        !takes_a_row(&c).await,
        "the old plane opened c after a restart"
    );
    it.a.stop();
    c.stop();
    it.ended();
}

/// A plan from before `c` took over, as a plane restored from an older backup
/// sends it, orders `c` to copy, split or remove the shard that it leads now.
/// None of that starts: `c` keeps its one shard and takes rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_plan_starts_no_action_on_a_copy_decided_since() {
    use crate::pb::{PlacementAction, PlacementActionKind as Kind};
    let it = two_copies("plane-older-actions").await;
    let older = it.plan().await;
    many_plans(&it).await;
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    it.c.lead_once().await.unwrap();
    assert!(takes_a_row(&it.c).await, "c leads");
    for kind in [Kind::CopyReplica, Kind::SplitShard, Kind::DropReplica] {
        let action = PlacementAction {
            action_id: 77,
            kind: kind as i32,
            shard_id: "s0".into(),
            source_node_id: "a".into(),
            target_node_id: "c".into(),
            ..Default::default()
        };
        let mut plan = older.clone();
        plan.actions = vec![action.clone()];
        let done = it.c.carry_out(&action, &plan).await;
        let why = done.expect_err("an action of an older plan was carried out");
        assert!(why.contains("is not carried out"), "{kind:?}: {why}");
        assert_eq!(it.c.shard_ids(), ["s0"], "{kind:?}");
        assert!(takes_a_row(&it.c).await, "{kind:?}: c takes no rows");
    }
    it.a.stop();
    it.ended();
}
