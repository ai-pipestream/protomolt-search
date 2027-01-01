//! Which copy of a shard takes the rows of clients, and what becomes of one that
//! has taken some and is no longer the primary.

use super::closed_tests::over;
use super::lifecycle_tests::channel_to;
use super::moves_tests::{lose, on_record_as_primary, Move, Writes};
use super::split::retry_tests::{add_rows, agent_with, directory, filled, ROWS};
use super::{NodeAgent, PlacedShard, ServedShard};
use crate::control_plane::{ClusterControlService, ControlPolicy, DurableControlPlane};
use crate::pb::cluster_control_client::ClusterControlClient;
use crate::pb::{ClusterPlan, DrainNodeRequest, PlacementActionKind, ShardReplicaRole};

/// `a` has the shard, and `c` a copy of it.
pub(super) async fn two_copies(tag: &str) -> std::sync::Arc<Move> {
    let it = Move::to_come(tag, Writes::AsRouted, 2).await;
    it.c.set_before_complete(None);
    it.a.report_all().await.unwrap();
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "a");
    it
}

/// A client with an old route writes to the shard at `agent`.
pub(super) async fn refusal(agent: &NodeAgent) -> String {
    let addr = agent.shard_addr("s0").unwrap();
    let refused = add_rows(&addr, &["by an old route".into()]).await;
    refused.unwrap_err().message().to_string()
}

/// The node starts again, and has not reached the plane yet.
pub(super) async fn started_again(it: &Move, agent: &NodeAgent) -> NodeAgent {
    // Another test can take the port in between.
    let any_port = |placed: &mut PlacedShard| placed.port = 0;
    agent.update_placed("s0", any_port).unwrap();
    let shard = agent.shards().remove("s0").unwrap();
    shard.stop().await;
    let again = over(it.plane.clone(), agent.inner.config.clone());
    assert_eq!(again.open_placed().await.unwrap(), ["s0"]);
    again
}

/// A row that only a copy has goes with it. So a copy takes none until its node
/// knows that it is the primary, and it gets those of the primary all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_takes_rows_from_clients_once_it_is_the_primary() {
    let it = two_copies("copy-leads").await;
    let why = "another node has the primary copy of the shard";
    assert!(refusal(&it.c).await.contains(why));
    assert!(it.takes_writes().await);
    it.c.run_once().await.unwrap();
    let c = started_again(&it, &it.c).await;
    assert!(refusal(&c).await.contains(why));

    it.lose(&it.a).await;
    assert_eq!(it.primary().await, "c");
    assert!(refusal(&c).await.contains(why));
    c.register().await.unwrap();
    c.run_once().await.unwrap();
    assert!(c.placed("s0").unwrap().leads);
    let c = started_again(&it, &c).await;
    assert!(refusal(&c).await.contains("has no lease"));
    c.register().await.unwrap();
    let addr = c.shard_addr("s0").unwrap();
    add_rows(&addr, &["to the primary".into()]).await.unwrap();
    c.stop();
    it.ended();
}

/// `a` is lost and `c` takes over; `a` is back and follows `c`. A plan read
/// before, in which `a` was the primary, does not let clients write to `a` again:
/// the lead loop can have read it before the worker set the role by a newer one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_older_than_the_role_does_not_let_a_former_primary_lead() {
    let it = two_copies("older-plan").await;
    let before = it.plan().await;
    assert!(it.a.is_primary_of("s0", &before));
    it.lose(&it.a).await;
    it.c.run_once().await.unwrap();
    assert_eq!(it.primary().await, "c");
    it.a.register().await.unwrap();
    let _ = it.a.run_once().await;
    let why = "another node has the primary copy of the shard";
    assert!(refusal(&it.a).await.contains(why));
    it.a.lead_by(&before).await.unwrap();
    assert!(refusal(&it.a).await.contains(why));
    // The plan of now leaves it so too.
    it.a.lead_once().await.unwrap();
    assert!(refusal(&it.a).await.contains(why));
    it.a.stop();
    it.ended();
}

/// `a` has given the shard to `c`, gets a copy again and gives up on it. A client
/// with the route of the first days writes to `a` in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_had_the_shard_once_takes_no_rows_for_its_new_copy() {
    let it = Move::begun("old-route", Writes::AsRouted).await;
    it.done().await;
    it.a.register().await.unwrap();
    let mut control = it.control();
    let emptied = DrainNodeRequest {
        node_id: "c".into(),
        lease_token: it.c.lease().unwrap().lease_token,
        collection: String::new(),
    };
    control.drain_node(emptied).await.unwrap();
    it.a.run_once().await.unwrap();
    let is_copy = |plan: &ClusterPlan| plan.replicas.iter().any(|copy| copy.node_id == "a");
    assert!(is_copy(&it.plan().await));
    assert_eq!(it.primary().await, "c");
    assert!(refusal(&it.a)
        .await
        .contains("another node has the primary"));

    // It is over with `c`, which has every row until then.
    it.c.register().await.unwrap();
    assert!(it.takes_writes().await);
    for agent in [&it.a, &it.c].repeat(3) {
        let _ = agent.run_once().await;
    }
    assert_eq!(it.moved().await, *it.taken.lock().unwrap());
    it.a.stop();
    it.ended();
}

/// `a` was lost for a while, `c` took over and got a row, and then `c` was lost and
/// an operator made `a` the primary again, giving up that row: the plane does not
/// promote a copy that lacks a write. So `c` has a row of its own, also when both
/// count as many, and the log of `a` alone does not make its copy whole. Neither
/// does an image of `a` go over it when `a` is emptied: that row is on no other
/// node, so the drain waits for an operator to give the copy up, and the plan says
/// so (`old_copy_tests` follows that way out).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_was_the_primary_keeps_what_the_primary_lacks() {
    for rows_since in [1, 0] {
        let it = two_copies(&format!("to-and-fro-{rows_since}")).await;
        it.lose(&it.a).await;
        it.c.run_once().await.unwrap();
        assert_eq!(it.primary().await, "c");
        assert!(it.takes_writes().await);
        it.a.register().await.unwrap();
        it.a.report_all().await.unwrap();
        it.lose(&it.c).await;
        // It lacks that row, so only an operator can have it take over.
        on_record_as_primary(&mut it.control(), "s0", "a").await;
        it.a.renew().await.unwrap();
        assert_eq!(it.primary().await, "a");
        it.a.settle_moves(&it.plan().await).await.unwrap();
        it.taken.lock().unwrap().clear();
        for _ in 0..rows_since {
            assert!(it.takes_writes().await);
        }
        it.c.register().await.unwrap();
        // It takes nothing from the log either until it has the image.
        let unlike = it.c.run_once().await.unwrap_err();
        assert!(unlike.contains("needs its image"), "{unlike}");

        it.empty_a().await;
        for _ in 0..4 {
            let _ = it.c.run_once().await;
            let _ = it.a.run_once().await;
        }
        let plan = it.plan().await;
        let mut refused = plan.refused_actions.iter();
        let names_c = |it: &crate::pb::RefusedPlacementAction| {
            it.reason.contains("node \"c\"") && it.reason.contains("give-up-copy")
        };
        assert!(
            refused.any(names_c),
            "{rows_since}: {:?}",
            plan.refused_actions
        );
        assert_eq!(it.a.shard_ids(), ["s0"], "{rows_since} rows since");
        assert_eq!(it.primary().await, "a");
        it.a.stop();
        it.ended();
    }
}

/// The primary of `a` is from its configuration. It was lost, `c` took over and got
/// a row, and `a` is back. Now `c` is to be emptied. `a` takes no copy of a shard
/// that it is configured for, but `d` is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_does_not_wait_for_a_node_that_is_configured_for_it() {
    let dir = directory("configured");
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        split_rows: u64::MAX,
        compact_segments: u32::MAX,
        merge_rows: 0,
        ..Default::default()
    })
    .with_a_still_clock();
    let clock = plane.clone();
    let plane = channel_to(ClusterControlService::new(plane).into_server(1 << 20));
    let mut control = ClusterControlClient::new(plane.clone());
    let (node, addr, _server) = filled(dir.join("source")).await;
    let source = ServedShard::configured("s0", node, addr, Some((0, u64::MAX)));
    let a = agent_with(&dir.join("a"), "a", "http://plane", vec![source]);
    *a.inner.control.lock().unwrap() = Some(control.clone());
    let [c, d] = ["c", "d"].map(|node_id| {
        let agent = agent_with(&dir.join(node_id), node_id, "http://plane", Vec::new());
        over(plane.clone(), agent.inner.config.clone())
    });
    for agent in [&a, &c] {
        agent.register().await.unwrap();
    }
    a.report_all().await.unwrap();
    c.run_once().await.unwrap();
    lose(&clock, &a, &[&c]).await;
    c.run_once().await.unwrap();
    let addr = c.shard_addr("s0").unwrap();
    add_rows(&addr, &["later".into()]).await.unwrap();
    for agent in [&a, &d] {
        agent.register().await.unwrap();
        agent.report_all().await.unwrap();
    }
    c.report_all().await.unwrap();
    let emptied = DrainNodeRequest {
        node_id: "c".into(),
        lease_token: c.lease().unwrap().lease_token,
        collection: String::new(),
    };
    let plan = control.drain_node(emptied).await.unwrap().into_inner();
    let copies = |plan: &ClusterPlan| {
        let mut copies = plan.actions.clone();
        copies.retain(|action| action.kind() == PlacementActionKind::CopyReplica);
        let targets = copies.into_iter().map(|action| action.target_node_id);
        targets.collect::<Vec<_>>()
    };
    assert_eq!(copies(&plan), ["d"]);
    let mut failed = String::new();
    for agent in [&a, &d, &c].repeat(6) {
        failed = agent.run_once().await.err().unwrap_or(failed);
    }
    // The copy of a configuration is no exception.
    let route = "another node has the primary copy of the shard";
    assert!(refusal(&a).await.contains(route));
    let mut copies = c.plan().await.unwrap().replicas;
    copies.retain(|copy| copy.role() == ShardReplicaRole::Primary);
    assert_eq!(copies[0].node_id, "d", "{failed}");
    assert_eq!(copies[0].rows, ROWS + 1);
    c.stop();
    d.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
