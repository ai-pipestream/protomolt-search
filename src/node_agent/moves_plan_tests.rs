//! What a node makes of a plan that has moves.

use super::closed_tests::over;
use super::files::leave_mark;
use super::lifecycle_tests::{channel_to, ScriptedPlane};
use super::moves::{is_awaited, record_of_move, MOVES};
use super::split::restore_fences;
use super::split::retry_tests::{agent_with, directory, shard_config};
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind,
    ShardReplicaState,
};

/// The record of a shard that moves closes that one when the node starts, also
/// one from the configuration.
#[tokio::test]
async fn a_record_closes_its_own_shard() {
    let dir = directory("records");
    let record = record_of_move(&dir, "", "s0").unwrap();
    leave_mark(&record).unwrap();
    for (shard_id, reason) in [("s0", Some(MOVES)), ("s1", None)] {
        let node = NodeServiceImpl::open(shard_config(Some(dir.join(shard_id))), None).unwrap();
        restore_fences(&dir, "", shard_id, &node);
        assert_eq!(node.fence_of_clients().as_deref(), reason);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `s0` moves from or to `c`, and takes no writes from when the new copy is
/// ready until the move ends. `c` begins nothing long then. It is also to copy
/// or split `s1`, which fails here at once.
#[tokio::test]
async fn nothing_long_begins_while_a_shard_waits_for_its_last_rows() {
    use PlacementActionKind::{CopyReplica, SplitShard};
    let dir = directory("long-actions");
    let plane = ScriptedPlane::new(0, &[60_000]);
    let agent = agent_with(&dir, "c", "http://plane", Vec::new());
    let agent = over(
        channel_to(ClusterControlServer::new(plane.clone())),
        agent.inner.config.clone(),
    );
    agent.register().await.unwrap();
    let cases = [
        ("c", "b", true, true),
        ("b", "c", true, true),
        ("c", "b", false, false),
        ("a", "b", true, false),
    ];
    for kind in [CopyReplica, SplitShard] {
        for (from, to, ready, waits) in cases {
            let mut before = a_move("s0", from, to);
            let long = PlacementAction {
                kind: kind as i32,
                shard_id: "s1".into(),
                target_node_id: "c".into(),
                ..Default::default()
            };
            before.actions = vec![long];
            let mut now = a_move("s0", from, to);
            now.replicas[0].ready = ready;
            *plane.plans.lock().unwrap() = [before, now].into();
            let round = agent.run_once().await;
            assert_eq!(
                round.is_ok(),
                waits,
                "{kind:?} {from} {to} {ready}: {round:?}"
            );
        }
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The plan of a move whose target has its copy.
fn a_move(shard_id: &str, from: &str, to: &str) -> ClusterPlan {
    ClusterPlan {
        nodes: vec![ClusterNode {
            node_id: to.into(),
            state: ClusterNodeState::Active as i32,
            ..Default::default()
        }],
        replicas: vec![ShardReplicaState {
            shard_id: shard_id.into(),
            node_id: to.into(),
            generation: 7,
            ready: true,
            ..Default::default()
        }],
        actions: vec![PlacementAction {
            kind: PlacementActionKind::CopyReplica as i32,
            shard_id: shard_id.into(),
            source_node_id: from.into(),
            target_node_id: to.into(),
            target_generation: 7,
            hands_over: true,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// The old node goes on taking writes until the copy that it waits for is there.
#[test]
fn a_copy_is_awaited_once_its_node_is_there_and_has_it() {
    let plan = a_move("s0", "a", "c");
    let action = &plan.actions[0];
    assert!(is_awaited(action, &plan));
    let is_copied = PlacementAction {
        hands_over: false,
        ..action.clone()
    };
    assert!(!is_awaited(&is_copied, &plan));
    let changes: [fn(&mut ClusterPlan); 5] = [
        |plan| plan.nodes[0].state = ClusterNodeState::Expired as i32,
        |plan| plan.replicas[0].ready = false,
        |plan| plan.replicas[0].generation = 6,
        |plan| plan.replicas[0].node_id = "b".into(),
        |plan| plan.replicas[0].shard_id = "s1".into(),
    ];
    for (nth, change) in changes.into_iter().enumerate() {
        let mut changed = plan.clone();
        change(&mut changed);
        assert!(!is_awaited(action, &changed), "{nth}");
    }
}
