//! What a node makes of a plan that has moves.

use super::closed_tests::over;
use super::files::leave_mark;
use super::lifecycle_tests::{channel_to, ScriptedPlane};
use super::moves::{closes_for, is_awaited, record_of_move, MOVES};
use super::split::restore_fences;
use super::split::retry_tests::{agent_with, directory, shard_config};
use super::PlacedShard;
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind,
    ShardReplicaRole, ShardReplicaState,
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

/// `s0` moves from or to `c`, and takes no writes from when the new copy has
/// caught up until the move ends. `c` begins nothing long then. It is also to copy
/// or split `s1`, which fails here at once. When the old primary was lost, the new
/// one takes the writes, and nothing waits.
#[tokio::test]
async fn nothing_long_begins_while_a_shard_waits_for_its_last_rows() {
    use PlacementActionKind::{CopyReplica, SplitShard};
    use ShardReplicaRole::{Primary, Replica};
    let dir = directory("long-actions");
    let plane = ScriptedPlane::new(0, &[60_000]);
    let agent = agent_with(&dir, "c", "http://plane", Vec::new());
    let agent = over(
        channel_to(ClusterControlServer::new(plane.clone())),
        agent.inner.config.clone(),
    );
    agent.register().await.unwrap();
    let cases = [
        ("c", "b", MOVE, Primary, true),
        ("b", "c", MOVE, Primary, true),
        ("c", "b", 0, Primary, false),
        ("b", "c", MOVE, Replica, false),
        ("a", "b", MOVE, Primary, false),
    ];
    for kind in [CopyReplica, SplitShard] {
        for (from, to, asks_to_close_for, old_role, waits) in cases {
            let mut before = a_move("s0", from, to);
            let long = PlacementAction {
                kind: kind as i32,
                shard_id: "s1".into(),
                target_node_id: "c".into(),
                ..Default::default()
            };
            before.actions = vec![long.clone()];
            let mut now = a_move("s0", from, to);
            now.actions.push(long);
            now.replicas[0].asks_to_close_for = asks_to_close_for;
            now.replicas[1].role = old_role as i32;
            *plane.plans.lock().unwrap() = [before, now].into();
            let round = agent.run_once().await;
            assert_eq!(
                round.is_ok(),
                waits,
                "{kind:?} {from} {to} {asks_to_close_for} {old_role:?}: {round:?}"
            );
        }
    }
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

const MOVE: u64 = 7;

type Change = fn(&mut ClusterPlan);

/// The plan of a move whose target has caught up.
fn a_move(shard_id: &str, from: &str, to: &str) -> ClusterPlan {
    let copy = |node_id: &str, role: ShardReplicaRole| ShardReplicaState {
        shard_id: shard_id.into(),
        node_id: node_id.into(),
        role: role as i32,
        ready: true,
        ..Default::default()
    };
    ClusterPlan {
        nodes: vec![ClusterNode {
            node_id: to.into(),
            state: ClusterNodeState::Active as i32,
            ..Default::default()
        }],
        replicas: vec![
            ShardReplicaState {
                asks_to_close_for: MOVE,
                ..copy(to, ShardReplicaRole::Replica)
            },
            copy(from, ShardReplicaRole::Primary),
        ],
        actions: vec![PlacementAction {
            action_id: MOVE,
            kind: PlacementActionKind::CopyReplica as i32,
            shard_id: shard_id.into(),
            source_node_id: from.into(),
            target_node_id: to.into(),
            hands_over: true,
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// What closes the copy of `a` when the shard moves from there to `c`.
#[test]
fn a_copy_is_closed_once_another_one_waits_for_it_or_has_replaced_it() {
    let changes: [(Change, u64); 6] = [
        (|_| (), MOVE),
        (|plan| plan.replicas[0].asks_to_close_for = 0, 0),
        (|plan| plan.actions[0].hands_over = false, 0),
        (|plan| plan.actions[0].shard_id = "s1".into(), 0),
        // `a` was lost, and `c` is to compare the logs yet.
        (
            |plan| {
                plan.replicas[0].asks_to_close_for = 0;
                plan.replicas[1].role = ShardReplicaRole::Replica as i32;
            },
            MOVE,
        ),
        (
            |plan| {
                plan.actions = vec![PlacementAction {
                    action_id: MOVE + 1,
                    kind: PlacementActionKind::DropReplica as i32,
                    shard_id: "s0".into(),
                    target_node_id: "a".into(),
                    ..Default::default()
                }];
            },
            MOVE + 1,
        ),
    ];
    for (nth, (change, closed_for)) in changes.into_iter().enumerate() {
        let mut plan = a_move("s0", "a", "c");
        change(&mut plan);
        let action = closes_for("a", "s0", &plan).map_or(0, |action| action.action_id);
        assert_eq!(action, closed_for, "{nth}");
        assert!(closes_for("c", "s0", &plan).is_none(), "{nth}");
    }
}

/// The move that a shard was closed for was called off and another one waits for
/// it by now, before the node has asked to let clients in. What the node says
/// counts only while clients are kept out.
#[tokio::test]
async fn a_shard_is_closed_for_the_newest_move() {
    let dir = directory("newest");
    let plane = channel_to(ClusterControlServer::new(ScriptedPlane::new(0, &[60_000])));
    let agent = over(
        plane,
        agent_with(&dir, "a", "http://plane", Vec::new())
            .inner
            .config
            .clone(),
    );
    agent.register().await.unwrap();
    let placed = PlacedShard {
        shard_id: "s0".into(),
        hash_hi: u64::MAX,
        ..Default::default()
    };
    agent.serve_placed(placed).await.unwrap();
    let closed_for = || agent.closed_for(&agent.served("s0").unwrap());
    assert_eq!(closed_for(), 0);
    for action in [MOVE, MOVE + 1] {
        let mut plan = a_move("s0", "a", "c");
        plan.actions[0].action_id = action;
        plan.replicas[0].asks_to_close_for = action;
        agent.settle_moves(&plan).await.unwrap();
        assert_eq!(closed_for(), action);
    }
    agent.served("s0").unwrap().node.lift_ingest_fence(MOVES);
    assert_eq!(closed_for(), 0);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The old node goes on taking writes until the copy that it waits for is there.
#[test]
fn a_copy_is_awaited_once_its_node_is_there_and_has_caught_up() {
    let plan = a_move("s0", "a", "c");
    let action = &plan.actions[0];
    assert!(is_awaited(action, &plan));
    let is_copied = PlacementAction {
        hands_over: false,
        ..action.clone()
    };
    assert!(!is_awaited(&is_copied, &plan));
    let changes: [Change; 4] = [
        |plan| plan.nodes[0].state = ClusterNodeState::Expired as i32,
        |plan| plan.replicas[0].asks_to_close_for = MOVE - 1,
        |plan| plan.replicas[0].node_id = "b".into(),
        |plan| plan.replicas[0].shard_id = "s1".into(),
    ];
    for (nth, change) in changes.into_iter().enumerate() {
        let mut changed = plan.clone();
        change(&mut changed);
        assert!(!is_awaited(action, &changed), "{nth}");
    }
}
