//! What a node makes of a plan that has moves.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::closed_tests::over;
use super::files::leave_mark;
use super::last_rows::Asks;
use super::lifecycle_tests::{channel_to, ScriptedPlane};
use super::moves::{closes_for, is_awaited, record_of_move, MOVES};
use super::moves_tests::{Move, Writes};
use super::split::restore_fences;
use super::split::retry_tests::{agent_with, directory, shard_config};
use super::worker::Behind;
use super::PlacedShard;
use crate::node::NodeServiceImpl;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{
    ClusterNode, ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind,
    RegisterNodeRequest, ShardReplicaRole, ShardReplicaState,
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
        control_history: crate::node_agent::TEST_STATE.into(),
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

/// The shard takes no writes from when the new copy asks until that has all. So one
/// that lacks much waits until a catch-up takes less than a round, or lacks nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_is_far_behind_does_not_ask_for_the_last_rows() {
    let it = Move::begun("far-behind", Writes::ToTheOldNode).await;
    let plan = it.plan().await;
    let (action, source) = (&plan.actions[0], &plan.replicas[0]);
    let round = it.c.round();
    let within = round - Duration::from_millis(1);
    for (clocks, since, asks) in [(1, round, false), (1, within, true), (0, round, true)] {
        let behind = Behind {
            clocks,
            since,
            turn: 0,
        };
        let why = it.c.why_it_does_not_ask(action, source, &behind).await;
        let why = why.unwrap().unwrap_or_default();
        let is_far = why.contains("gets more writes than the copy here can follow");
        assert_eq!((is_far, why.is_empty()), (!asks, asks), "{why}");
    }
    it.ended();
}

#[test]
fn a_shard_is_open_for_longer_than_it_was_closed_for_nothing() {
    let left = |asks: &Asks| asks.not_before.map(|it| it - Instant::now());
    let mut asks = Asks::default();
    asks.failed();
    assert_eq!(left(&asks), None, "it had not asked");
    asks.since = Instant::now().checked_sub(Duration::from_secs(10));
    asks.begin();
    asks.failed();
    let near = Duration::from_secs(80)..Duration::from_secs(100);
    assert!(near.contains(&left(&asks).unwrap()));
    // A short try does not make up for a long one.
    asks.begin();
    asks.failed();
    assert!(near.contains(&left(&asks).unwrap()));
}

/// The plane does not take the end of the move from `c`. The shard opens, and stays
/// open for as long as `c` is to wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_that_failed_does_not_ask_again_at_once() {
    let it = Move::begun("asks-later", Writes::ToTheOldNode).await;
    let (control, addr) = (it.control(), it.c.inner.config.node_addr.clone());
    it.c.set_before_complete(Some(Arc::new(move || {
        // Whoever has this lease now, it is not `c`.
        let (mut control, addr) = (control.clone(), addr.clone());
        Box::pin(async move {
            let anew = RegisterNodeRequest {
                node_id: "c".into(),
                addr,
                ..Default::default()
            };
            control.register_node(anew).await.unwrap();
        })
    })));
    it.c.run_once().await.unwrap();
    it.a.run_once().await.unwrap();
    let old = it.a.served("s0").unwrap().node;
    assert!(old.ingest_fence().is_some());
    it.c.run_once().await.unwrap_err();
    let not_before = it.c.asks_of("s0", |asks| asks.not_before);
    assert!(not_before.is_some());
    let hour = Some(Instant::now() + Duration::from_secs(3_600));
    it.c.asks_of("s0", |asks| asks.not_before = hour);
    for _ in 0..3 {
        it.a.run_once().await.unwrap();
        assert_eq!(old.ingest_fence(), None);
        let waits = it.c.run_once().await.unwrap_err();
        assert!(waits.contains("It asks again in"), "{waits}");
    }
    // Its node removes it once nobody holds it.
    drop(old);
    it.c.asks_of("s0", |asks| asks.not_before = None);
    it.c.set_before_complete(None);
    it.done().await;
    let since = it.c.asks_of("s0", |asks| asks.since);
    assert_eq!(since, None, "another move begins anew");
    it.ended();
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
