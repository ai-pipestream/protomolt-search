//! What the worker does with an action that the plane has taken back.

use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::PlacedShard;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, PlacementAction, PlacementActionKind, ShardReplicaState};

/// What a node completes in a round that starts from `plan`, and how the round
/// ends, when the plane has `later` for it by then.
async fn round_after(
    plan: ClusterPlan,
    later: ClusterPlan,
    tag: &str,
) -> (Vec<u64>, Result<(), String>) {
    let plane = ScriptedPlane::new(0, &[15_000]);
    plane.plans.lock().unwrap().extend([plan, later]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane.clone())), tag);
    agent.register().await.unwrap();
    let round = agent.run_once().await;
    let completed = plane.completed.lock().unwrap();
    (completed.clone(), round)
}

fn with_one(kind: PlacementActionKind) -> ClusterPlan {
    let action = PlacementAction {
        action_id: 7,
        kind: kind as i32,
        shard_id: "s0".into(),
        source_node_id: "a".into(),
        target_node_id: "a".into(),
        ..Default::default()
    };
    ClusterPlan {
        actions: vec![action],
        control_history: crate::node_agent::TEST_STATE.into(),
        ..Default::default()
    }
}

/// What the node does first can take long. By then a copy that it is to remove
/// can be needed again, and one that it is to make or to split can come from a
/// node that is the primary no more. The copy and the split fail here if they are
/// begun, because there is no such shard.
#[tokio::test]
async fn nothing_is_done_that_the_plane_has_taken_back() {
    use PlacementActionKind::{CopyReplica, DropReplica, SplitShard};
    for kind in [CopyReplica, DropReplica, SplitShard] {
        let plan = with_one(kind);
        let taken_back = round_after(plan.clone(), ClusterPlan::default(), "taken-back").await;
        assert_eq!(taken_back, (vec![], Ok(())), "{kind:?}");
        let (completed, round) = round_after(plan.clone(), plan, "listed").await;
        let is_removal = kind == DropReplica;
        assert_eq!(round.is_ok(), is_removal, "{kind:?}: {round:?}");
        assert_eq!(completed, [7][..usize::from(is_removal)], "{kind:?}");
    }
}

/// The plane lists the removal of a shard that was split because this node has
/// a ready copy of each part. One of them did not open, or is not finished.
#[tokio::test]
async fn a_copy_stays_while_another_with_its_rows_is_not_ready() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "counted-on");
    agent.register().await.unwrap();
    let mut plan = with_one(PlacementActionKind::DropReplica);
    (plan.actions[0].hash_lo, plan.actions[0].hash_hi) = (50, 99);
    let copy_of = |shard_id: &str, (hash_lo, hash_hi)| ShardReplicaState {
        shard_id: shard_id.into(),
        node_id: "a".into(),
        hash_lo,
        hash_hi,
        ready: true,
        ..Default::default()
    };
    // The shard itself, a copy that the plane does not count on, one of another
    // node, and those with other rows are no reason to wait. The last can be
    // lost for good.
    plan.replicas = vec![
        copy_of("s0", (50, 99)),
        ShardReplicaState {
            ready: false,
            ..copy_of("s1", (50, 99))
        },
        ShardReplicaState {
            node_id: "b".into(),
            ..copy_of("s2", (50, 99))
        },
        copy_of("lost below", (0, 49)),
        copy_of("lost above", (100, u64::MAX)),
    ];
    let parts = [("s3", (0, 50)), ("s4", (99, u64::MAX))];
    plan.replicas
        .extend(parts.map(|(id, range)| copy_of(id, range)));
    let states = [
        None,
        Some([false, true]),
        Some([true, false]),
        Some([true; 2]),
    ];
    for ready in states {
        for ((shard_id, _), is_ready) in parts.into_iter().zip(ready.into_iter().flatten()) {
            let placed = PlacedShard {
                shard_id: shard_id.into(),
                hash_hi: u64::MAX,
                ..Default::default()
            };
            agent.serve_placed(placed).await.unwrap();
            let set = |it: &mut PlacedShard| it.ready = is_ready;
            agent.update_placed(shard_id, set).unwrap();
        }
        *plane.plans.lock().unwrap() = vec![plan.clone(); 2].into();
        let round = agent.run_once().await;
        let is_done = ready == Some([true; 2]);
        assert_eq!(round.is_ok(), is_done, "{ready:?}: {round:?}");
        let completed = plane.completed.lock().unwrap();
        assert_eq!(!completed.is_empty(), is_done, "{ready:?}");
    }
    agent.stop();
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// A build without optimization keeps a future on the stack once for every step that it
/// is handed through, and a thread has 2 MiB. A large step belongs on the heap.
#[tokio::test]
async fn a_round_of_the_worker_is_small() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane)), "small-round");
    let round = size_of_val(&agent.run_once());
    assert!(round <= 20 << 10, "a round takes {round} bytes");
}
