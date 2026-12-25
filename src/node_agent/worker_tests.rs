//! What the worker does with an action that the plane has taken back.

use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use super::PlacedShard;
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, PlacementAction, PlacementActionKind, ShardReplicaState};

/// The actions that a node completes in a round that starts from a plan with
/// one removal, when the plane has `later` for it by then.
async fn completed_after(later: ClusterPlan, tag: &str) -> Vec<u64> {
    let plane = ScriptedPlane::new(0, &[15_000]);
    plane
        .plans
        .lock()
        .unwrap()
        .extend([with_a_removal(), later]);
    let agent = agent_over(channel_to(ClusterControlServer::new(plane.clone())), tag);
    agent.register().await.unwrap();
    agent.run_once().await.unwrap();
    let completed = plane.completed.lock().unwrap();
    completed.clone()
}

fn with_a_removal() -> ClusterPlan {
    let removal = PlacementAction {
        action_id: 7,
        kind: PlacementActionKind::DropReplica as i32,
        shard_id: "s0".into(),
        source_node_id: "a".into(),
        target_node_id: "a".into(),
        ..Default::default()
    };
    ClusterPlan {
        actions: vec![removal],
        ..Default::default()
    }
}

/// The copies that the node makes first can take long, and the one that it is
/// to remove can be needed again by then.
#[tokio::test]
async fn a_removal_that_the_plane_has_taken_back_is_not_done() {
    let taken_back = completed_after(ClusterPlan::default(), "taken-back").await;
    assert!(taken_back.is_empty(), "{taken_back:?}");
    assert_eq!(completed_after(with_a_removal(), "listed").await, [7]);
}

/// The plane lists the removal of a shard that was split because this node has
/// a ready copy of each part. One of them did not open, or is not finished.
#[tokio::test]
async fn a_copy_stays_while_another_that_the_plane_counts_on_is_not_ready() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "counted-on");
    agent.register().await.unwrap();
    let mut plan = with_a_removal();
    let copy_of = |shard_id: &str, node_id: &str, ready| ShardReplicaState {
        shard_id: shard_id.into(),
        node_id: node_id.into(),
        hash_hi: u64::MAX,
        ready,
        ..Default::default()
    };
    // The shard itself, a copy that the plane does not count on, and one of
    // another node are no reason to wait.
    plan.replicas = vec![
        copy_of("s0", "a", true),
        copy_of("s1", "a", false),
        copy_of("s2", "b", true),
        copy_of("s3", "a", true),
    ];
    let placed = PlacedShard {
        shard_id: "s3".into(),
        hash_hi: u64::MAX,
        ..Default::default()
    };
    for (state, is_done) in [("not served", false), ("not ready", false), ("ready", true)] {
        match state {
            "not ready" => drop(agent.serve_placed(placed.clone()).await.unwrap()),
            "ready" => drop(agent.update_placed("s3", |it| it.ready = true).unwrap()),
            _ => {}
        }
        *plane.plans.lock().unwrap() = vec![plan.clone(); 2].into();
        let round = agent.run_once().await;
        assert_eq!(round.is_ok(), is_done, "{state}: {round:?}");
        let completed = plane.completed.lock().unwrap();
        assert_eq!(!completed.is_empty(), is_done, "{state}");
    }
    agent.stop();
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}
