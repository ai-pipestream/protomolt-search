//! What the worker does with an action that the plane has taken back.

use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{ClusterPlan, PlacementAction, PlacementActionKind};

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
