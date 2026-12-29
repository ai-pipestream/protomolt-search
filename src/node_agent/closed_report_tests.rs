//! What a node reports of the copies that the plane has here and that it does
//! not serve, against a scripted plane.

use super::closed::ClosedShard;
use super::give_up_copy;
use super::gone_tests::two_copies_of;
use super::lifecycle_tests::{agent_over, channel_to, ScriptedPlane};
use crate::pb::cluster_control_server::ClusterControlServer;
use crate::pb::{
    ClusterPlan, PlacementAction, PlacementActionKind, ShardReplicaRole, ShardReplicaState,
};

/// The plane wants a copy here and does not know that the node has one that it
/// cannot open. It has to hear of it, or it would wait for this node for good.
#[tokio::test]
async fn a_closed_shard_that_the_plane_wants_copied_here_is_reported() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "closed-wanted");
    agent.register().await.unwrap();
    let place = agent.shard_dir("s0").unwrap();
    std::fs::create_dir_all(&place).unwrap();
    std::fs::write(place.join("placed.toml"), "not toml [").unwrap();
    assert_eq!(agent.open_placed().await, Ok(Vec::new()));
    let mut plan = two_copies_of(&["s0", "s1"]);
    plan.replicas.retain(|it| it.node_id != "a");
    for copy in &mut plan.replicas {
        copy.set_role(ShardReplicaRole::Primary);
        // What another node says of its own copy is not said of this one.
        (copy.closed_for, copy.asks_to_close_for) = (8, 7);
        plan.actions.push(PlacementAction {
            shard_id: copy.shard_id.clone(),
            target_node_id: "a".into(),
            kind: PlacementActionKind::CopyReplica as i32,
            ..Default::default()
        });
    }
    plane.plans.lock().unwrap().push_back(plan.clone());
    assert_eq!(agent.report_all().await, Ok(0));
    let report = ShardReplicaState {
        node_id: "a".into(),
        addr: String::new(),
        role: ShardReplicaRole::Replica as i32,
        ready: false,
        closed: agent.closed_shards()["s0"].reason.clone(),
        closed_for: 0,
        asks_to_close_for: 0,
        ..plan.replicas[0].clone()
    };
    assert_eq!(*plane.reported.lock().unwrap(), [report]);
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

#[tokio::test]
async fn a_missing_copy_is_reported_only_when_that_is_news() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "closed-news");
    agent.register().await.unwrap();
    let reports = async |served: &[String], plan: &ClusterPlan| {
        assert!(agent.report_closed(served, plan).await.is_empty());
        std::mem::take(&mut *plane.reported.lock().unwrap())
    };
    let action = |kind: PlacementActionKind| PlacementAction {
        shard_id: "s0".into(),
        target_node_id: "a".into(),
        kind: kind as i32,
        ..Default::default()
    };
    let ready = two_copies_of(&["s0"]);
    let served_before = ["s0".to_string()];
    assert_eq!(reports(&served_before, &ready).await, []);
    // The files leave their place before the plane hears that they are removed.
    let mut plan = ready.clone();
    plan.actions.push(action(PlacementActionKind::DropReplica));
    assert_eq!(reports(&[], &plan).await, []);
    let [missing] = &reports(&[], &ready).await[..] else {
        panic!("one report");
    };
    // The plane has another reason on record, from before the node's last start.
    let mut plan = ready.clone();
    plan.replicas[0] = missing.clone();
    plan.replicas[0].closed = "its port is taken".into();
    let missing = std::slice::from_ref(missing);
    assert_eq!(reports(&[], &plan).await, missing);
    plan.replicas[0] = missing[0].clone();
    assert_eq!(reports(&[], &plan).await, []);
    // The files are back and do not open, and a copy was wanted here before.
    let closed = ClosedShard::for_now("its port is taken".into());
    agent.close_shard("s0", closed.clone());
    plan.actions.push(action(PlacementActionKind::CopyReplica));
    let [report] = &reports(&[], &plan).await[..] else {
        panic!("one report");
    };
    assert_eq!(report.closed, closed.reason);
    plan.replicas[0] = report.clone();
    assert_eq!(reports(&[], &plan).await, []);
    std::fs::remove_dir_all(&agent.inner.config.data_dir).unwrap();
}

/// Its disk can be one that is not mounted, or one that was replaced. Only
/// somebody who knows can say so, and another copy takes over then.
#[tokio::test]
async fn a_copy_whose_files_are_missing_is_closed_until_it_is_given_up() {
    let plane = ScriptedPlane::new(0, &[15_000]);
    let channel = channel_to(ClusterControlServer::new(plane.clone()));
    let agent = agent_over(channel, "closed-missing");
    agent.register().await.unwrap();
    let mut plan = two_copies_of(&["s0"]);
    let round = async |plan: &ClusterPlan| {
        *plane.plans.lock().unwrap() = vec![plan.clone()].into();
        assert_eq!(agent.report_all().await, Ok(0));
        std::mem::take(&mut *plane.reported.lock().unwrap())
    };
    let [report] = &round(&plan).await[..] else {
        panic!("one report");
    };
    let place = agent.shard_dir("s0").unwrap();
    assert!(
        report.closed.contains(place.to_str().unwrap()),
        "{report:?}"
    );
    assert!(report.closed.contains("not mounted"), "{report:?}");
    let closed = ShardReplicaState {
        ready: false,
        closed: report.closed.clone(),
        ..plan.replicas[0].clone()
    };
    assert_eq!(*report, closed);
    plan.replicas[0] = closed.clone();
    assert_eq!(round(&plan).await, [], "the plane has it");

    let data_dir = agent.inner.config.data_dir.clone();
    std::fs::create_dir_all(&place).unwrap();
    let error = give_up_copy(&data_dir, "", "s0").unwrap_err();
    assert!(error.contains(place.to_str().unwrap()), "{error}");
    assert_eq!(round(&plan).await, []);
    std::fs::remove_dir(&place).unwrap();
    give_up_copy(&data_dir, "", "s0").unwrap();
    let gone = ShardReplicaState {
        closed: String::new(),
        removed: true,
        given_up: true,
        role: ShardReplicaRole::Replica as i32,
        ..closed
    };
    let reported = round(&plan).await;
    assert_eq!(reported, std::slice::from_ref(&gone));
    plan.replicas[0] = gone;
    assert_eq!(round(&plan).await, [], "the plane has it");
    std::fs::remove_dir_all(&data_dir).unwrap();
}
