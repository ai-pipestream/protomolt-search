//! A primary restored from a backup: its log names none of the copies' logs. The node
//! of a copy turns the image down and keeps its rows, so the plan gives the copy that
//! the shard lacks to a free node, and names the kept copy with the command that frees
//! its node.

use crate::pb::{LogPosition, PlacementActionKind};

use super::*;

fn report(plane: &DurableControlPlane, lease: &NodeLease, role: ShardReplicaRole, log: &str) {
    let mut replica = replica_state("s0", role, 10, 1, 0..=u64::MAX);
    replica.ready = role == ShardReplicaRole::Primary;
    replica.keeps_its_rows = role == ShardReplicaRole::Replica;
    replica.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 10,
        log_id: log.into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: lease.node_id.clone(),
        lease_token: lease.lease_token,
        replica: Some(replica),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
}

#[test]
fn the_copy_goes_to_a_free_node_and_the_kept_one_is_named() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c) = (join("a"), join("c"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    let copies = |plan: &crate::pb::ClusterPlan| -> Vec<String> {
        let copies = plan.actions.iter();
        let copies = copies.filter(|it| it.kind == PlacementActionKind::CopyReplica as i32);
        copies.map(|it| it.target_node_id.clone()).collect()
    };
    assert!(copies(&plan).is_empty(), "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
    join("d");
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    assert_eq!(copies(&plan), ["d"], "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    let named = said.iter().any(|it| {
        it.contains("node \"d\"") && it.contains("node \"c\"") && it.contains("give-up-copy")
    });
    assert!(named, "{said:?}");
}

/// The primary's node is emptied: the copy goes to the free node, not to the one that
/// keeps its rows, and the refusal names that one.
#[test]
fn the_node_of_a_restored_primary_can_be_emptied() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, _d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let request = crate::pb::DrainNodeRequest {
        collection: String::new(),
        node_id: a.node_id.clone(),
        lease_token: a.lease_token,
    };
    plane.drain(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let copies: Vec<(&str, &str)> = plan
        .actions
        .iter()
        .filter(|it| it.kind == PlacementActionKind::CopyReplica as i32)
        .map(|it| (it.target_node_id.as_str(), it.reason.as_str()))
        .collect();
    assert_eq!(copies, [("d", "graceful drain")], "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        said.iter()
            .any(|it| it.contains("node \"c\"") && it.contains("give-up-copy")),
        "{said:?}"
    );
}

/// A copy that is only not ready, as one still catching up, is not one that keeps its
/// rows: the plane counts it as under way and plans no copy elsewhere, nor a refusal.
#[test]
fn a_copy_that_is_not_ready_without_keeping_its_rows_is_not_named() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, _d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-a");
    let mut replica = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    replica.ready = false;
    replica.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 4,
        log_id: "log-a".into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: c.node_id.clone(),
        lease_token: c.lease_token,
        replica: Some(replica),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let elsewhere = plan
        .actions
        .iter()
        .any(|it| it.kind == PlacementActionKind::CopyReplica as i32 && it.target_node_id == "d");
    assert!(!elsewhere, "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        !said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
}

/// Once another node has the copy that the shard needs, the kept one is still named, with
/// the command that frees its node: the operator of the plane sees it, not only the log
/// of its node.
#[test]
fn the_kept_copy_stays_named_once_the_shard_has_its_copies() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c, d) = (join("a"), join("c"), join("d"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let mut copy = replica_state("s0", ShardReplicaRole::Replica, 10, 1, 0..=u64::MAX);
    copy.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 10,
        log_id: "log-restored".into(),
        ..Default::default()
    });
    let request = ReportShardRequest {
        collection: String::new(),
        node_id: d.node_id.clone(),
        lease_token: d.lease_token,
        replica: Some(copy),
        number: next_number(),
    };
    plane.report(request, 100).unwrap();
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let copies = plan.actions.iter();
    let copies: Vec<_> = copies
        .filter(|it| it.kind == PlacementActionKind::CopyReplica as i32)
        .collect();
    assert!(copies.is_empty(), "{copies:?}");
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    let named = said
        .iter()
        .any(|it| it.contains("node \"c\"") && it.contains("give-up-copy"));
    assert!(named, "{said:?}");
}

/// The right backup goes into the primary after a wrong one: its log names the copy's
/// again, so the copy lacks nothing and has nothing of its own. The plan sends it an
/// image although its node still reports that it keeps its rows, and names it no more.
#[test]
fn a_kept_copy_gets_its_image_once_the_primary_has_its_log_again() {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 2,
        ..Default::default()
    });
    let join = |id: &str| register(&plane, id, &format!("http://{id}"), id, 100);
    let (a, c) = (join("a"), join("c"));
    report(&plane, &a, ShardReplicaRole::Primary, "log-restored");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 100).unwrap();
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    report(&plane, &a, ShardReplicaRole::Primary, "log-before");
    report(&plane, &c, ShardReplicaRole::Replica, "log-before");
    let (plan, _) = plane.reconcile(false, 200).unwrap();
    let to_c = plan
        .actions
        .iter()
        .any(|it| it.kind() == PlacementActionKind::CopyReplica && it.target_node_id == "c");
    assert!(to_c, "{:?}", plan.actions);
    let said: Vec<&String> = plan.refused_actions.iter().map(|it| &it.reason).collect();
    assert!(
        !said.iter().any(|it| it.contains("give-up-copy")),
        "{said:?}"
    );
}
