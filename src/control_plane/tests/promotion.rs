//! Promotion only of a replica that holds the primary's acknowledged
//! writes, and the forced promotion that gives them up.

use crate::pb::{ClusterPlan, ForcePromoteReplicaRequest, LogPosition};

use super::*;

/// The lease every node takes in these tests ends at 10_100; the
/// replicas renew theirs at 5_000 so only the primary's ends.
const AFTER_PRIMARY_LEASE: u64 = 10_101;

fn plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 2,
        ..Default::default()
    })
}

/// Report `lease`'s copy of s0 with `rows` rows at `clock` of WAL
/// generation `generation`.
fn report_at(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    role: ShardReplicaRole,
    rows: u64,
    (generation, clock): (u64, u64),
    now: u64,
) -> Result<(), tonic::Status> {
    let mut replica = replica_state("s0", role, rows, 1, 0..=u64::MAX);
    replica.log_position = Some(LogPosition {
        wal_generation: generation,
        clock,
    });
    plane.report(
        ReportShardRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            replica: Some(replica),
        },
        now,
    )
}

fn renew(plane: &DurableControlPlane, lease: &NodeLease, now: u64) {
    plane
        .renew(
            RenewNodeLeaseRequest {
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                lease_ms: 10_000,
                ..Default::default()
            },
            now,
        )
        .unwrap();
}

fn role_of(plan: &ClusterPlan, node: &str) -> i32 {
    plan.replicas
        .iter()
        .find(|held| held.node_id == node)
        .unwrap()
        .role
}

/// The primary on node a reports 15 records of WAL generation 1; each
/// named replica reports its own position. Then the primary's lease ends.
fn primary_lost(replicas: &[(&str, u64, (u64, u64))]) -> (DurableControlPlane, ClusterPlan) {
    let plane = plane();
    let primary = register(&plane, "a", "http://a", "az-a", 100);
    report_at(
        &plane,
        &primary,
        ShardReplicaRole::Primary,
        15,
        (1, 15),
        100,
    )
    .unwrap();
    let mut leases = Vec::new();
    for (node, rows, position) in replicas {
        let lease = register(&plane, node, &format!("http://{node}"), "az-b", 100);
        report_at(
            &plane,
            &lease,
            ShardReplicaRole::Replica,
            *rows,
            *position,
            100,
        )
        .unwrap();
        leases.push(lease);
    }
    plane.reconcile(false, 100).unwrap();
    for lease in &leases {
        renew(&plane, lease, 5_000);
    }
    let (plan, _) = plane.reconcile(false, AFTER_PRIMARY_LEASE).unwrap();
    (plane, plan)
}

fn promote_refusal(plan: &ClusterPlan) -> &str {
    &plan
        .refused_actions
        .iter()
        .find(|refused| refused.kind == PlacementActionKind::PromoteReplica as i32)
        .expect("a refused promotion")
        .reason
}

#[test]
fn a_replica_behind_its_primary_is_not_promoted() {
    let (_, plan) = primary_lost(&[("b", 10, (1, 10))]);
    assert_eq!(role_of(&plan, "a"), ShardReplicaRole::Primary as i32);
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Replica as i32);
    let reason = promote_refusal(&plan);
    assert!(reason.contains("generation 1 clock 15"), "{reason}");
    assert!(
        reason.contains("node \"b\" is at clock 10, 5 records behind"),
        "{reason}"
    );
    assert!(reason.contains("ForcePromoteReplica"), "{reason}");
}

#[test]
fn the_caught_up_replica_furthest_along_is_promoted() {
    let (_, plan) = primary_lost(&[
        ("b", 10, (1, 10)),
        ("c", 15, (1, 15)),
        ("d", 16, (1, 16)),
        ("e", 40, (2, 40)),
    ]);
    assert_eq!(role_of(&plan, "d"), ShardReplicaRole::Primary as i32);
    for node in ["a", "b", "c", "e"] {
        assert_eq!(
            role_of(&plan, node),
            ShardReplicaRole::Replica as i32,
            "{node}"
        );
    }
    assert!(plan.refused_actions.is_empty());
}

#[test]
fn another_log_generation_is_not_comparable() {
    let (_, plan) = primary_lost(&[("e", 40, (2, 40))]);
    assert_eq!(role_of(&plan, "e"), ShardReplicaRole::Replica as i32);
    let reason = promote_refusal(&plan);
    assert!(
        reason.contains("node \"e\" is at log generation 2, not comparable"),
        "{reason}"
    );
}

#[test]
fn a_replica_at_the_clock_with_fewer_rows_is_not_promoted() {
    let (_, plan) = primary_lost(&[("b", 14, (1, 15))]);
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Replica as i32);
    let reason = promote_refusal(&plan);
    assert!(
        reason.contains("holds 14 rows, fewer than the primary's 15"),
        "{reason}"
    );
}

#[test]
fn a_primary_that_stated_no_position_has_no_promotion() {
    let plane = plane();
    let primary = register(&plane, "a", "http://a", "az-a", 100);
    let mut state = replica_state("s0", ShardReplicaRole::Primary, 15, 1, 0..=u64::MAX);
    state.log_position = None;
    report_replica(&plane, &primary, state, 100);
    let replica = register(&plane, "b", "http://b", "az-b", 100);
    report_at(
        &plane,
        &replica,
        ShardReplicaRole::Replica,
        15,
        (1, 15),
        100,
    )
    .unwrap();
    plane.reconcile(false, 100).unwrap();
    renew(&plane, &replica, 5_000);
    let (plan, _) = plane.reconcile(false, AFTER_PRIMARY_LEASE).unwrap();
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Replica as i32);
    assert!(promote_refusal(&plan).contains("stated no log position"));
}

/// While no replica has been promoted, the old primary takes over again
/// when it comes back, without anyone stepping in.
#[test]
fn the_old_primary_takes_back_over_while_no_replica_was_promoted() {
    let (plane, _) = primary_lost(&[("b", 10, (1, 10))]);
    let back = register(&plane, "a", "http://a", "az-a", 11_000);
    report_at(
        &plane,
        &back,
        ShardReplicaRole::Primary,
        15,
        (1, 15),
        11_000,
    )
    .unwrap();
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(role_of(&plan, "a"), ShardReplicaRole::Primary as i32);
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Replica as i32);
    assert!(
        plan.refused_actions.is_empty(),
        "{:?}",
        plan.refused_actions
    );
}

/// After a promotion the old primary's copy is a replica in the record:
/// a report from it as primary is refused, so it cannot replace the new
/// primary by itself, and as a replica it changes nothing.
fn assert_old_primary_stays_a_replica(plane: &DurableControlPlane, new_primary: &str) {
    let back = register(plane, "a", "http://a", "az-a", 11_000);
    let error = report_at(plane, &back, ShardReplicaRole::Primary, 15, (1, 15), 11_000)
        .expect_err("a report as primary after a promotion");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error.message().contains("Replica in the plane's record"),
        "{}",
        error.message()
    );
    report_at(plane, &back, ShardReplicaRole::Replica, 15, (1, 15), 11_000).unwrap();
    let (plan, _) = plane.reconcile(false, 11_000).unwrap();
    assert_eq!(role_of(&plan, "a"), ShardReplicaRole::Replica as i32);
    assert_eq!(
        role_of(&plan, new_primary),
        ShardReplicaRole::Primary as i32
    );
}

#[test]
fn the_old_primary_does_not_take_back_over_after_a_promotion() {
    let (plane, plan) = primary_lost(&[("c", 15, (1, 15))]);
    assert_eq!(role_of(&plan, "c"), ShardReplicaRole::Primary as i32);
    assert_old_primary_stays_a_replica(&plane, "c");
}

fn force(plane: &DurableControlPlane, node: &str, accept: bool) -> Result<(), tonic::Status> {
    plane.force_promote(
        ForcePromoteReplicaRequest {
            collection: String::new(),
            shard_id: "s0".into(),
            node_id: node.into(),
            accept_record_loss: accept,
        },
        10_500,
    )
}

#[test]
fn a_forced_promotion_records_the_records_it_gave_up() {
    let (plane, _) = primary_lost(&[("b", 10, (1, 10))]);
    let refused = force(&plane, "b", false).expect_err("loss not accepted");
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    force(&plane, "b", true).unwrap();
    let (plan, _) = plane.reconcile(false, 10_500).unwrap();
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Primary as i32);
    assert!(plan.refused_actions.is_empty());
    let [forced] = plan.forced_promotions.as_slice() else {
        panic!("one forced promotion: {:?}", plan.forced_promotions);
    };
    assert_eq!(
        (forced.node_id.as_str(), forced.replaced_node_id.as_str()),
        ("b", "a")
    );
    assert_eq!(forced.records_given_up, Some(5));
    assert_eq!(forced.unix_ms, 10_500);
    assert_old_primary_stays_a_replica(&plane, "b");
}

#[test]
fn a_forced_promotion_across_generations_gives_up_an_unknown_count() {
    let (plane, _) = primary_lost(&[("e", 40, (2, 40))]);
    force(&plane, "e", true).unwrap();
    let plan = plane.plan().unwrap();
    assert_eq!(plan.forced_promotions[0].records_given_up, None);
}

#[test]
fn a_shard_with_a_serving_primary_takes_no_forced_promotion() {
    let plane = plane();
    let primary = register(&plane, "a", "http://a", "az-a", 100);
    report_at(
        &plane,
        &primary,
        ShardReplicaRole::Primary,
        15,
        (1, 15),
        100,
    )
    .unwrap();
    let replica = register(&plane, "b", "http://b", "az-b", 100);
    report_at(
        &plane,
        &replica,
        ShardReplicaRole::Replica,
        10,
        (1, 10),
        100,
    )
    .unwrap();
    let refused = force(&plane, "b", true).expect_err("the primary serves");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("serving primary on node \"a\""));
    assert!(plane.plan().unwrap().forced_promotions.is_empty());
}
