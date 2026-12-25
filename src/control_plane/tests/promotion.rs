//! Promotion only of a replica that holds the primary's acknowledged
//! writes, and the forced promotion that gives them up.

use crate::pb::{
    ClusterPlan, CompletePlacementActionRequest, ForcePromoteReplicaRequest, LogPosition,
};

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

/// Report `lease`'s copy of s0 with `rows` rows at `clock` of generation
/// `generation` of log "log-a", node a's.
fn report_at(
    plane: &DurableControlPlane,
    lease: &NodeLease,
    role: ShardReplicaRole,
    rows: u64,
    position: (u64, u64),
    now: u64,
) -> Result<(), tonic::Status> {
    report_in_log_of("log-a", plane, lease, role, rows, position, now)
}

/// [`report_at`], at a position of the log `log`.
fn report_in_log_of(
    log: &str,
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
        log_id: log.into(),
        earlier: Vec::new(),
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

/// A delete adds a record and no row: a replica that lacks only deletes
/// holds as many rows as its primary, and its clock alone tells.
#[test]
fn a_replica_that_lacks_only_deletes_is_not_promoted() {
    let (_, plan) = primary_lost(&[("b", 15, (1, 10))]);
    assert_eq!(role_of(&plan, "b"), ShardReplicaRole::Replica as i32);
    assert!(promote_refusal(&plan).contains("5 records behind"));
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
        reason.contains("node \"e\" follows log \"log-a\" generation 2"),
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

/// Every log numbers its own records. Once c has taken over from a, a
/// copy that followed a's log stands at a higher number of the same
/// generation than c's own log, and lacks c's ten deletes: it is not
/// promoted.
#[test]
fn a_position_in_another_log_is_not_comparable() {
    let (plane, plan) = primary_lost(&[("c", 15, (1, 15)), ("d", 15, (1, 15))]);
    assert_eq!(role_of(&plan, "c"), ShardReplicaRole::Primary as i32);
    let c = register(&plane, "c", "http://c", "az-b", 11_000);
    report_in_log_of(
        "log-c",
        &plane,
        &c,
        ShardReplicaRole::Primary,
        15,
        (1, 12),
        11_000,
    )
    .unwrap();
    let d = register(&plane, "d", "http://d", "az-b", 12_000);
    report_at(&plane, &d, ShardReplicaRole::Replica, 15, (1, 15), 12_000).unwrap();
    renew(&plane, &d, 20_000);
    let (plan, _) = plane.reconcile(false, 21_001).unwrap();
    assert_eq!(role_of(&plan, "c"), ShardReplicaRole::Primary as i32);
    assert_eq!(role_of(&plan, "d"), ShardReplicaRole::Replica as i32);
    let reason = promote_refusal(&plan);
    assert!(
        reason.contains(
            "node \"d\" follows log \"log-a\" generation 1, the primary last \
             reported log \"log-c\" generation 1: not comparable"
        ),
        "{reason}"
    );
}

/// Two shards on a, one with a caught-up replica and one without. The
/// promotion of the first is published although the second has none: until
/// it is, writes to the first still go to a, and are lost with it.
#[test]
fn a_promotion_is_published_while_another_shard_is_refused_one() {
    let plane = plane();
    let half = u64::MAX / 2;
    let a = register(&plane, "a", "http://a", "az-a", 100);
    let b = register(&plane, "b", "http://b", "az-b", 100);
    for (shard, range, behind) in [("s0", 0..=half, 0), ("s1", half + 1..=u64::MAX, 5)] {
        let primary = replica_state(shard, ShardReplicaRole::Primary, 15, 1, range.clone());
        report_replica(&plane, &a, primary, 100);
        let replica = replica_state(shard, ShardReplicaRole::Replica, 15 - behind, 1, range);
        report_replica(&plane, &b, replica, 100);
    }
    let (before, _) = plane.reconcile(false, 100).unwrap();
    let addrs = |plan: &ClusterPlan| -> Vec<String> {
        plan.topology
            .iter()
            .map(|route| route.addr.clone())
            .collect()
    };
    assert_eq!(addrs(&before), ["http://a", "http://a"]);
    renew(&plane, &b, 5_000);
    let (plan, changed) = plane.reconcile(false, AFTER_PRIMARY_LEASE).unwrap();
    assert!(promote_refusal(&plan).contains("\"s1\""));
    assert!(changed);
    assert_eq!(addrs(&plan), ["http://b", "http://a"]);
}

/// While the plane is down no node can renew or report, and the primary
/// may go on taking writes. A plane that starts again gives the leases it
/// finds one lease length to renew in, so the replica that reaches it
/// first is not promoted over a primary that is up.
#[test]
fn a_reopened_plane_does_not_take_old_leases_as_ended() {
    let dir = std::env::temp_dir().join(format!("control-reopened-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let policy = || ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 2,
        ..Default::default()
    };
    let start = crate::control_plane::state::now_ms();
    let plane = DurableControlPlane::open(dir.join("state.json"), policy()).unwrap();
    // Both leases end long before the plane is opened again.
    let granted = start - 60_000;
    let a = register(&plane, "a", "http://a", "az-a", granted);
    let primary = ShardReplicaRole::Primary;
    report_at(&plane, &a, primary, 15, (1, 15), granted).unwrap();
    let b = register(&plane, "b", "http://b", "az-b", granted);
    let replica = ShardReplicaRole::Replica;
    report_at(&plane, &b, replica, 15, (1, 15), granted).unwrap();
    drop(plane);

    let plane = DurableControlPlane::open(dir.join("state.json"), policy()).unwrap();
    let opened = crate::control_plane::state::now_ms();
    let b = register(&plane, "b", "http://b", "az-b", opened);
    report_at(&plane, &b, replica, 15, (1, 15), opened).unwrap();
    let (plan, _) = plane.reconcile(false, opened + 1).unwrap();
    assert_eq!(role_of(&plan, "a"), primary as i32);
    // A primary that does not come back in that time is replaced.
    let b = register(&plane, "b", "http://b", "az-b", opened + 10_001);
    report_at(&plane, &b, replica, 15, (1, 15), opened + 10_001).unwrap();
    let (plan, _) = plane.reconcile(false, opened + 10_002).unwrap();
    assert_eq!(role_of(&plan, "b"), primary as i32);
    drop(plane);
    let _ = std::fs::remove_dir_all(&dir);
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

/// The forced role and the routes it implies are one write: the stored
/// topology names the new primary before any reconcile runs.
#[test]
fn a_forced_promotion_publishes_its_route_in_the_same_write() {
    let (plane, _) = primary_lost(&[("b", 10, (1, 10))]);
    force(&plane, "b", true).unwrap();
    let state = plane.lock_state().unwrap();
    assert_eq!(state.topology.routes[0].addr, "http://b");
}

/// c took over from a; b and d are still in a's log. Neither counts
/// toward the factor of 2 or serves as c's search replica: a new copy goes
/// to e, a node with no copy, and once e follows c's log, b and d are
/// dropped.
#[test]
fn copies_left_in_the_old_log_are_replaced_then_dropped() {
    let (plane, plan) = primary_lost(&[("b", 15, (1, 14)), ("c", 15, (1, 15)), ("d", 15, (1, 14))]);
    assert_eq!(role_of(&plan, "c"), ShardReplicaRole::Primary as i32);
    let mut leases = Vec::new();
    // c reports last: a copy reported after c's last report could hold an
    // id c drew since, so its standing waits for c's next report.
    for node in ["b", "d", "c"] {
        let lease = register(&plane, node, &format!("http://{node}"), "az-b", 11_000);
        let (log, role) = if node == "c" {
            ("log-c", ShardReplicaRole::Primary)
        } else {
            ("log-a", ShardReplicaRole::Replica)
        };
        report_in_log_of(log, &plane, &lease, role, 15, (1, 3), 11_000).unwrap();
        leases.push(lease);
    }
    let e = register(&plane, "e", "http://e", "az-c", 11_000);
    let (plan, _) = plane.reconcile(false, 11_001).unwrap();
    let actions: Vec<(i32, &str)> = plan
        .actions
        .iter()
        .map(|action| (action.kind, action.target_node_id.as_str()))
        .collect();
    assert_eq!(actions, [(PlacementActionKind::CopyReplica as i32, "e")]);
    assert_eq!(plane.lock_state().unwrap().topology.routes[0].replica, None);
    let copy = plan.actions[0].action_id;
    let mut output = replica_state("s0", ShardReplicaRole::Replica, 15, 1, 0..=u64::MAX);
    output.node_id = "e".into();
    output.addr = "http://e".into();
    output.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 3,
        log_id: "log-c".into(),
        earlier: Vec::new(),
    });
    plane
        .complete_action(
            CompletePlacementActionRequest {
                collection: String::new(),
                node_id: "e".into(),
                lease_token: e.lease_token,
                action_id: copy,
                outputs: vec![output],
            },
            11_002,
        )
        .unwrap();
    let (plan, _) = plane.reconcile(false, 11_003).unwrap();
    let mut drops: Vec<&str> = plan
        .actions
        .iter()
        .filter(|action| action.kind == PlacementActionKind::DropReplica as i32)
        .map(|action| action.target_node_id.as_str())
        .collect();
    drops.sort();
    assert_eq!(drops, ["b", "d"]);
    let state = plane.lock_state().unwrap();
    assert_eq!(
        state.topology.routes[0].replica.as_deref(),
        Some("http://e")
    );
}

/// a restarted and wrote under a new id; b's copy is still at a position
/// under a's earlier id, at its end. b keeps counting and serving: the
/// restart queues no copy and no drop.
#[test]
fn a_copy_under_the_primary_earlier_id_still_counts() {
    let plane = plane();
    let a = register(&plane, "a", "http://a", "az-a", 100);
    let b = register(&plane, "b", "http://b", "az-b", 100);
    report_in_log_of("log-a", &plane, &b, ShardReplicaRole::Replica, 8, (1, 8), 100).unwrap();
    let mut primary = replica_state("s0", ShardReplicaRole::Primary, 10, 1, 0..=u64::MAX);
    primary.log_position = Some(LogPosition {
        wal_generation: 1,
        clock: 10,
        log_id: "log-a2".into(),
        earlier: vec![crate::pb::EarlierLog {
            log_id: "log-a".into(),
            end_clock: 8,
        }],
    });
    plane
        .report(
            ReportShardRequest {
                collection: String::new(),
                node_id: a.node_id.clone(),
                lease_token: a.lease_token,
                replica: Some(primary),
            },
            101,
        )
        .unwrap();
    let (plan, _) = plane.reconcile(false, 102).unwrap();
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    let state = plane.lock_state().unwrap();
    assert_eq!(state.topology.routes[0].replica.as_deref(), Some("http://b"));
}

/// b names a log a has not reported: the plan lists b's copy as waiting,
/// and nothing replaces it. Once a reports again without that log, b's
/// copy is stale and a new one goes over it.
#[test]
fn an_unconfirmed_copy_is_listed_until_the_primary_reports() {
    let plane = plane();
    let a = register(&plane, "a", "http://a", "az-a", 100);
    let b = register(&plane, "b", "http://b", "az-b", 100);
    report_at(&plane, &a, ShardReplicaRole::Primary, 10, (1, 10), 100).unwrap();
    report_in_log_of("log-x", &plane, &b, ShardReplicaRole::Replica, 10, (1, 10), 100).unwrap();
    let (plan, _) = plane.reconcile(false, 101).unwrap();
    assert!(plan.actions.is_empty(), "{:?}", plan.actions);
    let waiting = plan
        .refused_actions
        .iter()
        .find(|refused| refused.kind == PlacementActionKind::CopyReplica as i32)
        .expect("the unconfirmed copy is listed");
    assert!(waiting.reason.contains("node \"b\""), "{}", waiting.reason);
    report_at(&plane, &a, ShardReplicaRole::Primary, 10, (1, 10), 102).unwrap();
    let (plan, _) = plane.reconcile(false, 103).unwrap();
    let copies: Vec<(&str, &str)> = plan
        .actions
        .iter()
        .map(|action| (action.target_node_id.as_str(), action.reason.as_str()))
        .collect();
    assert_eq!(copies, [("b", "replace a copy left in another log")]);
}
