//! A primary an operator gave up (`give-up-copy`): the furthest ready replica in
//! its log takes over, recorded as a forced promotion with what it gave up.

use crate::control_plane::state::StoredAction;
use crate::pb::ClusterPlan;

use super::needed_copies::{moved_away, queue_removal, removals_at};
use super::*;

fn plane() -> DurableControlPlane {
    DurableControlPlane::in_memory(ControlPolicy {
        replication_factor: 3,
        ..Default::default()
    })
}

/// s0 over the whole hash space, as `role`, at clock `clock` of WAL generation
/// 1 of `log`, with as many rows.
fn copy(role: ShardReplicaRole, clock: u64, log: &str) -> ShardReplicaState {
    ShardReplicaState {
        slot_limit: Some(1 << 20),
        log_position: Some(crate::pb::LogPosition {
            wal_generation: 1,
            clock,
            log_id: log.into(),
            ..Default::default()
        }),
        ..replica_state("s0", role, clock, 1, 0..=u64::MAX)
    }
}

/// What node `a`'s agent reports once `give-up-copy` has recorded the removal.
fn gone(clock: u64) -> ShardReplicaState {
    ShardReplicaState {
        ready: false,
        removed: true,
        given_up: true,
        role: ShardReplicaRole::Replica as i32,
        ..copy(ShardReplicaRole::Primary, clock, "log-a")
    }
}

/// a holds the primary at clock 100, b and c ready replicas at the clocks and in
/// the logs given, reported in that order.
fn three(b: (u64, &str), c: (u64, &str)) -> (DurableControlPlane, NodeLease) {
    let plane = plane();
    let [a, nb, nc] =
        ["a", "b", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 0));
    report_replica(&plane, &a, copy(ShardReplicaRole::Primary, 100, "log-a"), 0);
    report_replica(&plane, &nb, copy(ShardReplicaRole::Replica, b.0, b.1), 0);
    report_replica(&plane, &nc, copy(ShardReplicaRole::Replica, c.0, c.1), 0);
    plane.reconcile(false, 0).unwrap();
    (plane, a)
}

fn primary_of(plan: &ClusterPlan) -> Option<(String, u64)> {
    let mut copies = plan.replicas.iter();
    let primary = copies.find(|copy| copy.role() == ShardReplicaRole::Primary)?;
    Some((primary.node_id.clone(), primary.rows))
}

fn promotion_refusals(plan: &ClusterPlan) -> Vec<String> {
    let refusals = plan.refused_actions.iter();
    let promotions = refusals.filter(|it| it.kind() == PlacementActionKind::PromoteReplica);
    promotions.map(|it| it.reason.clone()).collect()
}

/// b is further along in a's log, c has more rows and the later node id: the
/// clock decides, b takes over, and the plan says that 5 records were given up.
#[test]
fn the_furthest_replica_takes_over_from_a_given_up_primary() {
    let (plane, a) = three((95, "log-a"), (90, "log-a"));
    for (node, clock, rows) in [("b", 95, 90), ("c", 90, 95)] {
        let lease = register(&plane, node, &format!("http://{node}"), node, 1);
        let held = ShardReplicaState {
            rows,
            ..copy(ShardReplicaRole::Replica, clock, "log-a")
        };
        report_replica(&plane, &lease, held, 1);
    }
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(primary_of(&plan), Some(("b".into(), 90)));
    let [forced] = &plan.forced_promotions[..] else {
        panic!("{:?}", plan.forced_promotions);
    };
    assert_eq!((&*forced.node_id, &*forced.replaced_node_id), ("b", "a"));
    assert_eq!(forced.records_given_up, Some(5));
    assert_eq!(promotion_refusals(&plan), Vec::<String>::new());
}

/// a has removed its copy, but nobody gave it up: also with a removal of it
/// listed or none, nothing is given up, and a replica that is behind stays one.
#[test]
fn a_removal_that_is_not_given_up_gives_nothing_up() {
    for listed in [false, true] {
        let (plane, a) = three((90, "log-a"), (95, "log-a"));
        if listed {
            plane.lock_state().unwrap().actions.push(StoredAction {
                action_id: 77,
                kind: PlacementActionKind::DropReplica as i32,
                shard_id: "s0".into(),
                peer_shard_id: String::new(),
                peer_source_generation: 0,
                source_node_id: "a".into(),
                target_node_id: "a".into(),
                source_generation: 7,
                target_generation: 7,
                hash_lo: 0,
                hash_hi: u64::MAX,
                reason: "test".into(),
                child_slot_ranges: Vec::new(),
            });
        }
        let removed = ShardReplicaState {
            given_up: false,
            ..gone(100)
        };
        report_replica(&plane, &a, removed, 1);
        let (plan, _) = plane.reconcile(false, 1).unwrap();
        assert_eq!(primary_of(&plan), Some(("a".into(), 100)), "{listed}");
        assert_eq!(plan.forced_promotions, []);
        let refusals = promotion_refusals(&plan);
        assert!(
            refusals
                .iter()
                .any(|reason| reason.contains("has no primary: the primary on node \"a\"")),
            "{refusals:?}"
        );
    }
}

/// a is given up, b is ready and behind, and c has all that a reported but is
/// not ready yet: nothing is given up while c can come, and the plan names it.
#[test]
fn a_given_up_primary_waits_for_a_copy_that_has_all_it_had() {
    let (plane, a) = three((90, "log-a"), (100, "log-a"));
    let c = register(&plane, "c", "http://c", "c", 1);
    let waits = ShardReplicaState {
        ready: false,
        ..copy(ShardReplicaRole::Replica, 100, "log-a")
    };
    report_replica(&plane, &c, waits, 1);
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(primary_of(&plan), Some(("a".into(), 100)));
    assert_eq!(plan.forced_promotions, []);
    let refusals = promotion_refusals(&plan);
    assert!(
        refusals
            .iter()
            .any(|reason| reason.contains("the copy on node \"c\" has all")),
        "{refusals:?}"
    );
    report_replica(&plane, &c, copy(ShardReplicaRole::Replica, 100, "log-a"), 2);
    let (plan, _) = plane.reconcile(false, 2).unwrap();
    assert_eq!(primary_of(&plan), Some(("c".into(), 100)));
    assert_eq!(plan.forced_promotions, []);
}

/// c has all that a reported, but its node has removed it: that copy cannot
/// come back, so b takes over from the given-up primary.
#[test]
fn a_complete_copy_that_is_removed_is_not_waited_for() {
    let (plane, a) = three((90, "log-a"), (100, "log-a"));
    let c = register(&plane, "c", "http://c", "c", 1);
    let removed = ShardReplicaState {
        ready: false,
        removed: true,
        ..copy(ShardReplicaRole::Replica, 100, "log-a")
    };
    report_replica(&plane, &c, removed, 1);
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(primary_of(&plan), Some(("b".into(), 90)));
    let [forced] = &plan.forced_promotions[..] else {
        panic!("{:?}", plan.forced_promotions);
    };
    assert_eq!(forced.records_given_up, Some(10));
}

/// Neither replica follows a's log: the shard stays without a primary, and the
/// refusal names it and the log.
#[test]
fn a_given_up_primary_with_no_replica_in_its_log_is_not_replaced() {
    let (plane, a) = three((100, "log-b"), (100, "log-c"));
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(primary_of(&plan), Some(("a".into(), 100)));
    assert_eq!(plan.forced_promotions, []);
    assert_eq!(
        promotion_refusals(&plan),
        [
            "shard \"s0\": its primary on node \"a\" was given up, and no ready replica follows \
          its log \"log-a\" generation 1 (ready replicas on: b, c); force one with \
          ForcePromoteReplica"
        ]
    );
}

fn state_of(role: ShardReplicaRole, rows: u64) -> ShardReplicaState {
    replica_state("s0", role, rows, 1, 0..=u64::MAX)
}

/// From the first review: s0 moved from a to b, and a's node was told to remove
/// its copy and did. b is lost before the plan is made again, so a is the
/// primary once more and its removal is off the list. Nobody ran give-up-copy:
/// c, 3 records behind, does not take over, and b does when it is back.
#[test]
fn the_planes_own_removal_is_not_an_operators() {
    let (plane, [_, b]) = moved_away();
    let lost = b.expires_unix_ms;
    let [a, c] = ["a", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, lost - 1));
    report_replica(
        &plane,
        &a,
        state_of(ShardReplicaRole::Replica, 10),
        lost - 1,
    );
    report_replica(&plane, &c, state_of(ShardReplicaRole::Replica, 7), lost - 1);
    assert_eq!(
        removals_at(&plane, lost - 1),
        (vec!["a".into()], "b".into())
    );
    assert_eq!(removals_at(&plane, lost), (vec![], "a".into()));
    let gone = ShardReplicaState {
        ready: false,
        removed: true,
        ..state_of(ShardReplicaRole::Replica, 10)
    };
    report_replica(&plane, &a, gone, lost + 1);
    let (plan, _) = plane.reconcile(false, lost + 1).unwrap();
    assert_eq!(plan.forced_promotions, []);
    assert_ne!(primary_of(&plan).map(|it| it.0), Some("c".into()));
    let b = register(&plane, "b", "http://b", "b", lost + 2);
    report_replica(
        &plane,
        &b,
        state_of(ShardReplicaRole::Replica, 10),
        lost + 2,
    );
    let (plan, _) = plane.reconcile(false, lost + 2).unwrap();
    assert_eq!(primary_of(&plan), Some(("b".into(), 10)));
    assert_eq!(plan.forced_promotions, []);
}

/// From the first review: b, with every record, was to go and took over; its
/// node removed it. That gives up none of its 40 records to c.
#[test]
fn a_replica_to_go_that_took_over_is_not_given_up() {
    let (plane, _) = three((100, "log-a"), (60, "log-a"));
    let [b, c] = ["b", "c"].map(|id| register(&plane, id, &format!("http://{id}"), id, 5_000));
    report_replica(&plane, &b, state_of(ShardReplicaRole::Replica, 100), 5_000);
    report_replica(&plane, &c, state_of(ShardReplicaRole::Replica, 60), 5_000);
    queue_removal(&plane, &b, "s0");
    assert_eq!(removals_at(&plane, 10_001), (vec![], "b".into()));
    let gone = ShardReplicaState {
        ready: false,
        removed: true,
        ..state_of(ShardReplicaRole::Replica, 100)
    };
    report_replica(&plane, &b, gone, 10_002);
    let (plan, _) = plane.reconcile(false, 10_002).unwrap();
    assert_eq!(plan.forced_promotions, [], "{:?}", primary_of(&plan));
}

/// a is given up, and so is c, which had all that a reported: nothing is left
/// to wait for, so b takes over, 10 records behind.
#[test]
fn a_given_up_primary_does_not_wait_for_a_copy_that_is_gone_as_well() {
    let (plane, a) = three((90, "log-a"), (100, "log-a"));
    let c = register(&plane, "c", "http://c", "c", 1);
    report_replica(&plane, &c, gone(100), 1);
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(primary_of(&plan), Some(("b".into(), 90)));
    let forced = plan.forced_promotions.iter().map(|it| it.records_given_up);
    assert_eq!(forced.collect::<Vec<_>>(), [Some(10)]);
}

/// a is given up, and only c, whose node is emptied, has all that a reported:
/// the plan says that c's node has to register again, as no force goes there.
#[test]
fn a_complete_copy_on_a_node_that_is_emptied_is_named_with_the_way_out() {
    let (plane, a) = three((90, "log-a"), (100, "log-a"));
    let c = register(&plane, "c", "http://c", "c", 1);
    let emptied = crate::pb::DrainNodeRequest {
        collection: String::new(),
        node_id: "c".into(),
        lease_token: c.lease_token,
    };
    plane.drain(emptied, 1).unwrap();
    report_replica(&plane, &a, gone(100), 1);
    let (plan, _) = plane.reconcile(false, 1).unwrap();
    assert_eq!(plan.forced_promotions, []);
    let refusals = promotion_refusals(&plan);
    assert!(
        refusals.iter().any(
            |it| it.contains("node \"c\" is being emptied") && it.contains("restart its agent")
        ),
        "{refusals:?}"
    );
}
