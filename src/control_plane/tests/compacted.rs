//! Which copies take over from a primary whose log a compaction made from
//! another one.

use crate::pb::{ClusterPlan, LogOrigin, LogPosition};

use super::promotion::renew;
use super::*;

/// The log "before" ends at clock 15, and the one that a compaction made from it
/// had that much at its own clock 8.
const ORIGIN: fn() -> LogOrigin = || LogOrigin {
    wal_generation: 1,
    log_id: "before".into(),
    end_clock: Some(15),
    clock: Some(8),
    earlier: Vec::new(),
    quiet_since: None,
};

fn before(clock: u64) -> LogPosition {
    LogPosition {
        wal_generation: 1,
        clock,
        log_id: "before".into(),
        made_from: None,
        earlier: Vec::new(),
        took_in: Vec::new(),
        quiet_since: None,
    }
}

fn after(clock: u64, made_from: Option<LogOrigin>) -> LogPosition {
    LogPosition {
        wal_generation: 2,
        clock,
        log_id: "after".into(),
        made_from,
        earlier: Vec::new(),
        took_in: Vec::new(),
        quiet_since: None,
    }
}

/// The node of the primary, which is at `primary`, is lost. Returns why the copy
/// at `copy` does not take over, if it does not.
fn refusal(primary: LogPosition, copy: LogPosition) -> Option<String> {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 2,
        ..Default::default()
    });
    for (node, position, role) in [
        ("a", primary, ShardReplicaRole::Primary),
        ("c", copy, ShardReplicaRole::Replica),
    ] {
        let lease = register(&plane, node, &format!("http://{node}"), node, 100);
        // Two rows were deleted before the compaction, which has dropped them;
        // "fewer" is a compaction that dropped two more.
        let rows = match position.log_id.as_str() {
            "after" => 8,
            "fewer" => 6,
            _ => 10,
        };
        let held = ShardReplicaState {
            log_position: Some(position),
            ..replica_state("s0", role, rows, 1, 0..=u64::MAX)
        };
        report_replica(&plane, &lease, held, 100);
        if node == "c" {
            renew(&plane, &lease, 5_000);
        }
    }
    let (plan, _) = plane.reconcile(false, 10_101).unwrap();
    let mut copies = plan.replicas.iter();
    let copy = copies.find(|copy| copy.node_id == "c").unwrap();
    let refused = plan.refused_actions.first().map(|it| it.reason.clone());
    assert_eq!(copy.role() == ShardReplicaRole::Primary, refused.is_none());
    refused
}

#[test]
fn a_copy_that_read_the_log_to_its_end_takes_over_from_the_compacted_one() {
    assert_eq!(refusal(after(8, Some(ORIGIN())), before(15)), None);
}

#[test]
fn a_copy_that_lacks_a_record_before_the_compaction_or_after_it_does_not() {
    let why = refusal(after(8, Some(ORIGIN())), before(14)).unwrap();
    assert!(why.contains(
        "node \"c\" is at clock 14 of the log before the primary's compaction, 1 records \
         before its end, and lacks what the primary wrote in 0 records after it"
    ));
    let why = refusal(after(9, Some(ORIGIN())), before(15)).unwrap();
    assert!(why.contains(
        "node \"c\" is at clock 15 of the log before the primary's compaction, 0 records \
         before its end, and lacks what the primary wrote in 1 records after it"
    ));
}

/// The node of the primary compacted the shard and was lost before it said so.
#[test]
fn a_copy_in_the_compacted_log_takes_over_from_the_log_before() {
    assert_eq!(refusal(before(15), after(8, Some(ORIGIN()))), None);
    assert_eq!(refusal(before(12), after(9, Some(ORIGIN()))), None);
    // It has not read all that came from the log before.
    refusal(before(15), after(7, Some(ORIGIN()))).unwrap();
    // The primary went on in the log before, as after a compaction undone.
    refusal(before(16), after(8, Some(ORIGIN()))).unwrap();
}

/// Compactions made the logs of the primary and of the copy from one. The primary
/// has written nothing since, so it has the rows that the log before ended with.
#[test]
fn a_copy_in_another_compaction_of_the_same_log_takes_over_from_an_unchanged_one() {
    let other = |clock, end_clock, origin| LogPosition {
        log_id: "other".into(),
        ..after(
            clock,
            Some(LogOrigin {
                end_clock: Some(end_clock),
                clock: Some(5),
                ..origin
            }),
        )
    };
    let primary = || after(8, Some(ORIGIN()));
    for (clock, end_clock) in [(5, 15), (7, 15), (5, 16)] {
        assert_eq!(refusal(primary(), other(clock, end_clock, ORIGIN())), None);
    }
    // It lacks the end of the log before, or has not read all that came from there.
    refusal(primary(), other(9, 14, ORIGIN())).unwrap();
    refusal(primary(), other(4, 15, ORIGIN())).unwrap();
    // The primary has written since.
    refusal(after(9, Some(ORIGIN())), other(9, 15, ORIGIN())).unwrap();
    let unknown = LogOrigin {
        log_id: "another".into(),
        ..ORIGIN()
    };
    refusal(primary(), other(5, 15, unknown)).unwrap();
    // Its compaction dropped more deleted rows than that of the primary.
    let fewer = LogPosition {
        log_id: "fewer".into(),
        ..other(5, 15, ORIGIN())
    };
    assert_eq!(refusal(primary(), fewer), None);
}

/// A log says nothing about another one without a whole note that names it.
#[test]
fn two_logs_without_a_whole_note_between_them_are_not_comparable() {
    let torn = [
        LogOrigin::default(),
        LogOrigin {
            log_id: String::new(),
            ..ORIGIN()
        },
        LogOrigin {
            end_clock: None,
            ..ORIGIN()
        },
        LogOrigin {
            clock: None,
            ..ORIGIN()
        },
    ];
    let others = [
        LogOrigin {
            log_id: "another".into(),
            ..ORIGIN()
        },
        LogOrigin {
            wal_generation: 0,
            ..ORIGIN()
        },
    ];
    let notes = torn.into_iter().chain(others).map(Some);
    for note in notes.chain([None]) {
        for (primary, copy) in [
            (after(8, note.clone()), before(15)),
            (before(15), after(8, note.clone())),
        ] {
            let why = refusal(primary, copy).unwrap();
            assert!(why.contains("not comparable"), "{note:?}: {why}");
        }
    }
}

/// The plan once the node of the primary, which was at `primary`, is lost,
/// with the copies at `copies`; a removal is queued of those in `to_go`.
pub(super) fn lost_primary(
    primary: LogPosition,
    copies: [(&str, LogPosition); 2],
    to_go: &[&str],
) -> ClusterPlan {
    let plane = DurableControlPlane::in_memory(ControlPolicy {
        lease_ms: 10_000,
        replication_factor: 3,
        ..Default::default()
    });
    let all = [("a", primary, ShardReplicaRole::Primary)].into_iter();
    let copies = copies.map(|(node, position)| (node, position, ShardReplicaRole::Replica));
    for (node, position, role) in all.chain(copies) {
        let lease = register(&plane, node, &format!("http://{node}"), node, 100);
        let held = ShardReplicaState {
            log_position: Some(position),
            ..replica_state("s0", role, 10, 1, 0..=u64::MAX)
        };
        report_replica(&plane, &lease, held, 100);
        if node != "a" {
            renew(&plane, &lease, 5_000);
        }
        if to_go.contains(&node) {
            super::needed_copies::queue_removal(&plane, &lease, "s0");
        }
    }
    plane.reconcile(false, 10_101).unwrap().0
}

pub(super) fn primary_of(plan: &ClusterPlan) -> Option<String> {
    let mut copies = plan.replicas.iter();
    let primary = copies.find(|copy| copy.role() == ShardReplicaRole::Primary);
    primary.map(|it| it.node_id.clone())
}

/// The node of the primary is lost, and both copies have all that it had
/// reported. `c` is still at the end of the log before the compaction, `d` is in
/// the compacted one and has read more there. The numbers of two logs say
/// nothing about each other: `d` has all that `c` has, and more.
fn successor(primary: LogPosition, c: LogPosition, d: LogPosition) -> String {
    primary_of(&lost_primary(primary, [("c", c), ("d", d)], &[])).unwrap()
}

/// A copy with more records takes over although its removal is queued, and
/// one that stays has fewer: the removal waits instead.
#[test]
fn the_copy_with_more_records_takes_over_before_one_that_stays() {
    let plan = lost_primary(before(10), [("c", before(12)), ("d", before(15))], &["d"]);
    assert_eq!(primary_of(&plan).as_deref(), Some("d"));
}

/// `c` and `d` have the same records, and the node id order would choose `c`;
/// `c` is to go, so `d`, which stays, takes over.
#[test]
fn of_copies_alike_the_one_that_stays_takes_over() {
    for (to_go, chosen) in [("c", "d"), ("d", "c")] {
        let plan = lost_primary(before(10), [("c", before(12)), ("d", before(12))], &[to_go]);
        assert_eq!(primary_of(&plan).as_deref(), Some(chosen), "{to_go} to go");
    }
}

/// `c` has read the log before to its end. `d` is in a log that a second
/// compaction made from the one after it. Both have all that the primary
/// reported, and neither shows that it has all the other has: no copy is
/// chosen, and the refusal names both.
#[test]
fn copies_in_logs_that_do_not_compare_are_named_and_not_chosen() {
    let d = LogPosition {
        wal_generation: 3,
        clock: 5,
        log_id: "later".into(),
        made_from: Some(LogOrigin {
            wal_generation: 2,
            log_id: "after".into(),
            end_clock: Some(8),
            clock: Some(3),
            earlier: Vec::new(),
            quiet_since: None,
        }),
        earlier: Vec::new(),
        took_in: Vec::new(),
        quiet_since: None,
    };
    let plan = lost_primary(after(8, Some(ORIGIN())), [("c", before(15)), ("d", d)], &[]);
    let wanted = PlacementActionKind::PromoteReplica as i32;
    let refused = plan.refused_actions.iter().find(|it| it.kind == wanted);
    let why = &refused.expect("a refused promotion").reason;
    assert_eq!(primary_of(&plan).as_deref(), Some("a"), "{why}");
    assert!(
        why.contains(r#"["c", "d"]"#) && why.contains("neither has all"),
        "{why}"
    );
}

#[test]
fn the_copy_with_more_rows_takes_over_whichever_log_it_is_in() {
    let d = || after(12, Some(ORIGIN()));
    let last_reported = [after(8, Some(ORIGIN())), before(15), before(12)];
    let chosen = last_reported.map(|primary| successor(primary, before(15), d()));
    assert_eq!(chosen, ["d", "d", "d"]);
}

/// A copy with fewer rows than its primary does not take over at the same clock
/// of the same log, compacted or not.
#[test]
fn a_copy_with_fewer_rows_in_the_compacted_log_does_not_take_over() {
    for made_from in [None, Some(ORIGIN())] {
        let plane = DurableControlPlane::in_memory(ControlPolicy {
            lease_ms: 10_000,
            replication_factor: 2,
            ..Default::default()
        });
        for (node, rows, role) in [
            ("a", 15, ShardReplicaRole::Primary),
            ("c", 14, ShardReplicaRole::Replica),
        ] {
            let lease = register(&plane, node, &format!("http://{node}"), node, 100);
            let held = ShardReplicaState {
                log_position: Some(after(12, made_from.clone())),
                ..replica_state("s0", role, rows, 1, 0..=u64::MAX)
            };
            report_replica(&plane, &lease, held, 100);
            if node == "c" {
                renew(&plane, &lease, 5_000);
            }
        }
        let (plan, _) = plane.reconcile(false, 10_101).unwrap();
        let refused = plan.refused_actions.first().map(|it| it.reason.clone());
        let refused = refused.unwrap_or_else(|| panic!("promoted, made from {made_from:?}"));
        assert!(
            refused.contains("holds 14 rows, fewer than the primary's 15"),
            "{refused}"
        );
    }
}
