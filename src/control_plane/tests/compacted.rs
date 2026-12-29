//! Which copies take over from a primary whose log a compaction made from
//! another one.

use crate::pb::{LogOrigin, LogPosition};

use super::promotion::renew;
use super::*;

/// The log "before" ends at clock 15, and the one that a compaction made from it
/// had that much at its own clock 8.
const ORIGIN: fn() -> LogOrigin = || LogOrigin {
    wal_generation: 1,
    log_id: "before".into(),
    end_clock: Some(15),
    clock: Some(8),
};

fn before(clock: u64) -> LogPosition {
    LogPosition {
        wal_generation: 1,
        clock,
        log_id: "before".into(),
        made_from: None,
    }
}

fn after(clock: u64, made_from: Option<LogOrigin>) -> LogPosition {
    LogPosition {
        wal_generation: 2,
        clock,
        log_id: "after".into(),
        made_from,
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
        // Two rows were deleted before the compaction, which has dropped them.
        let rows = if position.log_id == "after" { 8 } else { 10 };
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
