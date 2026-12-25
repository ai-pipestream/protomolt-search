//! When a copy of a shard counts toward its replication factor, when it is
//! stale and gets replaced, and when its standing is not known yet.

use crate::control_plane::reconcile::{copy_standing, CopyStanding};
use crate::control_plane::state::{StoredEarlierLog, StoredLogPosition, StoredReplica, StoredRole};

fn copy(node: &str, role: StoredRole, position: Option<(&str, u64)>, revision: u64) -> StoredReplica {
    StoredReplica {
        shard_id: "s0".into(),
        node_id: node.into(),
        addr: format!("{node}:1"),
        generation: 1,
        hash_lo: 0,
        hash_hi: u64::MAX,
        slot_offset: 0,
        slot_limit: None,
        rows: 10,
        bytes: 0,
        role,
        ready: true,
        scoring_fingerprint: "scoring".into(),
        analysis_fingerprint: "analysis".into(),
        immutable_segments: 0,
        tombstones: 0,
        log_position: position.map(|(log_id, clock)| StoredLogPosition {
            log_id: log_id.into(),
            wal_generation: 1,
            clock,
            earlier: Vec::new(),
        }),
        reported_revision: revision,
    }
}

/// A primary on node a at clock 20 of log "log-c", which it wrote under
/// as "log-a" through clock 8 and as "log-b" through clock 12, reported
/// at revision `revision`.
fn restarted_primary(revision: u64) -> StoredReplica {
    let mut primary = copy("a", StoredRole::Primary, Some(("log-c", 20)), revision);
    let position = primary.log_position.as_mut().unwrap();
    position.earlier = vec![
        StoredEarlierLog {
            log_id: "log-a".into(),
            end_clock: 8,
        },
        StoredEarlierLog {
            log_id: "log-b".into(),
            end_clock: 12,
        },
    ];
    primary
}

#[test]
fn a_copy_in_the_live_log_or_an_earlier_id_counts() {
    let primary = restarted_primary(5);
    for (log, clock) in [("log-c", 3), ("log-c", 20), ("log-b", 12), ("log-a", 8), ("log-a", 0)] {
        let replica = copy("b", StoredRole::Replica, Some((log, clock)), 4);
        assert_eq!(copy_standing(&primary, &replica), CopyStanding::Counts, "{log} at {clock}");
    }
}

#[test]
fn a_copy_past_where_an_earlier_id_ended_is_stale() {
    // Clock 9 of "log-a" is a record the restarted log does not have.
    let primary = restarted_primary(5);
    let replica = copy("b", StoredRole::Replica, Some(("log-a", 9)), 4);
    assert_eq!(copy_standing(&primary, &replica), CopyStanding::Stale);
}

#[test]
fn a_copy_in_an_earlier_generation_of_the_same_id_is_stale() {
    let primary = restarted_primary(5);
    let mut replica = copy("b", StoredRole::Replica, Some(("log-a", 3)), 4);
    replica.log_position.as_mut().unwrap().wal_generation = 0;
    replica.generation = primary.generation;
    assert_eq!(copy_standing(&primary, &replica), CopyStanding::Stale);
}

#[test]
fn a_copy_ahead_of_its_primary_report_waits_for_the_next_one() {
    // The copy read under an id the primary drew after its last report:
    // neither counted nor replaced until the primary reports again.
    let primary = restarted_primary(5);
    let replica = copy("b", StoredRole::Replica, Some(("log-d", 21)), 6);
    assert_eq!(copy_standing(&primary, &replica), CopyStanding::Unconfirmed);
    let reported_again = restarted_primary(7);
    assert_eq!(copy_standing(&reported_again, &replica), CopyStanding::Stale);
}

#[test]
fn a_copy_with_no_position_is_unconfirmed_and_an_unready_one_unmatched() {
    let primary = restarted_primary(5);
    assert_eq!(
        copy_standing(&primary, &copy("b", StoredRole::Replica, None, 4)),
        CopyStanding::Unconfirmed
    );
    let mut unready = copy("b", StoredRole::Replica, Some(("log-c", 20)), 4);
    unready.ready = false;
    assert_eq!(copy_standing(&primary, &unready), CopyStanding::Unmatched);
    let mut rescored = copy("b", StoredRole::Replica, Some(("log-c", 20)), 4);
    rescored.scoring_fingerprint = "other".into();
    assert_eq!(copy_standing(&primary, &rescored), CopyStanding::Unmatched);
}

#[test]
fn every_copy_counts_while_the_primary_states_no_position() {
    let primary = copy("a", StoredRole::Primary, None, 5);
    let replica = copy("b", StoredRole::Replica, Some(("log-x", 1)), 6);
    assert_eq!(copy_standing(&primary, &replica), CopyStanding::Counts);
    assert_eq!(copy_standing(&primary, &primary), CopyStanding::Counts);
}
