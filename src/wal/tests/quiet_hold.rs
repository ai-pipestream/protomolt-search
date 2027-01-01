//! A log held for the plane (`WalWriter::hold_for_the_plane`) takes no record
//! that changes the shard, says no more that it is quiet once the quiet ends, and
//! takes records again once the plane has heard.

use super::quiet::{flush_marker, taken_over, NamedOp};
use super::*;

fn held(dir: &Path) -> WalWriter {
    let mut log = taken_over(dir);
    log.hold_for_the_plane();
    log
}

#[test]
fn a_held_log_refuses_each_record_that_changes_the_shard_and_keeps_its_clock() {
    let ops: Vec<NamedOp> = vec![
        ("vector", || add_op(9)),
        ("document", || doc_op(9)),
        ("binding", || wal_record::Op::Bind(logged_binding())),
    ];
    for (kind, op) in ops {
        let dir = tempdir(&format!("quiet-held-{kind}"));
        let mut log = held(&dir);
        let before = log.high_watermark();
        let refused = log.append(op()).unwrap_err();
        assert!(
            refused.to_string().contains("nothing is stored"),
            "{kind}: {refused}"
        );
        assert_eq!(log.high_watermark(), before, "{kind}");
        assert_eq!(log.quiet_since(), Some(2), "{kind}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn a_held_log_takes_flush_markers() {
    let dir = tempdir("quiet-held-flush");
    let mut log = held(&dir);
    log.append(flush_marker(2)).unwrap();
    assert_eq!(log.quiet_since(), Some(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The node ends the quiet before it tells the plane: from then on the log says
/// it is not quiet, also while it still refuses records; once the plane has heard,
/// records go in.
#[test]
fn an_ended_quiet_stays_ended_and_the_plane_lifts_the_hold() {
    let dir = tempdir("quiet-held-ended");
    let mut log = held(&dir);
    log.end_quiet();
    assert_eq!(log.quiet_since(), None);
    assert!(log.append(add_op(9)).is_err());
    log.plane_has_heard();
    log.append(add_op(9)).unwrap();
    assert_eq!(log.quiet_since(), None);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A log that follows again takes the records of its primary.
#[test]
fn a_log_released_for_the_plane_takes_records() {
    let dir = tempdir("quiet-held-released");
    let mut log = held(&dir);
    log.release_for_the_plane();
    log.append(add_op(9)).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A compaction goes on with the hold of the log it was made from.
#[test]
fn a_log_made_from_a_held_one_is_held() {
    let dir = tempdir("quiet-held-compacted");
    let before = held(&dir);
    let other = tempdir("quiet-held-compacted-new");
    let mut after = WalWriter::create(&other, manifest(4)).unwrap();
    after.take_quiet_hold(&before);
    assert!(after.holds_for_the_plane());
    assert!(after.append(add_op(0)).is_err());
    std::fs::remove_dir_all(&dir).unwrap();
    std::fs::remove_dir_all(&other).unwrap();
}

/// A new takeover at a later place can be quiet again after an ended quiet.
#[test]
fn a_new_takeover_can_be_quiet_again() {
    let dir = tempdir("quiet-held-again");
    let mut log = held(&dir);
    log.end_quiet();
    log.plane_has_heard();
    log.append(add_op(9)).unwrap();
    log.takes_in(vec![EarlierLog {
        log_id: "another log".into(),
        end_clock: 5,
    }])
    .unwrap();
    assert_eq!(log.quiet_since(), Some(log.high_watermark()));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An answer lifts the hold it was asked for, also when the hold was set again
/// while it stood, and not one that started since: after a release, or after the
/// log took others in at a new place.
#[test]
fn an_answer_lifts_the_hold_that_asked_it_alone() {
    let dir = tempdir("quiet-held-number");
    let mut log = held(&dir);
    let asked = log.hold_number().unwrap();
    log.hold_for_the_plane();
    log.plane_has_heard_of(asked);
    assert_eq!(log.hold_number(), None, "a repeated hold is the same one");
    log.hold_for_the_plane();
    let asked = log.hold_number().unwrap();
    log.release_for_the_plane();
    log.hold_for_the_plane();
    log.plane_has_heard_of(asked);
    assert!(
        log.holds_for_the_plane(),
        "a hold after a release is a new one"
    );
    let asked = log.hold_number().unwrap();
    log.takes_in(vec![EarlierLog {
        log_id: "another log".into(),
        end_clock: 5,
    }])
    .unwrap();
    log.plane_has_heard_of(asked);
    assert!(
        log.holds_for_the_plane(),
        "a hold at a new place is a new one"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
