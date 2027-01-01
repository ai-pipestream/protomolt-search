//! Where a log is quiet: it took other logs in there, and no record since changes
//! what the shard serves.

use super::*;

fn reopened(generation: &Path) -> WalWriter {
    WalWriter::resume(generation, read_manifest(generation).unwrap()).unwrap()
}

pub(super) fn flush_marker(sealed_rows: u64) -> wal_record::Op {
    wal_record::Op::Flush(crate::pb::wal::FlushMarker { sealed_rows })
}

fn the_log_before(end_clock: u64) -> Vec<EarlierLog> {
    vec![EarlierLog {
        log_id: "the log before".into(),
        end_clock,
    }]
}

/// A copy with two rows that took the log of its primary in, as a takeover does.
pub(super) fn taken_over(dir: &Path) -> WalWriter {
    let mut log = WalWriter::create(dir, manifest(4)).unwrap();
    for id in 0..2 {
        log.append(add_op(id)).unwrap();
    }
    log.takes_in(the_log_before(2)).unwrap();
    log
}

#[test]
fn a_log_that_took_another_in_is_quiet_there_through_flush_markers() {
    let dir = tempdir("quiet-markers");
    let mut log = taken_over(&dir);
    assert_eq!(log.quiet_since(), Some(2));
    log.append(flush_marker(2)).unwrap();
    log.append(flush_marker(2)).unwrap();
    assert_eq!(log.quiet_since(), Some(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_log_that_took_nothing_in_is_not_quiet() {
    let dir = tempdir("quiet-none");
    let mut log = WalWriter::create(&dir, manifest(4)).unwrap();
    assert_eq!(log.quiet_since(), None);
    log.append(add_op(0)).unwrap();
    log.append(flush_marker(1)).unwrap();
    assert_eq!(log.quiet_since(), None);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A record to write, named.
pub(super) type NamedOp = (&'static str, fn() -> wal_record::Op);

/// Each kind of record that changes the shard ends it, in the write of that record.
#[test]
fn each_record_that_changes_the_shard_ends_it() {
    let ops: Vec<NamedOp> = vec![
        ("vector", || add_op(9)),
        ("document", || doc_op(9)),
        ("binding", || wal_record::Op::Bind(logged_binding())),
    ];
    for (kind, op) in ops {
        let dir = tempdir(&format!("quiet-ends-{kind}"));
        let mut log = taken_over(&dir);
        log.append(op()).unwrap();
        assert_eq!(log.quiet_since(), None, "{kind}");
        log.append(flush_marker(3)).unwrap();
        assert_eq!(log.quiet_since(), None, "{kind}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A record on disk ends it for a node that starts again, synced or not; and a
/// node that starts again claims nothing, though its records say it was quiet: the
/// recovery may have cut back records that a client was told of.
#[test]
fn a_restart_ends_it_whatever_the_disk_holds() {
    let dir = tempdir("quiet-restart");
    let mut log = taken_over(&dir);
    log.append(add_op(2)).unwrap();
    let generation = log.dir().to_path_buf();
    drop(log);
    assert_eq!(reopened(&generation).quiet_since(), None);

    let quiet = tempdir("quiet-restart-quiet");
    let mut log = taken_over(&quiet);
    log.append(flush_marker(2)).unwrap();
    log.flush().unwrap();
    let generation = log.dir().to_path_buf();
    drop(log);
    let mut log = reopened(&generation);
    assert_eq!(log.quiet_since(), None);
    log.append(flush_marker(2)).unwrap();
    assert_eq!(log.quiet_since(), None);
    std::fs::remove_dir_all(&dir).unwrap();
    std::fs::remove_dir_all(&quiet).unwrap();
}

/// A takeover later than the rows is a new place to be quiet from.
#[test]
fn a_later_takeover_is_a_new_place() {
    let dir = tempdir("quiet-later");
    let mut log = taken_over(&dir);
    log.append(add_op(2)).unwrap();
    assert_eq!(log.quiet_since(), None);
    log.takes_in(the_log_before(3)).unwrap();
    assert_eq!(log.quiet_since(), Some(3));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The log a compaction makes says where the one before was quiet, and is quiet
/// itself where it took over, until it takes a row.
#[test]
fn a_compaction_carries_it() {
    let dir = tempdir("quiet-compaction");
    let mut before = taken_over(&dir.join("before"));
    before.append(flush_marker(2)).unwrap();
    let mut after = WalWriter::create(&dir.join("after"), manifest(4)).unwrap();
    after.append(add_op(0)).unwrap();
    after.append(add_op(1)).unwrap();
    let mut took_in = before.took_in();
    took_in.push(EarlierLog {
        log_id: before.log_id().to_string(),
        end_clock: 3,
    });
    after.takes_over_from(before.origin_at(3), took_in).unwrap();
    assert_eq!(after.made_from().unwrap().quiet_since, Some(2));
    assert_eq!(after.quiet_since(), Some(2));
    let generation = after.dir().to_path_buf();
    after.flush().unwrap();
    drop(after);
    let read = read_manifest(&generation).unwrap();
    assert_eq!(read.made_from.unwrap().quiet_since, Some(2));

    before.append(add_op(2)).unwrap();
    let mut next = WalWriter::create(&dir.join("next"), manifest(4)).unwrap();
    next.takes_over_from(before.origin_at(4), before.took_in())
        .unwrap();
    assert_eq!(next.made_from().unwrap().quiet_since, None);
    // Nor is the log it makes quiet, though it takes the one before in there.
    assert_eq!(next.quiet_since(), None);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A log that restarted says nothing of being quiet, and neither does the log a
/// compaction makes of it, nor the log a second compaction makes of that one.
#[test]
fn a_compaction_after_a_restart_is_not_quiet() {
    let dir = tempdir("quiet-compaction-restart");
    let mut before = taken_over(&dir.join("before"));
    before.append(flush_marker(2)).unwrap();
    before.flush().unwrap();
    let generation = before.dir().to_path_buf();
    drop(before);
    let before = reopened(&generation);
    assert_eq!(before.quiet_since(), None);
    let compact = |from: &WalWriter, name: &str| {
        let mut log = WalWriter::create(&dir.join(name), manifest(4)).unwrap();
        let mut took_in = from.took_in();
        took_in.push(EarlierLog {
            log_id: from.log_id().to_string(),
            end_clock: from.high_watermark(),
        });
        log.takes_over_from(from.origin_at(from.high_watermark()), took_in)
            .unwrap();
        log
    };
    let once = compact(&before, "once");
    assert_eq!(once.made_from().unwrap().quiet_since, None);
    assert_eq!(once.quiet_since(), None);
    let twice = compact(&once, "twice");
    assert_eq!(twice.quiet_since(), None);
    std::fs::remove_dir_all(&dir).unwrap();
}
