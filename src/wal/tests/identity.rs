//! Which positions a log answers for after it was reopened.

use super::*;

fn delete(doc_id: u64) -> wal_record::Op {
    wal_record::Op::DeleteDocument(crate::pb::wal::LoggedDeleteDocument { doc_id })
}

fn reopened(generation: &Path) -> WalWriter {
    WalWriter::resume(generation, read_manifest(generation).unwrap()).unwrap()
}

/// The log lost its tail past clock 6 and was reopened there: no earlier
/// identity answers for a position past 6 any more, also one that ended later.
#[test]
fn a_log_that_lost_its_tail_answers_only_up_to_where_it_ends() {
    let mut held = manifest(4);
    held.renew_log_id(10).unwrap();
    let first = held.earlier[0].log_id.clone();
    let second = held.log_id.clone();
    held.renew_log_id(6).unwrap();
    for log_id in [&first, &second] {
        assert!(held.holds_position(log_id, 6), "{log_id}");
        assert!(!held.holds_position(log_id, 7), "{log_id}");
    }
    let ends: Vec<_> = held.earlier.iter().map(|it| it.end_clock).collect();
    assert_eq!(ends, [6, 6]);
}

/// A log and a copy of its folder that both go on share the records up to
/// the copy, and neither answers for a position past them in the other.
#[test]
fn a_log_and_its_copy_part_at_their_first_records() {
    let dir = tempdir("identity");
    let mut log = WalWriter::create(&dir.join("log"), manifest(4)).unwrap();
    for id in 0..3 {
        log.append(delete(id)).unwrap();
    }
    log.flush().unwrap();
    let first = log.log_id().to_string();
    let copied = dir.join("copy/gen-000000");
    std::fs::create_dir_all(&copied).unwrap();
    for entry in std::fs::read_dir(log.dir()).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), copied.join(entry.file_name())).unwrap();
    }
    log.append(delete(3)).unwrap();
    log.flush().unwrap();
    assert_eq!(log.log_id(), first, "an open log keeps its identity");

    let mut copy = reopened(&copied);
    assert_eq!(copy.log_id(), first, "a reopened log without new records");
    copy.append(delete(9)).unwrap();
    copy.flush().unwrap();
    let second = copy.log_id().to_string();
    assert_ne!(second, first);
    assert_eq!(copy.high_watermark(), log.high_watermark());
    drop(copy);

    // The identities are in the manifest, so the next open has them too.
    let mut copy = reopened(&copied);
    copy.append(delete(10)).unwrap();
    let held = copy.manifest();
    assert!(held.holds_position(&first, 3));
    assert!(
        !held.holds_position(&first, 4),
        "the original's fourth record"
    );
    assert!(held.holds_position(&second, 4));
    assert!(!held.holds_position(&second, 5));
    assert!(held.holds_position(copy.log_id(), 5));
    assert!(!log.manifest().holds_position(&second, 1));
    std::fs::remove_dir_all(&dir).ok();
}
