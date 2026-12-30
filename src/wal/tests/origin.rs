//! What a log says about the one that a compaction made it from.

use super::*;

fn reopened(generation: &Path) -> WalWriter {
    WalWriter::resume(generation, read_manifest(generation).unwrap()).unwrap()
}

fn flush_marker(sealed_rows: u64) -> wal_record::Op {
    wal_record::Op::Flush(crate::pb::wal::FlushMarker { sealed_rows })
}

/// A log of three records that took over from one of nine.
fn compacted(dir: &Path) -> WalWriter {
    let mut log = WalWriter::create(dir, manifest(4)).unwrap();
    for id in 0..3 {
        log.append(add_op(id)).unwrap();
    }
    log.takes_over_from(from_the_log_before(0).unwrap())
        .unwrap();
    log
}

fn from_the_log_before(clock: u64) -> Option<MadeFrom> {
    Some(MadeFrom {
        wal_generation: 4,
        log_id: "the log before".into(),
        end_clock: 9,
        clock,
    })
}

/// A flush marker changes no row, so the log still has those of the one before.
/// A row ends that for good, also for a node that starts again.
#[test]
fn a_compacted_log_has_the_rows_of_the_one_before_until_it_takes_another() {
    let dir = tempdir("origin-until");
    let mut log = compacted(&dir);
    assert_eq!(log.made_from(), from_the_log_before(3));
    log.append(flush_marker(3)).unwrap();
    assert_eq!(log.made_from(), from_the_log_before(4));
    log.flush().unwrap();
    let generation = log.dir().to_path_buf();
    drop(log);

    let mut log = reopened(&generation);
    assert_eq!(log.made_from(), from_the_log_before(4));
    log.append(add_op(3)).unwrap();
    log.append(flush_marker(4)).unwrap();
    assert_eq!(log.made_from(), from_the_log_before(3));
    log.flush().unwrap();
    drop(log);
    assert_eq!(reopened(&generation).made_from(), from_the_log_before(3));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A copy that read the log before to its end has every row of the third, until
/// the second takes another one.
#[test]
fn a_log_compacted_twice_names_the_one_before_as_long_as_no_row_came_between() {
    let dir = tempdir("origin-twice");
    let mut second = compacted(&dir.join("second"));
    second.append(flush_marker(3)).unwrap();
    let mut third = WalWriter::create(&dir.join("third"), manifest(4)).unwrap();
    third.append(add_op(0)).unwrap();
    third.takes_over_from(second.origin_at(4)).unwrap();
    assert_eq!(third.made_from(), from_the_log_before(1));

    second.append(add_op(3)).unwrap();
    third.takes_over_from(second.origin_at(5)).unwrap();
    let from = third.made_from().unwrap();
    assert_eq!((&*from.log_id, from.end_clock), (second.log_id(), 5));
    assert_eq!(from.clock, 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Such a log has other records at the clocks that it lost.
#[test]
fn a_log_that_lost_rows_of_the_one_before_does_not_name_it() {
    let dir = tempdir("origin-lost");
    let mut log = compacted(&dir);
    log.flush().unwrap();
    let generation = log.dir().to_path_buf();
    drop(log);
    let bucket = bucket_path(&generation, bucket_of(2, 4) as u32);
    let len = std::fs::metadata(&bucket).unwrap().len();
    let file = std::fs::OpenOptions::new().write(true).open(&bucket);
    file.unwrap().set_len(len - 1).unwrap();

    let mut log = reopened(&generation);
    assert_eq!(log.high_watermark(), 2);
    assert_eq!(log.made_from(), None);
    for id in 2..5 {
        log.append(add_op(id)).unwrap();
    }
    assert_eq!(log.made_from(), None);
    log.flush().unwrap();
    drop(log);
    assert_eq!(reopened(&generation).made_from(), None);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_log_begun_from_the_tables_of_a_compacted_one_does_not_name_its_origin() {
    let dir = tempdir("origin-next");
    let log = compacted(&dir.join("compacted"));
    let next = WalWriter::create(&dir.join("next"), log.manifest().clone()).unwrap();
    assert_eq!(next.made_from(), None);
    let read = read_manifest(next.dir()).unwrap();
    assert_eq!(read.made_from, None);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Nobody fills in what is missing: a log with a part of the note does not open.
#[test]
fn a_torn_origin_is_not_guessed() {
    let dir = tempdir("origin-torn");
    let log = compacted(&dir);
    let path = manifest_path(log.dir());
    let whole = std::fs::read_to_string(&path).unwrap();
    let note = whole.split_once("[made_from]\n").unwrap().1;
    let lines: Vec<&str> = note.lines().take_while(|line| !line.is_empty()).collect();
    assert_eq!(lines.len(), 4, "{note}");
    for line in lines {
        std::fs::write(&path, whole.replacen(&format!("{line}\n"), "", 1)).unwrap();
        let refused = read_manifest(log.dir()).unwrap_err();
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidData, "{line}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A shard has many logs one after the other, and all of them name the first.
#[test]
fn each_log_of_a_shard_names_the_first_one() {
    let dir = tempdir("origin-first");
    let begun = |sub: &str, documents: u64| {
        let mut fresh = manifest(4);
        (fresh.generation, fresh.preexisting_documents) = (0, documents);
        fresh.first_log_id = "of somebody else".into();
        open_or_create(&dir.join(sub), documents, fresh).unwrap()
    };
    let mut log = begun("empty", 0);
    let first = log.log_id().to_string();
    assert_eq!(log.first_log_id(), first);
    log.append(add_op(0)).unwrap();
    log.flush().unwrap();
    let mut manifest = log.manifest().clone();
    manifest.generation += 1;
    drop(log);

    // It goes on under another identity, and a compaction starts another log.
    let mut log = reopened(&gen_dir(&dir.join("empty"), 0));
    log.append(add_op(1)).unwrap();
    let compacted = WalWriter::create(&dir.join("empty"), manifest).unwrap();
    for log in [log, compacted] {
        assert_ne!(log.log_id(), first);
        assert_eq!(log.first_log_id(), first);
        assert_eq!(read_manifest(log.dir()).unwrap().first_log_id, first);
    }
    // Two shards that begin empty are two shards.
    assert_ne!(begun("another", 0).first_log_id(), first);
    // Nobody knows where these rows come from.
    assert_eq!(begun("with rows", 7).first_log_id(), "");
    std::fs::remove_dir_all(&dir).unwrap();
}
