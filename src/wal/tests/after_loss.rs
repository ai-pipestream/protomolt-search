//! What the next log says of one that its shard gave up.

use super::*;
use crate::pb::wal::LoggedBinding;
use crate::wal::{newest_gen, open_over, HeldRows};

/// A shard with the first `documents` rows of a log of [`doc_op`]s.
#[derive(Clone, Copy)]
struct Held {
    documents: u64,
    is_renumbered: bool,
}

impl HeldRows for Held {
    fn is_renumbered(&self) -> bool {
        self.is_renumbered
    }

    fn has_document(&mut self, slot: u64, document: &AddDocumentsRequest) -> bool {
        let id = manifest(4).slot_offset + slot;
        slot < self.documents && document.text == format!("doc {id}")
    }

    fn has_vector(&mut self, _: u64, _: &[f32]) -> bool {
        false
    }

    fn is_deleted(&self, _: u64) -> bool {
        false
    }

    fn deleted(&self) -> std::io::Result<Vec<u64>> {
        Ok(Vec::new())
    }

    fn is_bound_by(&self, _: &LoggedBinding) -> bool {
        false
    }
}

const ALL: Held = Held {
    documents: 3,
    is_renumbered: false,
};

/// A WAL directory whose log of three documents, begun over `before` rows, was given up.
fn lost(label: &str, before: u64) -> (PathBuf, String) {
    let dir = tempdir(label);
    let mut manifest = manifest(4);
    manifest.preexisting_documents = before;
    let mut log = WalWriter::create(&dir, manifest).unwrap();
    for row in 0..3 {
        let id = log.manifest().slot_offset + before + row;
        log.append(doc_op(id)).unwrap();
    }
    log.flush().unwrap();
    let log_id = log.log_id().to_string();
    let folder = log.dir().to_path_buf();
    drop(log);
    std::fs::rename(folder, dir.join("gen-000000.broken")).unwrap();
    (dir, log_id)
}

fn open(dir: &Path, rows: u64, held: Held) -> std::io::Result<WalWriter> {
    let mut fresh = manifest(4);
    fresh.preexisting_documents = rows;
    open_over(dir, rows, fresh, || Box::new(held))
}

/// The end that `log` claims to have of the log `log_id`.
fn claimed(log: &WalWriter, log_id: &str) -> Option<u64> {
    let mut logs = log.took_in().into_iter();
    logs.find(|it| it.log_id == log_id).map(|it| it.end_clock)
}

#[test]
fn the_claim_ends_with_what_is_held() {
    for documents in 0..=3 {
        let (dir, log_id) = lost("loss-held", 0);
        let log = open(&dir, 5, Held { documents, ..ALL }).unwrap();
        let expected = (documents > 0).then_some(documents);
        assert_eq!(claimed(&log, &log_id), expected);
        let loss = log.manifest().after_loss.clone().unwrap();
        assert_eq!(
            (loss.shown_through, loss.is_whole),
            (documents, documents == 3)
        );
        assert_eq!(
            (log.generation(), log.manifest().preexisting_documents),
            (1, 5)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Everything that can be read is held. What the damaged end was, nobody knows.
#[test]
fn a_lost_log_with_a_damaged_end_is_not_claimed_as_whole() {
    let (dir, log_id) = lost("loss-damaged-end", 0);
    let folder = dir.join("gen-000000.broken");
    let last = bucket_path(&folder, bucket_of(2, 4) as u32);
    let mut bytes = std::fs::read(&last).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&last, bytes).unwrap();
    let log = open(&dir, 5, ALL).unwrap();
    let loss = log.manifest().after_loss.clone().unwrap();
    assert_eq!((loss.shown_through, loss.is_whole), (2, false));
    assert_eq!(claimed(&log, &log_id), Some(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Which rows the log's numbers meant isn't known any more.
#[test]
fn rows_with_unknown_numbers_show_nothing() {
    let renumbered = Held {
        is_renumbered: true,
        ..ALL
    };
    for (before, held) in [(0, renumbered), (2, ALL)] {
        let (dir, log_id) = lost("loss-numbers", before);
        let log = open(&dir, 5, held).unwrap();
        assert_eq!(claimed(&log, &log_id), None);
        assert!(log.took_in().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// The logs that the lost one had taken in go with it, up to where it is held.
#[test]
fn the_logs_before_the_lost_one_are_claimed_as_far() {
    let (dir, log_id) = lost("loss-before", 0);
    let folder = dir.join("gen-000000.broken");
    let mut manifest = read_manifest(&folder).unwrap();
    let taken = |name: &str, clock| crate::wal::TakenIn {
        log_id: name.into(),
        end_clock: 70,
        clock,
    };
    manifest.took_in = vec![taken("early", 1), taken("late", 3)];
    manifest.earlier = vec![EarlierLog {
        log_id: "own".into(),
        end_clock: 3,
    }];
    write_manifest(&folder, &manifest).unwrap();
    let log = open(
        &dir,
        5,
        Held {
            documents: 2,
            ..ALL
        },
    )
    .unwrap();
    let ends = ["early", "late", "own", &log_id].map(|name| claimed(&log, name));
    assert_eq!(ends, [Some(70), None, Some(2), Some(2)]);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The newest log counts, whether it is lost or not, and a live one before a lost one that
/// has its number. A lost one is no log to go on in.
#[test]
fn the_newest_log_is_found_by_its_number() {
    let dir = tempdir("loss-newest");
    assert_eq!(newest_gen(&dir.join("none")).unwrap(), None);
    let newest = |names: &[&str]| {
        for name in names {
            std::fs::create_dir(dir.join(name)).unwrap();
        }
        newest_gen(&dir)
            .unwrap()
            .map(|it| (it.generation, it.is_lost))
    };
    assert_eq!(newest(&["other", "next", "gen-x", "gen-000001.old"]), None);
    assert_eq!(newest(&["gen-000002.broken"]), Some((2, true)));
    let refusal = latest_gen(&dir).unwrap_err();
    assert!(
        refusal.to_string().contains("gen-000002.broken"),
        "{refusal}"
    );
    assert_eq!(newest(&["gen-000002"]), Some((2, false)));
    assert_eq!(latest_gen(&dir).unwrap().unwrap().0, 2);
    std::fs::remove_dir(dir.join("gen-000002")).unwrap();
    assert_eq!(newest(&["gen-000003.broken-2"]), Some((3, true)));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A live log beside a newer lost one is passed over only if the lost one names it as it is:
/// with another id it has records from after the loss.
#[test]
fn a_live_log_that_the_shard_may_have_gone_on_in_is_not_passed_over() {
    let dir = tempdir("loss-live");
    let live = WalWriter::create(&dir, manifest(4)).unwrap();
    let (first, live_id) = (live.dir().to_path_buf(), live.log_id().to_string());
    let mut fresh = manifest(4);
    fresh.generation = 1;
    let next = WalWriter::create(&dir, fresh).unwrap();
    let lost = dir.join("gen-000001.broken");
    std::fs::rename(next.dir(), &lost).unwrap();
    drop((live, next));
    let refused = || {
        let refusal = newest_gen(&dir).unwrap_err().to_string();
        assert!(refusal.contains("gen-000000 is a log"), "{refusal}");
        assert!(refusal.contains("gen-000001.broken"), "{refusal}");
        assert_eq!(latest_gen(&dir).unwrap_err().to_string(), refusal);
        let opened = open(&dir, 0, ALL).map(drop).unwrap_err();
        assert_eq!(opened.to_string(), refusal);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
    };
    refused();
    let mut names_it = read_manifest(&lost).unwrap();
    names_it.earlier = vec![EarlierLog {
        log_id: live_id,
        end_clock: 0,
    }];
    write_manifest(&lost, &names_it).unwrap();
    assert!(newest_gen(&dir).unwrap().unwrap().is_lost);
    // Also if it has nothing of that one.
    names_it.after_loss = Some(AfterLoss {
        folder: "gen-000000".into(),
        log_id: names_it.earlier.remove(0).log_id,
        shown_through: 0,
        is_whole: false,
    });
    write_manifest(&lost, &names_it).unwrap();
    assert!(newest_gen(&dir).unwrap().unwrap().is_lost);
    // One that was lost later, and knows only the log before it, changes nothing.
    let later = dir.join("gen-000002.broken");
    std::fs::create_dir(&later).unwrap();
    assert_eq!(newest_gen(&dir).unwrap().unwrap().generation, 2);
    std::fs::remove_dir(&later).unwrap();
    // The live one goes on: its next record gives it another id.
    let mut live = WalWriter::resume(&first, read_manifest(&first).unwrap()).unwrap();
    live.append(doc_op(0)).unwrap();
    live.flush().unwrap();
    drop(live);
    refused();
    // A name that nobody can read is no name, also when both logs lack it.
    let named = std::fs::read(first.join("manifest.toml")).unwrap();
    std::fs::write(first.join("manifest.toml"), "no manifest").unwrap();
    names_it.after_loss.as_mut().unwrap().log_id.clear();
    write_manifest(&lost, &names_it).unwrap();
    refused();
    std::fs::write(first.join("manifest.toml"), named).unwrap();
    std::fs::write(lost.join("manifest.toml"), "no manifest").unwrap();
    refused();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Nodes that open the shard at the same time go on in one log.
#[test]
fn nodes_that_start_together_begin_one_log() {
    let (dir, log_id) = lost("loss-together", 0);
    let ids = std::thread::scope(|scope| {
        let open = || {
            let log = open(&dir, 5, ALL).unwrap();
            assert_eq!(claimed(&log, &log_id), Some(3));
            log.log_id().to_string()
        };
        let nodes: Vec<_> = (0..4).map(|_| scope.spawn(open)).collect();
        nodes
            .into_iter()
            .map(|it| it.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
    let mut names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let expected = ["gen-000000.broken", "gen-000001", "newest-log.toml"];
    assert_eq!(names, expected);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The lost log of another collection is a sign that the files are not this shard's.
#[test]
fn a_lost_log_of_another_collection_refuses_the_open() {
    let (dir, _) = lost("loss-foreign", 0);
    let folder = dir.join("gen-000000.broken");
    let mut manifest = read_manifest(&folder).unwrap();
    manifest.collection = "another".into();
    write_manifest(&folder, &manifest).unwrap();
    let refusal = open(&dir, 5, ALL).map(drop).unwrap_err();
    assert!(refusal.to_string().contains("another"), "{refusal}");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A manifest that says too few rows is found out by the first flush: the log has sealed
/// rows that it never added.
#[test]
fn a_flush_of_rows_that_the_log_never_added_shows_nothing() {
    let dir = tempdir("loss-flush");
    let mut log = WalWriter::create(&dir, manifest(4)).unwrap();
    log.append(wal_record::Op::Flush(FlushMarker { sealed_rows: 4 }))
        .unwrap();
    log.flush().unwrap();
    let (folder, log_id) = (log.dir().to_path_buf(), log.log_id().to_string());
    drop(log);
    std::fs::rename(folder, dir.join("gen-000000.broken")).unwrap();
    let log = open(&dir, 5, ALL).unwrap();
    assert_eq!(claimed(&log, &log_id), None);
    assert!(!log.manifest().after_loss.clone().unwrap().is_whole);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A shard that has every document it is asked for, and the rows of `deleted` no more.
struct HasAll {
    deleted: &'static [u64],
}

impl HeldRows for HasAll {
    fn is_renumbered(&self) -> bool {
        false
    }

    fn has_document(&mut self, _: u64, _: &AddDocumentsRequest) -> bool {
        true
    }

    fn has_vector(&mut self, _: u64, _: &[f32]) -> bool {
        true
    }

    fn is_deleted(&self, slot: u64) -> bool {
        self.deleted.contains(&slot)
    }

    fn deleted(&self) -> std::io::Result<Vec<u64>> {
        Ok(Vec::new())
    }

    fn is_bound_by(&self, _: &LoggedBinding) -> bool {
        true
    }
}

/// How many of `ops` the next log claims to have of a lost log with these.
fn shown_of(ops: Vec<wal_record::Op>, deleted: &'static [u64]) -> u64 {
    let dir = tempdir("loss-shown");
    let mut log = WalWriter::create(&dir, manifest(1)).unwrap();
    for op in ops {
        log.append(op).unwrap();
    }
    log.flush().unwrap();
    let folder = log.dir().to_path_buf();
    drop(log);
    std::fs::rename(folder, dir.join("gen-000000.broken")).unwrap();
    let mut fresh = manifest(1);
    fresh.preexisting_documents = 5;
    let log = open_over(&dir, 5, fresh, || Box::new(HasAll { deleted })).unwrap();
    let loss = log.manifest().after_loss.clone().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    loss.shown_through
}

/// A row that another one replaces is deleted in the shard's files, or the claim ends there.
#[test]
fn a_replacement_is_shown_by_the_row_that_is_gone() {
    let first = manifest(1).slot_offset;
    let ops = || {
        let replacement = crate::pb::wal::LoggedReplacement {
            old_doc_id: first,
            new_doc_id: first + 1,
        };
        vec![
            doc_op(first),
            doc_op(first + 1),
            wal_record::Op::Replacement(replacement),
        ]
    };
    assert_eq!(shown_of(ops(), &[0]), 3);
    assert_eq!(shown_of(ops(), &[]), 2);
    assert_eq!(shown_of(ops(), &[1]), 2);
}

/// Rows that don't follow the ones before them have other numbers than the shard's.
#[test]
fn rows_that_do_not_come_next_end_the_claim() {
    let first = manifest(1).slot_offset;
    for op in [doc_op, add_op] {
        assert_eq!(shown_of(vec![op(first), op(first + 1)], &[]), 2);
        assert_eq!(shown_of(vec![op(first), op(first + 2)], &[]), 1);
        assert_eq!(shown_of(vec![op(first), op(first)], &[]), 1);
        assert_eq!(shown_of(vec![op(first + 1)], &[]), 0);
    }
}

/// A shard with rows that isn't bound as the lost log says has the rows of another life.
#[test]
fn rows_of_a_shard_that_is_bound_otherwise_show_nothing() {
    for rows in [0, 5] {
        let dir = tempdir("loss-bound");
        let mut log = WalWriter::create(&dir, manifest(4)).unwrap();
        log.append(wal_record::Op::Bind(logged_binding())).unwrap();
        log.append(doc_op(log.manifest().slot_offset)).unwrap();
        log.flush().unwrap();
        let (folder, log_id) = (log.dir().to_path_buf(), log.log_id().to_string());
        drop(log);
        std::fs::rename(folder, dir.join("gen-000000.broken")).unwrap();
        let documents = u64::from(rows > 0);
        let log = open(&dir, rows, Held { documents, ..ALL }).unwrap();
        // Without rows the new log binds the shard, and lacks the document.
        let expected = (rows == 0).then_some(1);
        assert_eq!(claimed(&log, &log_id), expected);
        let records = read_clocked_records(log.dir(), 0).unwrap();
        let binds = |it: &WalRecord| matches!(it.op, Some(wal_record::Op::Bind(_)));
        assert_eq!(records.iter().any(binds), rows == 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
