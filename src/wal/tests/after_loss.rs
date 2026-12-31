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
    assert_eq!(
        newest(&["gen-000000", "gen-000002.broken"]),
        Some((2, true))
    );
    let refusal = latest_gen(&dir).unwrap_err();
    assert!(
        refusal.to_string().contains("gen-000002.broken"),
        "{refusal}"
    );
    assert_eq!(newest(&["gen-000002"]), Some((2, false)));
    assert_eq!(latest_gen(&dir).unwrap().unwrap().0, 2);
    assert_eq!(newest(&["gen-000003.broken-2"]), Some((3, true)));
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
    assert_eq!(names, ["gen-000000.broken", "gen-000001"]);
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
