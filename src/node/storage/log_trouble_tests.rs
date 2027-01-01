//! A log that can't take a record: the write is refused whole, the log stays, and it goes on
//! by itself.

use super::wal_clock::{compacts_to_what_it_serves, crash_with_a_synced_log, replayable_log};
use super::*;
use crate::node::storage::log_healing::look_after;
use crate::pb::wal::wal_record::Op;
use crate::pb::{AddVectorsRequest, LogState, LogTrouble};
use crate::wal::faults::{self, Step};
use crate::write_outcome::has_stored_nothing;

#[path = "log_healing_tests.rs"]
mod healing;
#[path = "log_trouble_random_tests.rs"]
mod random;
#[path = "log_stops_random_tests.rs"]
mod stops;

const STEPS: [Step; 4] = [Step::Open, Step::Write, Step::Cut, Step::Sync];

fn trouble(node: &NodeServiceImpl) -> Option<LogTrouble> {
    let guard = read_shard(&node.state);
    let wal = guard.wal.as_ref().expect("the log stays");
    wal.cannot_log().map(Into::into)
}

type Key = Option<Vec<u8>>;

/// What a write must leave alone when it is refused. The keys go one row past the last, where
/// that of a refused row would be.
fn all_of(node: &NodeServiceImpl) -> (Vec<String>, Vec<Key>, usize, usize, u64) {
    let guard = read_shard(&node.state);
    let vectors = guard.index.as_ref().map_or(0, VectorIndex::len);
    let exact = guard.exact_vectors.as_ref().map_or(0, |it| it.len());
    let clock = guard.wal.as_ref().expect("the log stays").high_watermark();
    let rows = physical_rows(&guard);
    let texts = (0..rows).map(|row| match (guard.bm25.as_ref(), row) {
        (_, row) if guard.live_docs.is_deleted(row as usize) => "deleted".into(),
        (Some(Bm25Shard::Segmented(shard)), row) => shard.text(row as u32).unwrap_or_default(),
        _ => String::new(),
    });
    let documents = guard.bm25.as_ref();
    let key = |row: u64| documents.and_then(|it| it.routing_key(row as u32));
    let keys = (0..=rows).map(|row| key(row).map(<[u8]>::to_vec));
    (texts.collect(), keys.collect(), vectors, exact, clock)
}

pub(super) fn vectors(first: u64, rows: u64) -> AddVectorsRequest {
    let values = (0..rows).flat_map(|i| crate::harness::unit_vectors(1, DIM, first + i));
    AddVectorsRequest {
        vectors: values.collect(),
        dim: DIM as u32,
        ..Default::default()
    }
}

pub(super) fn delete(node: &NodeServiceImpl, ids: &[u64]) -> Result<(), Status> {
    let mut guard = write_shard(&node.state);
    node.delete_documents_locked(&mut guard, ids, None)
        .map(drop)
}

fn replace(node: &NodeServiceImpl, old_doc_id: u64, new_doc_id: u64) -> Result<(), Status> {
    let mut guard = write_shard(&node.state);
    let replacement = Replacement {
        old_doc_id,
        new_doc_id,
    };
    node.commit_replacements_locked(&mut guard, &[replacement], None)
        .map(drop)
}

/// What a compaction asks for: it analyzes the documents again.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().unwrap()
}

type Write = (&'static str, fn(&NodeServiceImpl) -> Result<(), Status>);

/// Each kind of write, on a shard with four whole rows.
const WRITES: [Write; 7] = [
    ("a document with its vector", |node| {
        let vector = crate::harness::unit_vectors(1, DIM, 900);
        append_row(node, "whole".into(), Some(vector))
    }),
    ("a document alone", |node| {
        append_row(node, "alone".into(), None)
    }),
    ("vectors", |node| {
        node.apply_batch(vectors(900, 9), None).map(drop)
    }),
    ("a document with a key", |node| {
        append_keyed_row(node, "keyed".into(), None, Some(b"own".to_vec()))
    }),
    ("a vector with a key", |node| {
        let key = Some(b"own".to_vec());
        node.apply_batch(vectors(900, 1), key).map(drop)
    }),
    ("a delete", |node| delete(node, &[1, 2])),
    ("a replacement", |node| replace(node, 0, 3)),
];

/// Whatever fails, nothing of the write is stored, health says why, and the same write goes
/// through once the cause is gone.
#[test]
fn a_write_that_cannot_be_logged_is_refused_whole() {
    for (name, write) in WRITES {
        for step in [Step::Open, Step::Write] {
            let (config, node) = wal_shard("refused-write");
            append_rows(&node, "row", 4);
            let before = all_of(&node);
            let log = replayable_log(&config, &node);
            faults::fail(shard_dir(&config), step, 0, 1);
            let outcome = write(&node);
            if faults::clear(shard_dir(&config)) {
                // The file it goes to was open already.
                outcome.unwrap();
                drop(node);
                remove_shard(&config);
                continue;
            }
            let refusal = outcome.expect_err(name);
            assert_eq!(refusal.code(), tonic::Code::Unavailable, "{name}");
            assert!(has_stored_nothing(&refusal), "{name}");
            assert!(
                refusal
                    .message()
                    .contains("Nothing of it is stored; send it again"),
                "{name}: {refusal}"
            );
            assert_eq!(all_of(&node), before, "{name}, {step:?}");
            assert_eq!(replayable_log(&config, &node), log, "{name}, {step:?}");
            let said = trouble(&node).expect("health says it");
            assert_eq!(said.state(), LogState::CannotWrite);
            assert!(said.cause.contains("injected"), "{}", said.cause);

            write(&node).unwrap_or_else(|refusal| panic!("{name} again: {refusal}"));
            assert_eq!(trouble(&node), None, "{name}: a write that went through");
            assert_ne!(all_of(&node), before);
            replayable_log(&config, &node);
            drop(node);
            remove_shard(&config);
        }
    }
}

/// A first write that is refused doesn't bind the shard to its dimension.
#[test]
fn a_refused_first_vector_leaves_the_dimension_open() {
    // A node that states an embedding has its dimension from it, open or not.
    let config = NodeConfig {
        vector_embedding: None,
        ..shard_config("refused-first", 0)
    };
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    faults::fail(shard_dir(&config), Step::Open, 0, 1);
    let refusal = node.apply_batch(vectors(0, 2), None).unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
    assert!(read_shard(&node.state).index.is_none());
    let other = AddVectorsRequest {
        vectors: crate::harness::unit_vectors(2, 2 * DIM, 3),
        dim: 2 * DIM as u32,
        ..Default::default()
    };
    node.apply_batch(other, None).unwrap();
    drop(node);
    remove_shard(&config);
}

/// Nobody has to write for the log to go on, and the log's files are new ones after a sync
/// that failed.
#[test]
fn the_log_goes_on_by_itself() {
    for step in STEPS {
        let (config, node) = wal_shard("heals");
        append_rows(&node, "row", 4);
        let dir = shard_dir(&config).to_path_buf();
        let failed = match step {
            Step::Sync => {
                faults::fail(&dir, Step::Sync, 0, 1);
                node.flush_index().map(drop)
            }
            Step::Cut => {
                faults::fail(&dir, Step::Write, 0, 1);
                faults::fail(&dir, Step::Cut, 0, 3);
                append_row(&node, "cut".into(), None)
            }
            _ => {
                faults::fail(&dir, step, 0, 2);
                // As many buckets as it takes to need a new file.
                (0..64)
                    .map(|_| append_row(&node, "more".into(), None))
                    .find(Result::is_err)
                    .unwrap_or(Ok(()))
            }
        };
        failed.expect_err("a step fails");
        let before = all_of(&node);
        assert!(trouble(&node).is_some(), "{step:?}");
        // The cause is still there: a look changes nothing.
        faults::fail(&dir, Step::Write, 0, usize::MAX);
        look_after(&node.sealer);
        assert!(trouble(&node).is_some(), "{step:?}");
        faults::clear(&dir);
        look_after(&node.sealer);
        assert_eq!(trouble(&node), None, "{step:?}");
        assert_eq!(all_of(&node), before);
        replayable_log(&config, &node);
        append_row(&node, "after".into(), None).unwrap();
        crash_with_a_synced_log(node);
        remove_shard(&config);
    }
}

/// Records that were taken back and could not be cut have the clocks of the next ones, so the
/// log takes none before they are gone, in whichever file it would go.
#[test]
fn no_record_goes_in_beside_one_that_waits_for_its_cut() {
    let (config, node) = wal_shard("owed-cut");
    append_rows(&node, "row", 4);
    let before = all_of(&node);
    // The first file has its record, and the second one fails.
    faults::fail(shard_dir(&config), Step::Write, 1, 1);
    faults::fail(shard_dir(&config), Step::Cut, 0, 5);
    node.apply_batch(vectors(900, 40), None).unwrap_err();
    delete(&node, &[2]).unwrap_err();
    assert_eq!(all_of(&node), before);
    faults::clear(shard_dir(&config));
    delete(&node, &[2]).unwrap();
    assert_eq!(trouble(&node), None);
    replayable_log(&config, &node);
    drop(node);
    remove_shard(&config);
}

/// Between a failed sync and the new files no write and no flush is confirmed: the kernel
/// can call the next sync of the same file a success.
#[test]
fn after_a_failed_sync_nothing_is_confirmed_before_the_files_are_new() {
    let runtime = runtime();
    let _inside = runtime.enter();
    let (config, node) = wal_shard("failed-sync");
    append_rows(&node, "row", 4);
    faults::fail(shard_dir(&config), Step::Sync, 0, 1);
    node.flush_index().unwrap_err();
    let before = all_of(&node);
    for _ in 0..2 {
        let refusal = node.flush_index().unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::Unavailable, "{refusal}");
        append_row(&node, "early".into(), None).unwrap_err();
        delete(&node, &[1]).unwrap_err();
        assert_eq!(all_of(&node), before);
    }
    look_after(&node.sealer);
    node.flush_index().unwrap();
    assert!(!faults::clear(shard_dir(&config)));
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(served_texts(&node).len(), 4);
    compacts_to_what_it_serves(&node);
    drop(node);
    remove_shard(&config);
}

/// Append a document that has no vector yet.
pub(super) fn append_text(node: &NodeServiceImpl, text: &str) -> Result<(), Status> {
    append_row(node, text.into(), None)
}

/// Have a sync of the log fail, and its records gone when they are read back.
pub(super) fn loses_records(config: &NodeConfig, node: &NodeServiceImpl) {
    faults::fail(shard_dir(config), Step::Sync, 0, 1);
    node.flush_index().unwrap_err();
    let generation = read_shard(&node.state)
        .wal
        .as_ref()
        .unwrap()
        .dir()
        .to_path_buf();
    for entry in std::fs::read_dir(&generation).unwrap() {
        let path = entry.unwrap().path();
        let length = std::fs::metadata(&path).unwrap().len();
        if path.extension().is_some_and(|it| it == "wal") && length > 0 {
            let mut bytes = std::fs::read(&path).unwrap();
            *bytes.last_mut().unwrap() ^= 0xff;
            std::fs::write(&path, bytes).unwrap();
        }
    }
    let anew = write_shard(&node.state).wal.as_mut().unwrap().begin_anew();
    assert!(anew.unwrap().unwrap().write().is_err());
    assert_eq!(trouble(node).unwrap().state(), LogState::Lost);
}

/// Records that can't be read back are gone. The shard says so and takes no write.
#[test]
fn records_that_are_gone_are_said_to_be_lost() {
    let (config, node) = wal_shard("lost-records");
    append_rows(&node, "row", 4);
    loses_records(&config, &node);
    append_text(&node, "late").unwrap_err();
    assert_eq!(served_texts(&node).len(), 4, "searches go on");
    drop(node);
    remove_shard(&config);
}

/// A planned stop on a disk without room keeps every confirmed row for the next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_on_a_full_disk_keeps_the_rows() {
    let (config, node) = wal_shard("stop-on-a-full-disk");
    flush_rows(&node, "sealed", 1);
    append_rows(&node, "row", 5);
    let served = served_texts(&node);
    faults::fail(shard_dir(&config), Step::Write, 0, usize::MAX);
    append_row(&node, "refused".into(), None).unwrap_err();
    let last = node.flush_before_exit().await;
    last.flushed.as_ref().unwrap_err();
    assert_eq!((last.unsealed, last.kept.clone()), (5, Ok(())));
    faults::clear(shard_dir(&config));
    drop((last, node));
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    node.rows_restored().await.unwrap();
    assert_eq!(served_texts(&node), served);
    drop(node);
    remove_shard(&config);
}

/// A write is stored although the seal that it set off fails, and the seal is tried again.
#[test]
fn a_seal_that_fails_does_not_fail_the_write_before_it() {
    let mut config = shard_config("failed-seal", 0);
    config.seal_tail_docs = 2;
    let node = NodeServiceImpl::new(Some(fresh_index()), config.clone());
    append_rows(&node, "row", 2);
    faults::fail(shard_dir(&config), Step::Sync, 0, 1);
    assert!(!node.seal_if_due_blocking());
    look_after(&node.sealer);
    append_rows(&node, "more", 2);
    assert!(!node.seal_if_due_blocking(), "not at once");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert!(node.seal_if_due_blocking());
    assert_eq!(served_texts(&node).len(), 4);
    drop(node);
    remove_shard(&config);
}

/// A crash after a write is logged and before the shard has it, and one while a refused
/// write is taken back: no flush has confirmed it, so the next start has none of it, and the
/// same write goes in once.
#[test]
fn a_crash_between_the_log_and_the_shard_leaves_neither() {
    let runtime = runtime();
    let _inside = runtime.enter();
    let delete = || Op::DeleteDocument(LoggedDeleteDocument { doc_id: 1 });
    let document = || {
        Op::AddDocuments(LoggedAddDocuments {
            first_id: 3,
            documents: vec![AddDocumentsRequest::default()],
            ..Default::default()
        })
    };
    let writes: [(fn() -> Op, bool); 4] = [
        (delete, false),
        (delete, true),
        (document, false),
        (document, true),
    ];
    for (write, is_taken_back) in writes {
        let (config, node) = wal_shard("crash-between");
        flush_rows(&node, "row", 3);
        let before = all_of(&node);
        let mut guard = write_shard(&node.state);
        let wal = guard.wal.as_mut().unwrap();
        let staged = wal.stage([write()]).unwrap();
        let log = wal.dir().to_path_buf();
        if is_taken_back {
            faults::fail(shard_dir(&config), Step::Cut, 0, usize::MAX);
            wal.withdraw(staged);
            assert!(wal.cannot_log().is_some());
        }
        drop(guard);
        drop(node);
        faults::clear(shard_dir(&config));
        let left = crate::wal::read_clocked_records(&log, 0);
        assert!(
            left.map_or(true, |it| it.len() as u64 > before.4),
            "a crash leaves records"
        );

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(all_of(&node), before);
        let vector = crate::harness::unit_vectors(1, DIM, 7);
        append_row(&node, "row again".into(), Some(vector)).unwrap();
        node.flush_index().unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        replayable_log(&config, &node);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    }
}
