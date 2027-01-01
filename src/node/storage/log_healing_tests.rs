//! Disks that fail for a moment, and what a flush after it stands for.

use super::log_loss::files_in;
use super::*;
use crate::wal::faults::PROVIDER_REFUSES;
use std::os::unix::fs::MetadataExt;

fn log_dir(node: &NodeServiceImpl) -> std::path::PathBuf {
    let guard = read_shard(&node.state);
    guard.wal.as_ref().unwrap().dir().to_path_buf()
}

fn reopened(config: &NodeConfig, node: NodeServiceImpl) -> NodeServiceImpl {
    drop(node);
    NodeServiceImpl::open(config.clone(), None).unwrap()
}

/// The kernel says of each file by itself that it could not write it. One flush finds all of
/// them, and one look writes them anew.
#[test]
fn a_moment_without_a_disk_costs_one_flush() {
    let (config, node) = wal_shard("moment");
    append_rows(&node, "row", 40);
    assert!(faults::fail_every_file(&log_dir(&node)) > 10);
    node.flush_index().unwrap_err();
    look_after(&node.sealer);
    assert_eq!(trouble(&node), None);
    node.flush_index().unwrap();
    let node = reopened(&config, node);
    assert_eq!(served_texts(&node).len(), 40);
    drop(node);
    remove_shard(&config);
}

/// A planned stop is the one that finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_after_a_moment_without_a_disk_keeps_the_rows() {
    let (config, node) = wal_shard("moment-stop");
    flush_rows(&node, "sealed", 1);
    append_rows(&node, "row", 40);
    faults::fail_every_file(&log_dir(&node));
    let last = node.flush_before_exit().await;
    assert_eq!(last.kept, Ok(()));
    drop(last);
    let node = reopened(&config, node);
    node.rows_restored().await.unwrap();
    assert_eq!(served_texts(&node).len(), 41);
    drop(node);
    remove_shard(&config);
}

/// A flush beside the healing finds another file that can't be trusted. The log takes nothing
/// before that one is written anew too.
#[test]
fn a_file_that_fails_while_others_are_written_anew_is_written_anew_too() {
    let (config, node) = wal_shard("beside-healing");
    append_rows(&node, "row", 8);
    faults::fail(shard_dir(&config), Step::Sync, 0, 1);
    node.flush_index().unwrap_err();
    let anew = write_shard(&node.state).wal.as_mut().unwrap().begin_anew();
    faults::fail_every_file(&log_dir(&node));
    node.flush_index().unwrap_err();
    faults::clear(shard_dir(&config));
    let written = anew.unwrap().unwrap().write().unwrap();
    let mut guard = write_shard(&node.state);
    guard.wal.as_mut().unwrap().go_on(Some(written)).unwrap();
    drop(guard);
    assert!(trouble(&node).is_some(), "health goes on saying it");
    append_row(&node, "early".into(), None).unwrap_err();
    look_after(&node.sealer);
    assert_eq!(trouble(&node), None);
    node.flush_index().unwrap();
    let node = reopened(&config, node);
    assert_eq!(served_texts(&node).len(), 8);
    drop(node);
    remove_shard(&config);
}

/// A flush that failed leaves its rows frozen. The next one saves those and the rows that
/// came in between.
#[test]
fn a_flush_after_a_failed_one_saves_every_row() {
    let mut failed = 0;
    for after in 0..14 {
        let (config, node) = wal_shard("flush-after");
        append_rows(&node, "row", 4);
        faults::fail(shard_dir(&config), Step::Sync, after, 1);
        failed += usize::from(node.flush_index().is_err());
        faults::clear(shard_dir(&config));
        look_after(&node.sealer);
        append_rows(&node, "more", 4);
        node.flush_index().unwrap();
        let node = reopened(&config, node);
        assert_eq!(served_texts(&node).len(), 8, "sync {after}");
        drop(node);
        remove_shard(&config);
    }
    assert!(failed > 4, "{failed}");
}

/// Nobody has to write or to look: the task of a served shard does. Until then health and
/// the gauge say that the shard takes no write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_shard_goes_on_by_itself() {
    let (config, node) = wal_shard("task");
    append_rows(&node, "row", 2);
    let gauge = node.metrics_provider();
    assert_eq!(gauge().cannot_log_seconds, 0);
    faults::fail(shard_dir(&config), Step::Write, 0, 1);
    append_row(&node, "refused".into(), None).unwrap_err();
    let (addr, server) = crate::harness::serve_node(node.clone()).await;
    let health = || crate::replication::health_of(&addr, "shard", Default::default());
    let said = health().await.unwrap().log_trouble.unwrap();
    assert_eq!(Some(&said), trouble(&node).as_ref());
    assert_eq!(said.state(), LogState::CannotWrite);
    assert!(gauge().cannot_log_seconds >= 1);

    let task = node.spawn_log_healing();
    let healed = async {
        while trouble(&node).is_some() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    let time = std::time::Duration::from_secs(30);
    tokio::time::timeout(time, healed).await.unwrap();
    assert_eq!(health().await.unwrap().log_trouble, None);
    assert_eq!(gauge().cannot_log_seconds, 0);
    task.abort();
    server.abort();
    drop((gauge, node));
    remove_shard(&config);
}

/// The first vectors are stored, and the manifest can't say how. No flush confirms them
/// before it does.
#[test]
fn vectors_are_not_durable_before_the_log_says_how_they_are_stored() {
    let mut owed = 0;
    for after in 0..4 {
        let config = shard_config("owed-state", 0);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        faults::fail(shard_dir(&config), Step::Open, after, usize::MAX);
        let is_stored = node.apply_batch(vectors(0, 1), None).is_ok();
        if is_stored && trouble(&node).is_some() {
            owed += 1;
            node.flush_index().unwrap_err();
            faults::clear(shard_dir(&config));
            look_after(&node.sealer);
            assert_eq!(trouble(&node), None);
            let held = crate::wal::read_manifest(&log_dir(&node)).unwrap();
            assert_eq!(held.dim, DIM as u32);
            held.backend_config().unwrap();
        }
        faults::clear(shard_dir(&config));
        drop(node);
        remove_shard(&config);
    }
    assert!(owed > 0);
}

/// The provider refuses the vector of a document. The exact store doesn't keep it, and the
/// vector that comes later is stored in its place.
#[test]
fn a_vector_that_the_provider_refuses_is_nowhere() {
    let (config, node) = wal_shard("provider-refuses");
    append_rows(&node, "row", 2);
    PROVIDER_REFUSES.set(true);
    let vector = crate::harness::unit_vectors(1, DIM, 7);
    append_row(&node, "alone".into(), Some(vector)).unwrap_err();
    PROVIDER_REFUSES.set(false);
    let (texts, _, vectors_held, exact, _) = all_of(&node);
    assert_eq!((texts.len(), vectors_held, exact), (3, 2, 2));
    node.apply_batch(vectors(8, 1), None).unwrap();
    append_rows(&node, "more", 1);
    replayable_log(&config, &node);
    node.flush_index().unwrap();
    let node = reopened(&config, node);
    assert_eq!(served_texts(&node).len(), 4);
    drop(node);
    remove_shard(&config);
}

/// The provider refuses the vector, and then the log refuses the document. The shard has a
/// row that the log lacks: it says so, and takes nothing that would follow the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_that_the_log_lacks_ends_the_log() {
    let mut lacking = 0;
    for after in 0..4 {
        let (config, node) = wal_shard("lacks-a-row");
        flush_rows(&node, "row", 2);
        faults::fail(shard_dir(&config), Step::Write, after, 1);
        PROVIDER_REFUSES.set(true);
        let vector = crate::harness::unit_vectors(1, DIM, 7);
        let refusal = append_row(&node, "alone".into(), Some(vector)).unwrap_err();
        PROVIDER_REFUSES.set(false);
        faults::clear(shard_dir(&config));
        if all_of(&node).0.len() == 3 && trouble(&node).is_some() {
            lacking += 1;
            assert_eq!(refusal.code(), tonic::Code::Internal, "{refusal}");
            look_after(&node.sealer);
            assert_eq!(trouble(&node).unwrap().state(), LogState::Lost);
            node.apply_batch(vectors(8, 1), None).unwrap_err();
            let last = node.flush_before_exit().await;
            last.kept.clone().unwrap_err();
            drop(last);
            let node = reopened(&config, node);
            assert_eq!(served_texts(&node).len(), 2);
        }
        remove_shard(&config);
    }
    assert!(lacking > 0);
}

/// A flush marker that is taken back marks nothing: the next flush brings its own, and the
/// deletes before it are in the log after a crash.
#[test]
fn a_marker_that_is_taken_back_marks_nothing() {
    let runtime = runtime();
    let _inside = runtime.enter();
    let (config, node) = wal_shard("marker-taken-back");
    append_rows(&node, "row", 4);
    node.flush_index().unwrap();
    delete(&node, &[1]).unwrap();
    faults::fail(shard_dir(&config), Step::Write, 0, 1);
    node.flush_index().unwrap_err();
    assert!(!faults::clear(shard_dir(&config)));
    look_after(&node.sealer);
    // Where the marker would have been.
    delete(&node, &[2]).unwrap();
    node.flush_index().unwrap();
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let log = replayable_log(&config, &node);
    let deleted = log.iter().filter(|op| matches!(op, Op::DeleteDocument(_)));
    assert_eq!(deleted.count(), 2);
    compacts_to_what_it_serves(&node);
    drop(node);
    remove_shard(&config);
}

/// The disk was full until just before the node died, and the kernel says so of each file by
/// itself, also to the next process. The first start gets past all of them.
#[test]
fn a_start_writes_the_files_anew_that_it_cannot_sync() {
    let (config, node) = wal_shard("start-moment");
    flush_rows(&node, "row", 40);
    delete(&node, &[3]).unwrap();
    node.flush_index().unwrap();
    let served = served_texts(&node);
    append_rows(&node, "unconfirmed", 40);
    let dir = log_dir(&node);
    drop(node);
    let before = files_in(&dir);
    let numbers = |paths: &mut dyn Iterator<Item = &std::path::PathBuf>| {
        let number = |path| std::fs::metadata(path).unwrap().ino();
        paths.map(number).collect::<Vec<_>>()
    };
    let old = numbers(&mut before.keys());
    assert!(faults::fail_every_file(&dir) > 10);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(served_texts(&node), served);
    let new = numbers(&mut before.keys());
    let written_anew = old.iter().zip(&new).filter(|(old, new)| old != new);
    assert!(written_anew.count() > 10);
    let after = files_in(&dir);
    let whole = |(path, bytes): (&std::path::PathBuf, &Vec<u8>)| before[path].starts_with(bytes);
    let logs = after
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|it| it == "wal"));
    assert!(logs.clone().count() > 10);
    assert!(logs.clone().all(whole));
    assert!(after
        .keys()
        .all(|path| path.extension().is_none_or(|it| it != "anew")));
    append_rows(&node, "again", 3);
    // The files that the start had nothing to cut from say it at the next flush.
    let _ = node.flush_index();
    look_after(&node.sealer);
    node.flush_index().unwrap();
    replayable_log(&config, &node);
    let node = reopened(&config, node);
    assert_eq!(served_texts(&node).len(), served.len() + 3);
    drop(node);
    remove_shard(&config);
}

/// The disk doesn't take the new file either. The start ends, names the file, and leaves
/// what the next one needs, whichever step it was.
#[test]
fn a_start_that_cannot_write_a_file_anew_names_it() {
    for step in [Step::Cut, Step::Sync] {
        let (config, node) = wal_shard("start-no-disk");
        flush_rows(&node, "row", 8);
        append_rows(&node, "unconfirmed", 8);
        let dir = log_dir(&node);
        drop(node);
        faults::fail(&dir, step, 0, 1);
        faults::fail(&dir, Step::Sync, 0, 1);
        let refused = NodeServiceImpl::open(config.clone(), None).map(drop);
        let refused = refused.unwrap_err();
        assert!(refused.contains("nor written anew"), "{refused}");
        assert!(refused.contains(".wal can't be cut"), "{refused}");
        assert!(!faults::clear(&dir));
        assert!(!files_in(&dir)
            .keys()
            .any(|path| path.extension().is_some_and(|it| it == "anew")));
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 8, "{step:?}");
        replayable_log(&config, &node);
        drop(node);
        remove_shard(&config);
    }
}
