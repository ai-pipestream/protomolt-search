//! What a cutover does before it takes the shard's write lock: it syncs the
//! live log, copies what a rollback restores and stages its marker while
//! readers can enter the shard, and checks under the lock that the copies
//! still match.

use std::sync::mpsc::channel;

use super::wal_install::{append_rows, texts, wal_shard};
use super::walless_fixture::{open_walless, served_texts, unpublished_outputs, walless_fixture};
use super::*;
use segment_staging_hook::{install_at, Point};

/// Fails unless a reader can enter the shard now.
fn check_readable(node: &NodeServiceImpl) -> Result<(), String> {
    match node.state.try_read() {
        Ok(_) => Ok(()),
        Err(error) => Err(format!("readers wait for the disk: {error}")),
    }
}

/// The markers staged beside their final name.
pub(super) fn staged_markers(index_path: &Path) -> Vec<String> {
    let prefix = crate::compaction::recovery::staged_prefix(&marker_path(index_path));
    let prefix = prefix.to_str().unwrap();
    std::fs::read_dir(index_path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(prefix))
        .collect()
}

/// Compact on this thread, by the column the shard without a log needs.
pub(super) fn compact(node: &NodeServiceImpl) -> Result<CompactShardResponse, Status> {
    let partition_column = match node.config.wal {
        true => String::new(),
        false => "num".into(),
    };
    node.compact_shard(&CompactShardRequest {
        partition_column,
        tail_bound: 16,
        ..Default::default()
    })
}

/// The copies and the staged marker are on disk before the cutover takes the
/// write lock, and the marker is not in place: it would refuse every flush
/// while the shard still serves the old generation. A finished run leaves
/// none of them.
fn run_staging_unlocked(index_path: &Path, node: &NodeServiceImpl) {
    let (tell, staged) = channel();
    let path = index_path.to_path_buf();
    install_at(Point::CommitStaged, index_path.to_path_buf(), move |node| {
        check_readable(node)?;
        tell.send((
            live_docs_backup_path(&path).exists(),
            manifest_backup_path(&crate::node::segments_root(&path)).exists(),
            staged_markers(&path).len(),
            marker_path(&path).exists(),
        ))
        .map_err(|error| error.to_string())
    });
    let before = served_texts(node).len();
    compact(node).unwrap();
    assert_eq!(staged.try_recv(), Ok((true, true, 1, false)));
    assert_eq!(served_texts(node).len(), before);
    assert_eq!(staged_markers(index_path), Vec::<String>::new());
    assert!(!marker_path(index_path).exists());
    assert!(!live_docs_backup_path(index_path).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_with_a_log_makes_its_syncs_with_the_shard_readable() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("unlocked-syncs");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        append_rows(&node, "tail", 2);
        let index_path = config.index_path.unwrap();
        let (tell, synced) = channel();
        install_at(Point::LiveWalSyncing, index_path.clone(), move |node| {
            check_readable(node)?;
            tell.send(()).map_err(|error| error.to_string())
        });
        run_staging_unlocked(&index_path, &node);
        assert_eq!(synced.try_recv(), Ok(()), "the run synced the live log");
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_without_a_log_makes_its_syncs_with_the_shard_readable() {
    let (index_path, node) = walless_fixture("unlocked-syncs", 60);
    tokio::task::spawn_blocking(move || {
        run_staging_unlocked(&index_path, &node);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// A split raises its fence and then goes by the log it finds, so a cutover
/// that has not swapped the log by then leaves it alone. Right before the
/// cutover takes the lock is the latest that the fence can come.
fn run_fence_before_the_lock(index_path: &Path, node: &NodeServiceImpl) {
    let before = served_texts(node);
    install_at(Point::CommitStaged, index_path.to_path_buf(), |node| {
        node.fence_ingest("it moves".to_string());
        Ok(())
    });
    let status = compact(node).expect_err("the shard is fenced");
    assert!(status.message().contains("it moves"), "{status}");
    assert_eq!(served_texts(node), before);
    assert!(!marker_path(index_path).exists());
    assert_eq!(staged_markers(index_path), Vec::<String>::new());
    assert_eq!(unpublished_outputs(index_path), Vec::<String>::new());
    // A failed run with a log keeps it, for somebody to look at.
    let work_dir = default_work_dir(index_path);
    assert_eq!(work_dir.exists(), node.config.wal);
    if node.config.wal {
        std::fs::remove_dir_all(&work_dir).unwrap();
    }
    node.lift_ingest_fence("it moves");
    compact(node).unwrap();
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_with_a_log_leaves_a_shard_that_was_fenced_meanwhile() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fenced-meanwhile");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        run_fence_before_the_lock(&config.index_path.unwrap(), &node);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_without_a_log_leaves_a_shard_that_was_fenced_meanwhile() {
    let (index_path, node) = walless_fixture("fenced-meanwhile", 60);
    tokio::task::spawn_blocking(move || run_fence_before_the_lock(&index_path, &node))
        .await
        .unwrap();
}

/// Start a flush that seals and then waits; the function returned lets it
/// replace the live-docs sidecar and waits until it has answered.
fn flush_held_past_its_seal(
    node: &NodeServiceImpl,
    index_path: &Path,
) -> impl FnOnce() -> Result<(), String> + Send + 'static {
    let (at_seal, sealed) = channel();
    let (go, held) = channel::<()>();
    install_at(Point::FlushSealed, index_path.to_path_buf(), move |_| {
        at_seal.send(()).map_err(|error| error.to_string())?;
        held.recv().map_err(|error| error.to_string())
    });
    let flusher = node.clone();
    let flush = std::thread::spawn(move || flusher.flush_index().map(drop));
    sealed
        .recv()
        .expect("the flush reaches the end of its seal");
    move || {
        go.send(()).map_err(|error| error.to_string())?;
        let answer = flush.join().map_err(|_| "the flush panicked")?;
        answer.map_err(|status| status.to_string())
    }
}

/// A flush that was past its seal when the cutover took its fences replaces
/// the live-docs sidecar once the cutover has copied it, and reports the
/// delete in it durable. The cutover copies the sidecar again: a rollback to
/// the first copy would serve the deleted row after a restart.
fn run_flush_after_the_copies(
    index_path: &Path,
    node: NodeServiceImpl,
    deleted: u64,
    reopen: impl FnOnce() -> NodeServiceImpl,
) {
    let mut expected = served_texts(&node);
    expected.remove(deleted as usize);
    let answer = node
        .delete_documents_locked(&mut crate::node::write_shard(&node.state), &[deleted], None)
        .unwrap();
    assert_eq!(answer.deleted, 1);
    let finish_flush = flush_held_past_its_seal(&node, index_path);
    install_at(Point::CommitStaged, index_path.to_path_buf(), move |_| {
        finish_flush()
    });
    crate::segments::FAIL_SET_SYNC.with(|fail| fail.set(true));
    let status = compact(&node).expect_err("the publication fails past the marker");
    assert!(
        status.message().contains("publish the compacted set"),
        "{status}"
    );
    assert!(!marker_path(index_path).exists(), "the run rolled back");
    assert_eq!(staged_markers(index_path), Vec::<String>::new());
    assert_eq!(served_texts(&node), expected);
    drop(node);
    assert_eq!(served_texts(&reopen()), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_after_the_copies_keeps_its_deletes_through_a_rollback_without_a_log() {
    let (index_path, node) = walless_fixture("flush-after-copies", 60);
    tokio::task::spawn_blocking(move || {
        run_flush_after_the_copies(&index_path, node, 7, || open_walless(&index_path));
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_after_the_copies_keeps_its_deletes_through_a_rollback_with_a_log() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("flush-after-copies");
        append_rows(&node, "row", 6);
        node.flush_index().unwrap();
        append_rows(&node, "tail", 2);
        assert_eq!(served_texts(&node), texts(&[("row", 6), ("tail", 2)]));
        let index_path = config.index_path.clone().unwrap();
        run_flush_after_the_copies(&index_path, node, 3, || {
            NodeServiceImpl::open(config, None).unwrap()
        });
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// A shard without a log whose segments were all sealed by size has no
/// live-docs sidecar to keep. Its first flush, past its seal when the
/// cutover took its fences, writes one after the copies: a rollback that
/// went by them would remove it with the delete the flush reported durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_flush_after_the_copies_keeps_its_deletes_through_a_rollback() {
    let (index_path, node) = walless_fixture("first-flush-after-copies", 60);
    tokio::task::spawn_blocking(move || {
        std::fs::remove_file(crate::node::live_docs_sidecar_path(&index_path)).unwrap();
        run_flush_after_the_copies(&index_path, node, 7, || open_walless(&index_path));
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}

/// A marker that never lands hands the staged outputs to nobody: the run
/// removes them, or the next one would refuse them by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marker_that_does_not_land_leaves_nothing_staged() {
    let (index_path, node) = walless_fixture("marker-not-landed", 60);
    tokio::task::spawn_blocking(move || {
        let before = served_texts(&node);
        let path = index_path.clone();
        install_at(Point::CommitStaged, index_path.clone(), move |_| {
            for name in staged_markers(&path) {
                std::fs::remove_file(path.with_file_name(name))
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        });
        let status = compact(&node).expect_err("there is no marker to land");
        assert!(
            status.message().contains("write the compaction marker"),
            "{status}"
        );
        assert_eq!(unpublished_outputs(&index_path), Vec::<String>::new());
        assert!(!default_work_dir(&index_path).exists());
        assert_eq!(served_texts(&node), before);
        compact(&node).unwrap();
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
    })
    .await
    .unwrap();
}
