//! A compaction's cutover over rows and deletes a flush acknowledged while
//! it ran, seen through the crash and the reopen that follow.

use super::wal_clock::{
    append_a_document_awaiting_its_vector, compacts_to_what_it_serves, crash_with_a_synced_log,
    delete_row, replayable_log, tombstone_records,
};
use super::wal_fence::flush_markers;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::harness::TEST_MODEL;
use crate::pb::CompactShardRequest;

/// A document whose vector has not arrived when the cutover fences writers
/// goes into the rewritten log and stays in the tail through the closing
/// flush, so the rewritten rows' own marker is the only one a reopen finds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_over_a_row_awaiting_its_vector_reopens_without_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-compacted-over-tail");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        segment_staging_hook::install_at(
            Point::CaughtUp,
            config.index_path.clone().unwrap(),
            |node| {
                append_a_document_awaiting_its_vector(node);
                Ok(())
            },
        );
        let compacted = node.compact_shard(&CompactShardRequest::default()).unwrap();
        assert_eq!(compacted.rows_before, 4);
        assert_eq!(served_texts(&node).len(), 4, "three rows and the document");
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 3, "the compacted rows");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![3]);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A delete a flush acknowledged while a compaction ran is logged again
/// in the rewritten generation, ahead of a document still awaiting its
/// vector at the cutover. The closing flush cannot seal that document,
/// and the delete stays durable all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_flushed_during_a_compaction_survives_a_crash_after_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-compacted-tail-delete");
        flush_rows(&node, "row", 4);
        segment_staging_hook::install_at(
            Point::CaughtUp,
            config.index_path.clone().unwrap(),
            |node| {
                delete_row(node, 2);
                node.flush_index().map_err(|refusal| refusal.to_string())?;
                append_a_document_awaiting_its_vector(node);
                Ok(())
            },
        );
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        let before = served_texts(&node);
        assert!(!before.contains(&"row2 common".to_string()), "{before:?}");
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 3, "{served:?}");
        assert!(!served.contains(&"row2 common".to_string()), "{served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4, 4]);
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A delete no flush reported, logged behind a row while a compaction
/// ran, does not hold the cutover back when a document awaiting its
/// vector keeps the closing flush from sealing: nothing reported is at
/// risk, and a crash cuts the unflushed row and delete as it would have
/// before the compaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_over_a_delete_no_flush_reported_commits() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("cutover-unreported-delete");
        flush_rows(&node, "row", 4);
        segment_staging_hook::install_at(
            Point::CaughtUp,
            config.index_path.clone().unwrap(),
            |node| {
                append_rows(node, "late", 1);
                delete_row(node, 2);
                append_a_document_awaiting_its_vector(node);
                Ok(())
            },
        );
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        assert_eq!(served_texts(&node).len(), 5, "row 2 is deleted");
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4, "the compacted rows");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4]);
        assert_eq!(tombstone_records(&log), 0);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A shard whose compaction cut over with its closing flush refused: a
/// delete, a row and a second delete, each acknowledged by a flush while
/// the build ran, reached the rewritten generation behind one another,
/// and a document still awaiting its vector keeps the closing flush from
/// sealing the row ahead of the second delete.
fn cut_over_behind_a_flushed_row_and_delete(label: &str) -> (NodeConfig, NodeServiceImpl) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    segment_staging_hook::install_at(
        Point::CaughtUp,
        config.index_path.clone().unwrap(),
        |node| {
            delete_row(node, 1);
            node.flush_index().map_err(|refusal| refusal.to_string())?;
            append_rows(node, "acked", 1);
            node.flush_index().map_err(|refusal| refusal.to_string())?;
            delete_row(node, 2);
            node.flush_index().map_err(|refusal| refusal.to_string())?;
            append_a_document_awaiting_its_vector(node);
            Ok(())
        },
    );
    let refusal = node
        .compact_shard(&CompactShardRequest::default())
        .unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
    assert!(
        refusal.message().contains("pending its closing flush"),
        "{refusal:?}"
    );
    (config, node)
}

/// A run whose closing flush refused leaves its work directory, and the
/// next run refuses a directory it did not empty.
fn compacts_again_to_what_it_serves(config: &NodeConfig, node: &NodeServiceImpl) {
    let left = crate::compaction::default_work_dir(config.index_path.as_ref().unwrap());
    std::fs::remove_dir_all(left).unwrap();
    compacts_to_what_it_serves(node);
}

fn sorted(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts
}

/// The cutover stays pending rather than commit a log whose durable point
/// lies before the delete, so a crash falls back to the generation that
/// holds the row and the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_that_would_strand_a_flushed_delete_stays_pending() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = cut_over_behind_a_flushed_row_and_delete("cutover-pending");
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let kept = ["acked0 common", "row0 common", "row3 common"];
        assert_eq!(sorted(served_texts(&node)), kept.map(String::from));
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 2);
        compacts_again_to_what_it_serves(&config, &node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// Once the vector lands, a flush seals the rows ahead of the delete and
/// completes the cutover: the rewritten generation then holds all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_completes_the_pending_cutover_once_its_tail_seals() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = cut_over_behind_a_flushed_row_and_delete("cutover-completed");
        node.flush_index().unwrap_err();
        let vector = AddVectorsRequest::vectors_only(
            crate::harness::unit_vectors(1, DIM, 99),
            DIM as u32,
            TEST_MODEL,
        );
        node.apply_batch_locked(&mut write_shard(&node.state), vector, None)
            .unwrap();
        node.flush_index().unwrap();
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let kept = [
            "acked0 common",
            "documents first",
            "row0 common",
            "row3 common",
        ];
        assert_eq!(sorted(served_texts(&node)), kept.map(String::from));
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4, 4, 6]);
        assert_eq!(tombstone_records(&log), 2);
        compacts_again_to_what_it_serves(&config, &node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

type ParkedFlush = (
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<Result<FlushResponse, Status>>,
);

/// A shard whose log ran well past what a rewrite of it will hold, and
/// a flush of it parked between its log sync and its seal, with no lock
/// held, as the flush `ReadWal` begins with can be when a cutover starts.
fn park_a_flush(label: &str) -> (NodeConfig, NodeServiceImpl, ParkedFlush) {
    let (config, node) = wal_shard(label);
    flush_rows(&node, "row", 4);
    append_rows(&node, "gone", 6);
    (4..10).for_each(|row| delete_row(&node, row));
    node.flush_index().unwrap();
    let (synced, at_sync) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    segment_staging_hook::install_at(
        Point::FlushSynced,
        config.index_path.clone().unwrap(),
        move |_| {
            synced.send(()).unwrap();
            released.recv().map_err(|gone| gone.to_string())
        },
    );
    let flusher = {
        let node = node.clone();
        std::thread::spawn(move || node.flush_index())
    };
    at_sync
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("the flush reaches its sync");
    (config, node, (release, flusher))
}

/// Let the parked flush go and take the refusal it must end in.
fn release_to_its_refusal((release, flusher): ParkedFlush) {
    release.send(()).unwrap();
    let refusal = flusher.join().unwrap().unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Aborted, "{refusal:?}");
    assert!(refusal.message().contains("new generation"), "{refusal:?}");
}

fn reports_nothing_past_its_watermark(node: &NodeServiceImpl) {
    let guard = read_shard(&node.state);
    let log = guard.wal.as_ref().expect("a WAL shard");
    assert!(log.acknowledged_clock() <= log.high_watermark());
}

/// A flush that synced the log a compaction then replaced holds a
/// watermark from that log, whose clocks ran further than the rewritten
/// one's. Finding the rewritten log at its end, it refuses and reports
/// nothing durable there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_that_spans_the_cutover_refuses() {
    tokio::task::spawn_blocking(|| {
        let (config, node, parked) = park_a_flush("cutover-spanned-flush");
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        release_to_its_refusal(parked);
        reports_nothing_past_its_watermark(&node);
        node.flush_index().unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// Let go while the cutover still waits for its closing flush, the
/// spanning flush refuses all the same: committing the cutover is left
/// to a flush that began on the rewritten log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_that_spans_the_cutover_does_not_commit_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node, parked) = park_a_flush("cutover-spanned-pending");
        segment_staging_hook::install_at(
            Point::FlushSynced,
            config.index_path.clone().unwrap(),
            move |node| {
                release_to_its_refusal(parked);
                let pending = read_shard(&node.state).pending_compaction.is_some();
                assert!(pending, "the closing flush commits the cutover");
                reports_nothing_past_its_watermark(node);
                Ok(())
            },
        );
        node.compact_shard(&CompactShardRequest::default()).unwrap();
        assert!(read_shard(&node.state).pending_compaction.is_none());
        reports_nothing_past_its_watermark(&node);
        assert_eq!(served_texts(&node).len(), 4);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}
