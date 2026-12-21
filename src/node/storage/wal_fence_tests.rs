//! The flush markers a seal, a flush and a compaction leave in the log,
//! seen through the reopen that cuts the log back to one of them.

use super::wal_clock::{
    append_a_document_awaiting_its_vector, compacts_to_what_it_serves, crash_with_a_synced_log,
    delete_row, replayable_log, tombstone_records,
};
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::pb::wal::wal_record::Op;
use crate::pb::CompactShardRequest;

fn flush_markers(log: &[Op]) -> Vec<u64> {
    log.iter()
        .filter_map(|op| match op {
            Op::Flush(marker) => Some(marker.sealed_rows),
            _ => None,
        })
        .collect()
}

/// The directory the shard's next seal publishes its segment as.
fn next_segment_dir(config: &NodeConfig, node: &NodeServiceImpl) -> PathBuf {
    let guard = read_shard(&node.state);
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        panic!("a segmented shard");
    };
    let generation = shard.snapshot().epoch() + 1;
    segments_root(config.index_path.as_ref().unwrap())
        .join("segments")
        .join(format!("seg-{generation:08}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flushed_delete_keeps_its_record_and_a_second_flush_adds_none() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-flushed-delete");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        node.flush_index().unwrap();
        let flushed = replayable_log(&config, &node);
        assert_eq!(flush_markers(&flushed), vec![4, 4]);
        node.flush_index().unwrap();
        assert_eq!(replayable_log(&config, &node), flushed);
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 3);
        let log = replayable_log(&config, &node);
        assert_eq!(log, flushed, "the reopen cut nothing");
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_retried_after_a_failure_keeps_a_later_delete_out_of_its_segment() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-retried-seal");
        flush_rows(&node, "row", 4);
        append_rows(&node, "frozen", 2);
        // The segment cannot be renamed over a directory that holds a file.
        let taken = next_segment_dir(&config, &node);
        std::fs::create_dir_all(&taken).unwrap();
        std::fs::write(taken.join("in-the-way"), b"").unwrap();
        node.seal_tail().unwrap_err();
        std::fs::remove_dir_all(&taken).unwrap();
        // The frozen rows' marker is in the log; this delete follows it.
        delete_row(&node, 4);
        assert!(node.seal_tail().unwrap());
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 6, "the delete never flushed: {served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4, 6]);
        assert_eq!(tombstone_records(&log), 0);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compacted_shard_reopens_on_its_rewritten_log() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-compacted");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        let compacted = node.compact_shard(&CompactShardRequest::default()).unwrap();
        assert_eq!((compacted.rows_before, compacted.rows_after), (4, 3));
        let rewritten = replayable_log(&config, &node);
        assert_eq!(flush_markers(&rewritten), vec![3]);
        append_rows(&node, "unsealed", 1);
        delete_row(&node, 0);
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 3, "the compacted rows, all live");
        assert_eq!(replayable_log(&config, &node), rewritten);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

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
