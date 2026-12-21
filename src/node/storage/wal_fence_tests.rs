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

/// A flush that finds a part a failed seal left frozen seals the rows
/// behind it too, so a delete logged after them is durable when the flush
/// returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_after_a_failed_seal_fences_the_deletes_behind_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-flush-after-failed-seal");
        flush_rows(&node, "row", 4);
        append_rows(&node, "frozen", 2);
        let taken = next_segment_dir(&config, &node);
        std::fs::create_dir_all(&taken).unwrap();
        std::fs::write(taken.join("in-the-way"), b"").unwrap();
        node.seal_tail().unwrap_err();
        std::fs::remove_dir_all(&taken).unwrap();
        append_rows(&node, "behind", 1);
        delete_row(&node, 0);
        node.flush_index().unwrap();
        drop(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 6, "{served:?}");
        assert!(!served.contains(&"row0 common".to_string()), "{served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4, 6, 7]);
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// Markers count rows from the shard's slot offset while records carry
/// global ids: a delete before a seal is kept and applied again at the
/// open, one after it is cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_numbered_from_a_slot_offset_reopens_at_its_marker() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard_at("fence-slot-offset", 1000);
        flush_rows(&node, "row", 4);
        delete_row(&node, 1001);
        append_rows(&node, "later", 2);
        assert!(node.seal_tail().unwrap());
        delete_row(&node, 1000);
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 5, "{served:?}");
        assert!(!served.contains(&"row1 common".to_string()), "{served:?}");
        assert!(served.contains(&"row0 common".to_string()), "{served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(flush_markers(&log), vec![4, 4, 6]);
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A seal is its own durable point: the log is synced through the rows'
/// marker by the time their segment is published, with no flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_leaves_the_log_synced_through_its_marker() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-seal-sync");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        append_rows(&node, "later", 2);
        assert!(node.seal_tail().unwrap());
        {
            let guard = read_shard(&node.state);
            let wal = guard.wal.as_ref().expect("a WAL shard");
            assert!(!wal.is_dirty(), "the seal synced what it published over");
            assert_eq!(wal.durable_clock(), wal.high_watermark());
        }
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A snapshot install's rotation leaves the new log at a durable point of
/// the installed rows: a crash right after reopens with its two markers
/// and nothing logged since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rotated_log_reopens_at_its_snapshot_marker() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-rotated");
        flush_rows(&node, "row", 4);
        {
            let mut guard = write_shard(&node.state);
            let counts = (4, guard.bm25.as_ref().unwrap().doc_count());
            let path = config.index_path.as_ref().unwrap();
            NodeServiceImpl::rotate_wal_after_install(&mut guard, &config, path, counts).unwrap();
        }
        delete_row(&node, 0);
        crash_with_a_synced_log(node);

        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        let log = replayable_log(&config, &node);
        assert!(matches!(log.as_slice(), [Op::Snapshot(_), Op::Flush(_)]));
        assert_eq!(flush_markers(&log), vec![4]);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// ReadWal flushes until the log ends at its durable point, so a replica
/// is never sent a record the primary would cut at its next open. The
/// delete here is synced, as a compaction's tail pass leaves it, with no
/// marker after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_wal_exports_no_record_a_reopen_would_cut() {
    use crate::pb::node_service_server::NodeService;
    let (config, node) = tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("fence-read-wal");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        let mut guard = write_shard(&node.state);
        guard.wal.as_mut().expect("a WAL shard").flush().unwrap();
        drop(guard);
        (config, node)
    })
    .await
    .unwrap();
    let request = ReadWalRequest {
        generation: 0,
        after_clock: 0,
    };
    let mut feed = node
        .read_wal(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    let mut exported = Vec::new();
    while let Some(frame) = tokio_stream::StreamExt::next(&mut feed).await {
        let frame = frame.unwrap();
        if !frame.completed {
            let record: crate::pb::wal::WalRecord =
                prost::Message::decode(frame.record.as_slice()).unwrap();
            exported.extend(record.op);
        }
    }
    assert_eq!(tombstone_records(&exported), 1);
    tokio::task::spawn_blocking(move || {
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(replayable_log(&config, &node), exported);
        assert_eq!(served_texts(&node).len(), 3);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}
