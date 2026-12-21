//! Reopening a WAL shard after a crash: whatever the log held past the
//! shard's last durable point is cut from every file, so the generation's
//! clocks stay contiguous and a replay of the log is the shard that opened.

use super::*;
use crate::pb::wal::wal_record::Op;
use crate::pb::{CompactShardRequest, Replacement};

/// Sync the log without flushing the shard, as a compaction's tail pass
/// does, then drop the node with its tail unsealed.
pub(super) fn crash_with_a_synced_log(node: NodeServiceImpl) {
    write_shard(&node.state)
        .wal
        .as_mut()
        .expect("a WAL shard")
        .flush()
        .unwrap();
    drop(node);
}

pub(super) fn delete_row(node: &NodeServiceImpl, id: u64) {
    let mut guard = write_shard(&node.state);
    let deleted = node
        .delete_documents_locked(&mut guard, &[id], None)
        .unwrap();
    assert_eq!(deleted.deleted, 1);
}

fn generation_of(config: &NodeConfig) -> PathBuf {
    let wal_dir = crate::wal::wal_dir(config.index_path.as_ref().unwrap());
    crate::wal::latest_gen(&wal_dir).unwrap().unwrap().1
}

/// Every record of the shard's log in clock order, read both ways a
/// consumer reads it: whole, and tailed through the writer's watermark.
pub(super) fn replayable_log(config: &NodeConfig, node: &NodeServiceImpl) -> Vec<Op> {
    let generation = generation_of(config);
    let whole = crate::wal::read_clocked_records(&generation, 0)
        .unwrap_or_else(|error| panic!("read the reopened log: {error}"));
    let watermark = read_shard(&node.state)
        .wal
        .as_ref()
        .expect("a WAL shard")
        .high_watermark();
    let tailed = crate::wal::ClockedTail::start(&generation, 0)
        .read_through(watermark)
        .unwrap_or_else(|error| panic!("tail the reopened log: {error}"));
    assert_eq!(whole.len() as u64, watermark, "clocks run 1..=watermark");
    assert_eq!(whole, tailed);
    whole.into_iter().filter_map(|record| record.op).collect()
}

/// The reopened shard and a compaction from its log serve the same rows.
pub(super) fn compacts_to_what_it_serves(node: &NodeServiceImpl) {
    let mut served = served_texts(node);
    let compacted = node
        .compact_shard(&CompactShardRequest::default())
        .unwrap_or_else(|refusal| panic!("compact the reopened shard: {refusal}"));
    assert_eq!(compacted.rows_after, served.len() as u64);
    // A compaction orders rows by bucket.
    let mut after = served_texts(node);
    served.sort();
    after.sort();
    assert_eq!(after, served);
}

/// A document whose vector has not arrived: it stays in the tail through
/// a flush that defers it.
pub(super) fn append_a_document_awaiting_its_vector(node: &NodeServiceImpl) {
    let spec = body_spec();
    let text = "documents first".to_string();
    let analyzed = crate::analyzer::analyze_document_native(&text, Some(&spec)).unwrap();
    let document = MaterializedDocument {
        doc: AddDocumentsRequest {
            text,
            analysis: Some(spec),
            ..Default::default()
        },
        analyzed,
        vector: None,
        stable_routing_key: None,
    };
    node.apply_document_locked(&mut write_shard(&node.state), document, &mut 0, &mut 0)
        .unwrap();
}

pub(super) fn tombstone_records(log: &[Op]) -> usize {
    log.iter()
        .filter(|op| matches!(op, Op::DeleteDocument(_) | Op::Replacement(_)))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_after_an_unsealed_row_are_cut_from_every_file() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-unsealed-row");
        flush_rows(&node, "row", 4);
        append_rows(&node, "unsealed", 1);
        delete_row(&node, 1);
        {
            let mut guard = write_shard(&node.state);
            let replaced = node
                .commit_replacements_locked(
                    &mut guard,
                    &[Replacement {
                        old_doc_id: 2,
                        new_doc_id: 4,
                    }],
                    None,
                )
                .unwrap();
            assert_eq!(replaced.committed, 1);
        }
        crash_with_a_synced_log(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4, "the sealed rows, all live");
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 0, "no row was durably deleted");
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_over_an_unsealed_row_leaves_no_clock_gap() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-flush-over-tail");
        flush_rows(&node, "row", 2);
        append_a_document_awaiting_its_vector(&node);
        node.flush_closing_cutover().unwrap();
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 2);
        replayable_log(&config, &node);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_synced_after_the_last_flush_is_cut_on_reopen() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-unflushed-delete");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        crash_with_a_synced_log(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4, "the delete never flushed");
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 0);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_before_a_later_seal_survives_in_the_log_and_the_shard() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-delete-then-seal");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        append_rows(&node, "later", 2);
        // A seal with no flush: the segment publishes, the overlay does not.
        assert!(node.seal_tail().unwrap());
        drop(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 5, "{served:?}");
        assert!(!served.contains(&"row1 common".to_string()), "{served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_of_an_unsealed_row_does_not_outlive_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-tail-delete");
        flush_rows(&node, "row", 4);
        append_rows(&node, "lost", 2);
        delete_row(&node, 5);
        crash_with_a_synced_log(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        // The ids the lost rows held are assigned again.
        flush_rows(&node, "again", 2);
        assert_eq!(served_texts(&node).len(), 6);
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 0);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A flush that cannot seal a row refuses rather than acknowledge the
/// delete logged after it: the delete is past the last point a reopen
/// keeps, and it is cut with the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_refuses_a_delete_behind_a_row_it_cannot_seal() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-delete-over-tail");
        flush_rows(&node, "row", 4);
        append_a_document_awaiting_its_vector(&node);
        delete_row(&node, 1);
        let refusal = node.flush_closing_cutover().unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::FailedPrecondition);
        assert!(refusal.message().contains("flush again"), "{refusal:?}");
        crash_with_a_synced_log(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        assert_eq!(served_texts(&node).len(), 4);
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 0);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}

/// A delete logged before the row a flush cannot seal is fenced by the
/// marker the log holds ahead of that row, so the flush makes it durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delete_logged_before_an_unsealed_row_survives_a_flush_over_it() {
    tokio::task::spawn_blocking(|| {
        let (config, node) = wal_shard("clock-delete-before-tail");
        flush_rows(&node, "row", 4);
        delete_row(&node, 1);
        append_a_document_awaiting_its_vector(&node);
        node.flush_closing_cutover().unwrap();
        crash_with_a_synced_log(node);
        let node = NodeServiceImpl::open(config.clone(), None).unwrap();
        let served = served_texts(&node);
        assert_eq!(served.len(), 3, "{served:?}");
        assert!(!served.contains(&"row1 common".to_string()), "{served:?}");
        let log = replayable_log(&config, &node);
        assert_eq!(tombstone_records(&log), 1);
        compacts_to_what_it_serves(&node);
        drop(node);
        remove_shard(&config);
    })
    .await
    .unwrap();
}
