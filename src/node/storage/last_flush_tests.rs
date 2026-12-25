//! A last flush that fails. The log has every row and every delete.

use super::wal_clock::delete_row;
use super::wal_fence::next_segment_dir;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};

/// Start the shard again and wait for the rows of its log.
async fn started_again(config: &NodeConfig, node: NodeServiceImpl) -> NodeServiceImpl {
    drop(node);
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    node.rows_restored().await.unwrap();
    node
}

/// The seal fails after it took the rows out of the tail and logged a marker
/// for them, which the catalog never seals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_that_fails_at_a_stop_loses_nothing() {
    let (config, node) = wal_shard("stop-failed-seal");
    flush_rows(&node, "row", 3);
    delete_row(&node, 0);
    append_rows(&node, "last", 3);
    delete_row(&node, 1);
    delete_row(&node, 4);
    let taken = next_segment_dir(&config, &node);
    // No write of the catalog left a file there, so the seal keeps it.
    std::fs::write(&taken, b"in the way").unwrap();
    let last = node.flush_before_exit().await;
    last.flushed.unwrap_err();
    assert_eq!((last.unsealed, last.kept), (3, Ok(())));
    std::fs::remove_file(&taken).unwrap();

    let served = ["row2 common", "last0 common", "last2 common"];
    let node = started_again(&config, node).await;
    assert_eq!(served_texts(&node), served);
    // The rows can be sealed now, and a stop has nothing to keep.
    let last = node.flush_before_exit().await;
    last.flushed.unwrap();
    assert_eq!((last.unsealed, last.kept), (0, Ok(())));
    let node = started_again(&config, node).await;
    assert_eq!(served_texts(&node), served);
    drop(node);
    remove_shard(&config);
}

/// Every row is sealed, and the overlay with the deletes is not written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_that_fails_behind_its_seal_loses_no_delete() {
    let (config, node) = wal_shard("stop-failed-overlay");
    flush_rows(&node, "row", 3);
    append_rows(&node, "last", 1);
    delete_row(&node, 1);
    let index_path = config.index_path.clone().unwrap();
    segment_staging_hook::install_at(Point::FlushSealed, index_path, |node| {
        delete_row(node, 2);
        Err("no space left".into())
    });
    let last = node.flush_before_exit().await;
    last.flushed.unwrap_err();
    assert_eq!((last.unsealed, last.kept), (0, Ok(())));

    let node = started_again(&config, node).await;
    assert_eq!(served_texts(&node), ["row0 common", "last0 common"]);
    drop(node);
    remove_shard(&config);
}

/// A write that got in behind the last flush would be acknowledged and lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_write_gets_in_behind_the_last_flush() {
    let (config, node) = wal_shard("stop-late-write");
    flush_rows(&node, "row", 1);
    let last = node.flush_before_exit().await;
    assert!(node.mutation_gate.try_read().is_err());
    drop(last);
    assert!(node.mutation_gate.try_read().is_ok());
    drop(node);
    remove_shard(&config);
}
