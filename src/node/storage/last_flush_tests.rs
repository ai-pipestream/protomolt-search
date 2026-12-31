//! A last flush that fails. The log has every row and every delete.

use super::wal_clock::delete_row;
use super::wal_fence::next_segment_dir;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::LostRows;
use crate::wal::faults::{self, Step};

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

/// What a stop has kept in the log stands until the rows are sealed. A later stop that can't
/// write loses only the rows behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_stop_names_only_the_rows_that_no_log_holds() {
    let (config, node) = wal_shard_at("stop-twice", 100);
    flush_rows(&node, "sealed", 1);
    append_row(&node, "waits".into(), None).unwrap();
    assert_eq!(node.rows_a_stop_loses(), lost(1, 101));
    let last = node.flush_before_exit().await;
    assert_eq!((last.unsealed, last.kept), (1, Ok(())));
    assert_eq!(last.lost, LostRows::default());
    drop(node);

    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(node.rows_a_stop_loses().rows, 0, "on their way back");
    node.rows_restored().await.unwrap();
    assert_eq!(node.rows_a_stop_loses().rows, 0, "back");
    append_row(&node, "new".into(), None).unwrap();
    append_row(&node, "last".into(), None).unwrap();
    assert_eq!(node.rows_a_stop_loses(), lost(2, 102));
    faults::fail(shard_dir(&config), Step::Sync, 0, usize::MAX);
    let last = node.flush_before_exit().await;
    faults::clear(shard_dir(&config));
    last.kept.unwrap_err();
    assert_eq!((last.unsealed, last.lost), (3, lost(2, 102)));

    let node = started_again(&config, node).await;
    assert_eq!(physical_rows(&read_shard(&node.state)), 2);
    assert_eq!(node.rows_a_stop_loses().rows, 0);
    drop(node);
    remove_shard(&config);
}

fn lost(rows: u64, first_id: u64) -> LostRows {
    LostRows {
        rows,
        first_id,
        is_sure: true,
    }
}

/// Nobody knows what the next start reads in a log whose records are gone, also of the rows
/// that an earlier stop has kept there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_with_a_damaged_log_says_that_it_is_not_sure() {
    let (config, node) = wal_shard("stop-not-sure");
    flush_rows(&node, "sealed", 1);
    append_row(&node, "waits".into(), None).unwrap();
    drop(node.flush_before_exit().await);
    let node = started_again(&config, node).await;
    append_row(&node, "new".into(), None).unwrap();
    let log_lacks = |guard: &ShardState| guard.wal.as_ref().unwrap().lacks_a_row("a test");
    log_lacks(&read_shard(&node.state));
    let last = node.flush_before_exit().await;
    last.kept.unwrap_err();
    let up_to = LostRows {
        is_sure: false,
        ..lost(2, 1)
    };
    assert_eq!(last.lost, up_to);
    assert_eq!(up_to.to_string(), "up to 2 rows, from id 1 on");
    assert!(up_to.advice().contains("look there before"));
    assert_eq!(lost(2, 1).to_string(), "2 rows, from id 1 on");
    assert!(lost(2, 1).advice().starts_with("Send them again"));
    drop(node);
    remove_shard(&config);
}
