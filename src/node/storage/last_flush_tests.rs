//! A last flush that fails. The log has every row and every delete.

use super::wal_clock::delete_row;
use super::wal_fence::next_segment_dir;
use super::*;
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::LostWrites;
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
    assert_eq!(node.writes_a_stop_loses(), lost(1, 101));
    let last = node.flush_before_exit().await;
    assert_eq!((last.unsealed, last.kept), (1, Ok(())));
    assert_eq!(last.lost, LostWrites::default());
    drop(node);

    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    assert_eq!(node.writes_a_stop_loses().rows, 0, "on their way back");
    node.rows_restored().await.unwrap();
    assert_eq!(node.writes_a_stop_loses().rows, 0, "back");
    append_row(&node, "new".into(), None).unwrap();
    append_row(&node, "last".into(), None).unwrap();
    assert_eq!(node.writes_a_stop_loses(), lost(2, 102));
    faults::fail(shard_dir(&config), Step::Sync, 0, usize::MAX);
    let last = node.flush_before_exit().await;
    faults::clear(shard_dir(&config));
    last.kept.unwrap_err();
    assert_eq!((last.unsealed, last.lost), (3, lost(2, 102)));

    let node = started_again(&config, node).await;
    assert_eq!(physical_rows(&read_shard(&node.state)), 2);
    assert_eq!(node.writes_a_stop_loses().rows, 0);
    drop(node);
    remove_shard(&config);
}

fn lost(rows: u64, first_id: u64) -> LostWrites {
    LostWrites {
        rows,
        first_id,
        deletes: Vec::new(),
        is_sure: true,
        deletes_are_sure: true,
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
    let up_to = LostWrites {
        is_sure: false,
        deletes_are_sure: false,
        ..lost(2, 1)
    };
    assert_eq!(last.lost, up_to);
    let said = up_to.report(Path::new("a"), "because").join("\n");
    assert!(
        said.starts_with("ROWS LOST: up to 2 rows of a, from id 1 on: because. The shard can't")
    );
    let said = lost(2, 1).report(Path::new("a"), "because");
    let sure = "ROWS LOST: 2 rows of a, from id 1 on: because. Send them again after the start";
    assert_eq!(said, [sure]);
    drop(node);
    remove_shard(&config);
}

/// The note of a stop has its name, but the folder's sync failed. A power cut can take the
/// name back, so nobody knows whether the next start has the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_whose_note_may_be_gone_says_that_it_is_not_sure() {
    let (config, node) = wal_shard("stop-note-unsure");
    flush_rows(&node, "sealed", 1);
    append_row(&node, "waits".into(), None).unwrap();
    faults::fail(shard_dir(&config), Step::SyncFolder, 0, usize::MAX);
    let last = node.flush_before_exit().await;
    faults::clear(shard_dir(&config));
    let up_to = LostWrites {
        is_sure: false,
        deletes_are_sure: false,
        ..lost(1, 1)
    };
    assert_eq!((last.kept.is_err(), &last.lost), (true, &up_to));
    // It keeps every write out, the next stop too.
    drop(last);
    assert_eq!(node.writes_a_stop_loses(), up_to);
    // The next note is sure again.
    let last = node.flush_before_exit().await;
    last.kept.unwrap();
    assert_eq!(last.lost, LostWrites::default());
    assert!(node.writes_a_stop_loses().is_nothing());
    let node = started_again(&config, node).await;
    assert_eq!(physical_rows(&read_shard(&node.state)), 2);
    drop(node);
    remove_shard(&config);
}

/// A delete that no flush has seen is lost with the process, and the document is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_names_the_deletes_that_are_undone() {
    for logs in [true, false] {
        let (mut config, node) = wal_shard_at("stop-undoes-deletes", 100);
        let node = match logs {
            true => node,
            false => {
                drop(node);
                remove_shard(&config);
                std::fs::create_dir_all(shard_dir(&config)).unwrap();
                config.wal = false;
                NodeServiceImpl::new(Some(fresh_index()), config.clone())
            }
        };
        flush_rows(&node, "row", 6);
        delete_row(&node, 101);
        node.flush_index().unwrap();
        assert!(node.writes_a_stop_loses().is_nothing());
        delete_row(&node, 104);
        delete_row(&node, 102);
        let undone = LostWrites {
            deletes: vec![102, 104],
            ..lost(0, 106)
        };
        assert_eq!(node.writes_a_stop_loses(), undone, "logs: {logs}");
        let said = undone.report(Path::new("a"), "because").join("\n");
        assert!(
            said.starts_with("DELETES LOST: 2 documents of a that"),
            "{said}"
        );
        assert!(said.ends_with("again then: 102, 104"), "{said}");
        let node = started_again(&config, node).await;
        assert_eq!(served_texts(&node).len(), 5, "logs: {logs}");
        assert!(node.writes_a_stop_loses().is_nothing());
        drop(node);
        remove_shard(&config);
    }
}
