//! A shard that holds all three kinds of rows: with a vector alone, with a
//! document alone, and with both. Its first rows took no document, and its
//! last ones were sealed before their vectors came.

use super::vectors_first::{
    bind, delete, in_order, keeps_layers, pair, row, sealed, shard_to_compact, write_rows, Row,
};
use super::*;
use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::InstallSnapshotFromRequest;
use pipestream_search::replication::sync_once;

/// The row at `at` with its document and no vector.
fn document_alone(at: usize) -> Row {
    Row {
        vector: None,
        ..row(at, true)
    }
}

/// Write the document of the row at `at`, with a year if it has one.
async fn write_document(shard: &mut Client, at: usize, with_a_year: bool) {
    let mut request = document(2000 + at as i64, None);
    request.text = row(at, true).text.unwrap();
    if !with_a_year {
        request.integers.clear();
    }
    add_document(shard, request).await.unwrap();
}

/// Rows 0 and 1 hold a vector alone, 2 and 3 are whole, 4 to 6 hold a
/// document alone, 5 of them without a year. Rows 1 and 6 are deleted.
async fn write_every_kind(shard: &mut Client) {
    write_rows(shard, 0, &[false, false, true, true]).await;
    for (at, with_a_year) in [(4, true), (5, false), (6, true)] {
        write_document(shard, at, with_a_year).await;
    }
    flush(shard).await;
    delete(shard, 1).await;
    delete(shard, 6).await;
}

async fn compact(shard: &mut Client, column: &str, tail_bound: u32) -> Result<(), Status> {
    let request = CompactShardRequest {
        partition_column: column.into(),
        tail_bound,
        ..Default::default()
    };
    shard.compact_shard(request).await.map(|_| ())
}

/// In outputs of one row and in outputs that could take every row, and once
/// more from what the first compaction made. By a column, the rows come by
/// their year and then those without one, first where the row has a vector
/// and then where it has none.
#[tokio::test]
async fn a_compaction_keeps_every_kind_of_row() {
    for (column, wal) in [("year", true), ("year", false), ("", true)] {
        for bound in [256, 1] {
            let case = format!("{column:?}, log {wal}, bound {bound}");
            let directory = directory("mixed-compacted");
            let mut shard = shard_to_compact(&directory, wal).await;
            write_every_kind(&mut shard).await;
            let kept = [
                row(2, true),
                row(3, true),
                row(0, false),
                document_alone(4),
                document_alone(5),
            ];
            for run in ["first", "second"] {
                let compacted = compact(&mut shard, column, bound).await;
                compacted.unwrap_or_else(|refused| panic!("{case}, {run}: {refused}"));
                let found = sealed(&directory);
                let without = found.iter().position(|row| row.vector.is_none());
                assert_eq!(without, Some(3), "{case}, {run}");
                if column.is_empty() {
                    assert_eq!(in_order(found), in_order(kept.to_vec()), "{case}, {run}");
                } else {
                    assert_eq!(found, kept, "{case}, {run}");
                }
                shard = serve_config(keeps_layers(&directory, wal)).await.1;
                // The index counts every row, also one without a vector.
                assert_eq!(rows(&mut shard).await, (5, 5), "{case}, {run}");
                let found = hits(&mut shard, "body", "document", &body_spec()).await;
                assert_eq!(found.unwrap().len(), 4, "{case}, {run}");
            }
        }
    }
}

/// The only row with a year is deleted, so the year orders nothing any more.
/// That run fails in the middle, and the next one has nothing to clear away.
#[tokio::test]
async fn a_failed_compaction_leaves_nothing_in_the_way_of_the_next() {
    for wal in [true, false] {
        let directory = directory("compaction-failed");
        let mut shard = shard_to_compact(&directory, wal).await;
        write_rows(&mut shard, 0, &[true, false]).await;
        delete(&mut shard, 0).await;
        for _ in 0..2 {
            let refused = compact(&mut shard, "year", 256).await.unwrap_err();
            assert!(refused.message().contains("no live document"), "{refused}");
        }
        write_rows(&mut shard, 2, &[true]).await;
        compact(&mut shard, "year", 256).await.unwrap();
        assert_eq!(sealed(&directory), [row(2, true), row(1, false)]);
    }
}

/// A replica that starts from nothing, from the log as it was written and
/// from the one that a compaction wrote anew, and one that catches up after
/// every flush of the source.
#[tokio::test]
async fn a_new_replica_catches_up_over_every_kind_of_row() {
    for how in ["written", "compacted", "every flush"] {
        let directory = directory("mixed-replicated");
        let ([mut source, mut copy], mut cursor) = pair(&directory).await;
        write_rows(&mut source, 0, &[false, false, true, true]).await;
        if how == "every flush" {
            cursor = sync_once(&cursor).await.unwrap();
        }
        for at in [4, 5] {
            write_document(&mut source, at, true).await;
        }
        flush(&mut source).await;
        delete(&mut source, 1).await;
        if how == "compacted" {
            compact(&mut source, "", 256).await.unwrap();
        }
        let synced = sync_once(&cursor).await;
        cursor = synced.unwrap_or_else(|refused| panic!("{how}: {refused}"));
        let replica = directory.join("replica");
        assert_eq!(
            sealed(&replica),
            sealed(&directory.join("primary")),
            "{how}"
        );
        assert_eq!(rows(&mut copy).await, rows(&mut source).await, "{how}");
        assert_eq!(sync_once(&cursor).await.unwrap(), cursor, "{how}");

        write_document(&mut source, 6, true).await;
        flush(&mut source).await;
        sync_once(&cursor).await.unwrap();
        assert_eq!(
            sealed(&replica),
            sealed(&directory.join("primary")),
            "{how}"
        );
    }
}

/// The compaction drops the last row with a vector and leaves the documents.
#[tokio::test]
async fn a_shard_whose_vectors_were_all_compacted_away_installs_elsewhere() {
    for wal in [true, false] {
        let directory = directory("vectors-gone");
        let source_directory = directory.join("source");
        std::fs::create_dir_all(&source_directory).unwrap();
        if !wal {
            bind(&source_directory);
        }
        let (address, mut source) = serve_config(keeps_layers(&source_directory, wal)).await;
        calibrate(&mut source).await;
        write_rows(&mut source, 0, &[true]).await;
        write_document(&mut source, 1, true).await;
        flush(&mut source).await;
        delete(&mut source, 0).await;
        compact(&mut source, "year", 256).await.unwrap();

        let receiver_directory = directory.join("receiver");
        let (_, mut receiver) = serve_config(keeps_layers(&receiver_directory, wal)).await;
        calibrate(&mut receiver).await;
        let install = InstallSnapshotFromRequest {
            source: Some(Source::PeerAddr(address)),
            ..Default::default()
        };
        let installed = receiver.install_snapshot_from(install).await;
        installed.unwrap_or_else(|refused| panic!("log {wal}: {refused}"));
        assert_eq!(
            sealed(&receiver_directory),
            [document_alone(1)],
            "log {wal}"
        );
        let reopened = serve_config(keeps_layers(&receiver_directory, wal)).await;
        assert_eq!(rows(&mut { reopened.1 }).await, (1, 1), "log {wal}");
    }
}

/// Nothing but documents is left after the first compaction. The shard keeps
/// its calibration and compacts again, also after a restart.
#[tokio::test]
async fn documents_left_without_any_vector_compact_again() {
    for (wal, restart) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("log {wal}, restart {restart}");
        let directory = directory("vectors-gone-again");
        let mut shard = shard_to_compact(&directory, wal).await;
        write_rows(&mut shard, 0, &[false, true]).await;
        for at in [2, 3, 4] {
            write_document(&mut shard, at, true).await;
        }
        flush(&mut shard).await;
        let calibrated = health(&mut shard).await.scoring_fingerprint;
        assert!(!calibrated.is_empty());
        delete(&mut shard, 0).await;
        delete(&mut shard, 1).await;
        compact(&mut shard, "year", 1).await.unwrap();
        delete(&mut shard, 1).await;
        if restart {
            flush(&mut shard).await;
            shard = serve_config(keeps_layers(&directory, wal)).await.1;
        }
        let again = compact(&mut shard, "year", 1).await;
        again.unwrap_or_else(|refused| panic!("{case}: {refused}"));
        let left = [document_alone(2), document_alone(4)];
        assert_eq!(sealed(&directory), left, "{case}");
        let served = health(&mut shard).await;
        assert_eq!(served.scoring_fingerprint, calibrated, "{case}");
        assert_eq!((served.num_vectors, served.document_slots), (2, 2));
    }
}
