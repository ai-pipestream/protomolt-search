//! A shard that sealed vectors alone and took documents afterwards. It keeps
//! token positions and sentences, so every segment has to say so, also one
//! without a document.

use pipestream_search::pb::DeleteDocumentsRequest;
use pipestream_search::postings::Bm25Index;
use pipestream_search::reconcile::{reconcile, ReconcileOptions};
use pipestream_search::replication::{sync_once, ReplicaCursor};
use pipestream_search::reshard::SpillCut;

use super::*;

/// What one row of a shard holds.
#[derive(Clone, Debug, PartialEq, PartialOrd)]
pub(super) struct Row {
    pub(super) text: Option<String>,
    pub(super) vector: Option<Vec<f32>>,
}

pub(super) fn row(at: usize, with_document: bool) -> Row {
    Row {
        text: with_document.then(|| format!("document {at}")),
        vector: Some(unit_vectors(16, DIM, 11)[at * DIM..(at + 1) * DIM].to_vec()),
    }
}

pub(super) fn keeps_layers(directory: &Path, wal: bool) -> NodeConfig {
    NodeConfig {
        position_fields: vec!["body".into()],
        sentence_fields: vec!["body".into()],
        ..config(directory, &["body"], wal)
    }
}

/// Write the row at `at`, with its document if it has one.
async fn write(shard: &mut Client, at: usize, with_document: bool) {
    let row = row(at, with_document);
    if let Some(text) = row.text {
        let document = AddDocumentsRequest {
            text,
            ..document(2000 + at as i64, None)
        };
        add_document(shard, document).await.unwrap();
    }
    let vector = AddVectorsRequest::vectors_only(row.vector.unwrap(), DIM as u32);
    let vectors = tokio_stream::iter([vector]);
    shard.add_vectors(vectors).await.unwrap();
}

/// The rows from `from` on, and a flush after each group of them that has a
/// document or has none.
pub(super) async fn write_rows(shard: &mut Client, from: usize, with_document: &[bool]) {
    for (at, &has) in with_document.iter().enumerate() {
        write(shard, from + at, has).await;
        if with_document.get(at + 1) != Some(&has) {
            flush(shard).await;
        }
    }
}

/// Every sealed row of the shard in `directory`, with its label.
pub(super) fn sealed(directory: &Path) -> Vec<Row> {
    let set = OpenedSegmentSet::open(segments_root(&directory.join("shard"))).unwrap();
    let mut found = Vec::new();
    for i in 0..set.len() {
        let documents = set.bm25(i);
        assert!(documents.field_has_positions(0) && documents.field_has_sentences(0));
        let exact = set.exact_vectors(i);
        for at in 0..set.metadata(i).rows as usize {
            found.push(Row {
                text: Bm25Index::text(documents, at as u32),
                vector: exact.map(|rows| rows.row_values(at, at + 1).unwrap()),
            });
        }
    }
    found
}

pub(super) fn in_order(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
    rows
}

pub(super) async fn delete(shard: &mut Client, id: u64) {
    let request = DeleteDocumentsRequest {
        doc_ids: vec![id],
        ..Default::default()
    };
    shard.delete_documents(request).await.unwrap();
}

/// Bind the shard in `directory`, which has not been opened yet.
pub(super) fn bind(directory: &Path) {
    let catalog = SegmentCatalog::open(segments_root(&directory.join("shard"))).unwrap();
    let binding = StoredBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    };
    catalog.publish_binding(&binding).unwrap();
}

/// A calibrated shard that can compact: one without a log has to be bound.
pub(super) async fn shard_to_compact(directory: &Path, wal: bool) -> Client {
    if !wal {
        bind(directory);
    }
    let (_, mut shard) = serve_config(keeps_layers(directory, wal)).await;
    calibrate(&mut shard).await;
    shard
}

/// By WAL bucket, by a column that rows without a document do not have, and
/// by that column from the segments of a shard without a log.
#[tokio::test]
async fn a_compaction_keeps_the_rows_without_a_document() {
    for (column, wal) in [("", true), ("year", true), ("year", false)] {
        let case = format!("{column:?}, log {wal}");
        let directory = directory("vectors-compacted");
        let mut shard = shard_to_compact(&directory, wal).await;
        write_rows(&mut shard, 0, &[false, false, false, true, true]).await;
        delete(&mut shard, 1).await;

        let request = CompactShardRequest {
            partition_column: column.into(),
            tail_bound: 1,
            ..Default::default()
        };
        let compacted = shard.compact_shard(request).await;
        compacted.unwrap_or_else(|refused| panic!("{case}: {refused}"));
        let kept = [row(0, false), row(2, false), row(3, true), row(4, true)];
        assert_eq!(
            in_order(sealed(&directory)),
            in_order(kept.into()),
            "{case}"
        );

        let (_, mut shard) = serve_config(keeps_layers(&directory, wal)).await;
        assert_eq!(rows(&mut shard).await, (4, 4), "{case}");
        write_rows(&mut shard, 5, &[true]).await;
        let found = hits(&mut shard, "body", "document", &body_spec()).await;
        assert_eq!(found.unwrap().len(), 3, "{case}");
    }
}

/// The rows without a value come last in the order of their ids, whether they
/// have a document or not.
#[tokio::test]
async fn a_compaction_by_a_column_keeps_the_order_of_the_rows_without_a_value() {
    for wal in [true, false] {
        let directory = directory("vectors-in-order");
        let mut shard = shard_to_compact(&directory, wal).await;
        write_rows(&mut shard, 0, &[false]).await;
        let without_a_year = AddDocumentsRequest {
            text: row(1, true).text.unwrap(),
            integers: Vec::new(),
            ..document(0, None)
        };
        add_document(&mut shard, without_a_year).await.unwrap();
        write_rows(&mut shard, 1, &[false]).await;
        write_rows(&mut shard, 2, &[false, true]).await;

        let request = CompactShardRequest {
            partition_column: "year".into(),
            tail_bound: 1,
            ..Default::default()
        };
        shard.compact_shard(request).await.unwrap();
        let kept = [row(3, true), row(0, false), row(1, true), row(2, false)];
        assert_eq!(sealed(&directory), kept, "log {wal}");
    }
}

/// A primary and its replica, both calibrated, and where the replica starts.
pub(super) async fn pair(directory: &Path) -> ([Client; 2], ReplicaCursor) {
    let served = [directory.join("primary"), directory.join("replica")];
    let [(primary, mut source), (replica, mut copy)] = [
        serve_config(keeps_layers(&served[0], true)).await,
        serve_config(keeps_layers(&served[1], true)).await,
    ];
    calibrate(&mut source).await;
    calibrate(&mut copy).await;
    let cursor = ReplicaCursor {
        primary,
        replica,
        wal_generation: 0,
        clock: 0,
    };
    ([source, copy], cursor)
}

/// A replica that catches up once, and one that does after every flush. The
/// first needs only one more segment, for the last row: no segment ends with
/// a vector alone behind a document.
#[tokio::test]
async fn a_replica_catches_up_over_rows_without_a_document() {
    let groups: [(usize, &[bool]); 4] = [
        (0, &[false, false]),
        (2, &[true, true]),
        (4, &[false]),
        (5, &[true, false]),
    ];
    for (every_flush, segments) in [(false, 2), (true, 5)] {
        let directory = directory("vectors-replicated");
        let ([mut source, mut copy], mut cursor) = pair(&directory).await;
        for (from, with_document) in groups {
            write_rows(&mut source, from, with_document).await;
            if every_flush {
                cursor = sync_once(&cursor).await.unwrap();
            }
        }
        cursor = sync_once(&cursor).await.unwrap();
        assert_eq!(rows(&mut copy).await, (7, 7), "every flush: {every_flush}");
        let replica = directory.join("replica");
        assert_eq!(sealed(&replica), sealed(&directory.join("primary")));
        let set = OpenedSegmentSet::open(segments_root(&replica.join("shard"))).unwrap();
        assert_eq!(set.len(), segments, "every flush: {every_flush}");
        assert_eq!(sync_once(&cursor).await.unwrap(), cursor);
    }
}

/// The first attempt sent a document and its vector and stopped there.
#[tokio::test]
async fn a_replica_seals_what_an_earlier_attempt_left() {
    let directory = directory("vectors-retried");
    let ([mut source, mut copy], cursor) = pair(&directory).await;
    write_rows(&mut source, 0, &[true, false]).await;
    write(&mut copy, 0, true).await;
    sync_once(&cursor).await.unwrap();
    assert_eq!(rows(&mut copy).await, (2, 2));
}

/// A document can come behind vectors alone that the replica holds. Behind
/// rows that it does not hold, the replica is not the one of the cursor.
#[tokio::test]
async fn a_replica_without_the_rows_before_a_document_gets_nothing() {
    let directory = directory("vectors-other-replica");
    let ([mut source, _copy], cursor) = pair(&directory).await;
    write_rows(&mut source, 0, &[true]).await;
    let mut cursor = sync_once(&cursor).await.unwrap();
    let other = serve_config(keeps_layers(&directory.join("other"), true));
    let (address, mut other) = other.await;
    calibrate(&mut other).await;
    cursor.replica = address;
    write_rows(&mut source, 1, &[true]).await;
    let refused = sync_once(&cursor).await.unwrap_err();
    assert!(refused.contains("replica document gap"), "{refused}");
    assert_eq!(rows(&mut other).await, (0, 0));
}

fn tree() -> PlacementTreeConfig {
    let leaf = |name: &str, cel: Option<&str>| PlacementNodeConfig {
        name: name.into(),
        cel: cel.map(str::to_string),
        shards: 1,
        ..Default::default()
    };
    PlacementTreeConfig {
        column: "leaf".into(),
        level_bits: 4,
        nodes: vec![leaf("recent", Some("year >= 2003")), leaf("old", None)],
    }
}

fn log(directory: &Path) -> std::path::PathBuf {
    resolve_gen(&pipestream_search::wal::wal_dir(&directory.join("shard"))).unwrap()
}

fn split(directory: &Path, out: &str, cut: SpillCut) -> Result<Vec<ChildImage>, String> {
    let options = TreeSplitOptions {
        source: TreeRowSource::Segments,
        cut,
        ..Default::default()
    };
    let analyze: &mut Analyzer = &mut |_| Err("the segments hold the analyzed text".into());
    let split = split_placement_tree_logs(
        &[log(directory)],
        &tree(),
        &directory.join(out),
        &[0, 100],
        None,
        options,
        analyze,
    );
    split.map(|split| split.images.children)
}

/// What the reconcile tool finds between the source and the first child.
fn reconciled(directory: &Path, child: &Path) -> Result<bool, String> {
    let report = reconcile(&ReconcileOptions {
        sources: vec![log(directory)],
        child: child.to_path_buf(),
        tree: tree(),
        child_index: 0,
        declaration: None,
        derive: Vec::new(),
        checks: Vec::new(),
        threads: 1,
    })?;
    Ok(report.is_clean() && report.matched == 1)
}

/// The tree asks for the values of a document, so there is no answer for a
/// row without one. Whether its segment has any document makes no
/// difference, and a deleted row needs no answer.
#[tokio::test]
async fn a_split_by_document_values_names_a_row_without_a_document() {
    let directory = directory("vectors-split");
    let (_, mut shard) = serve_config(keeps_layers(&directory, true)).await;
    calibrate(&mut shard).await;
    write_rows(&mut shard, 0, &[false]).await;
    for (at, with_document) in [(1, false), (2, true), (3, true)] {
        write(&mut shard, at, with_document).await;
    }
    flush(&mut shard).await;
    let by_year = || SpillCut::Column {
        column: "year".into(),
        rows_per_cut: 10,
    };
    for id in [0, 1] {
        let named = format!("live source id {id} has a vector and no document");
        for (out, cut) in [("hash", SpillCut::default()), ("year", by_year())] {
            let refused = split(&directory, &format!("{out}-{id}"), cut).unwrap_err();
            assert!(refused.contains(&named), "by {out}: {refused}");
        }
        delete(&mut shard, id).await;
        flush(&mut shard).await;
    }
    let children = split(&directory, "children", by_year()).unwrap();
    let documents: Vec<u64> = children.iter().map(|child| child.num_documents).collect();
    assert_eq!(documents, [1, 1]);
    let child = &children[0].vector_path;
    assert_eq!(reconciled(&directory, child), Ok(true));
    write(&mut shard, 4, false).await;
    flush(&mut shard).await;
    let refused = reconciled(&directory, child).unwrap_err();
    assert!(
        refused.contains("live row 4 has a vector and no document"),
        "{refused}"
    );
}
