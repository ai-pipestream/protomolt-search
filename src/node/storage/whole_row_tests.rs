//! A row that has its document and not yet its vector, met by a flush that
//! nobody asked for. The row stays open, and its vector still finds it.

use super::*;
use crate::pb::node_service_server::NodeService;
use crate::pb::wal::{wal_record::Op, WalRecord};
use crate::pb::{ReadWalRequest, ReadWalResponse};

fn append_row(node: &NodeServiceImpl, text: String, vector: Option<Vec<f32>>) {
    let analysis = Some(body_spec());
    let analyzed = crate::analyzer::analyze_document_native(&text, analysis.as_ref()).unwrap();
    let row = crate::node::MaterializedDocument {
        doc: AddDocumentsRequest {
            text,
            analysis,
            ..Default::default()
        },
        analyzed,
        vector,
        stable_routing_key: None,
    };
    let mut guard = write_shard(&node.state);
    node.apply_document_locked(&mut guard, row, &mut 0, &mut 0)
        .unwrap();
}

impl Fixture {
    fn whole_row(&self) {
        let vector = Some(self.vector.clone());
        append_row(&self.node, "both parts".to_string(), vector);
    }

    /// The first of a row's two calls.
    fn document(&self) {
        append_row(&self.node, "one part".to_string(), None);
    }

    /// The second one.
    fn vector(&self) -> Result<(), Status> {
        let vector = AddVectorsRequest::vectors_only(self.vector.clone(), DIM as u32);
        self.node.apply_batch(vector, None).map(|_| ())
    }

    fn delete(&self, row: u64) {
        let mut guard = write_shard(&self.node.state);
        self.node
            .delete_documents_locked(&mut guard, &[row], None)
            .unwrap();
    }

    /// What a reader of the log gets after `after_clock`: the records, and
    /// the frame that describes the shard at their end.
    async fn read_log(&self, after_clock: u64) -> Result<(Vec<Op>, ReadWalResponse), Status> {
        let request = ReadWalRequest {
            generation: 0,
            after_clock,
        };
        let mut feed = self
            .node
            .read_wal(Request::new(request))
            .await?
            .into_inner();
        let mut records = Vec::new();
        loop {
            let frame = tokio_stream::StreamExt::next(&mut feed)
                .await
                .expect("the feed ends with its last frame")?;
            if frame.completed {
                return Ok((records, frame));
            }
            let record: WalRecord = prost::Message::decode(frame.record.as_slice()).unwrap();
            records.extend(record.op);
        }
    }

    /// The shard after a crash that kept every record of its log.
    fn reopened_after_a_crash(self) -> (NodeServiceImpl, PathBuf) {
        let mut guard = write_shard(&self.node.state);
        guard.wal.as_mut().expect("a logged shard").flush().unwrap();
        drop(guard);
        self.reopened()
    }

    fn reopened(self) -> (NodeServiceImpl, PathBuf) {
        let config = self.config.clone();
        let directory = self.crash();
        (NodeServiceImpl::open(config, None).unwrap(), directory)
    }
}

fn end_of_log(node: &NodeServiceImpl) -> u64 {
    let guard = read_shard(&node.state);
    guard.wal.as_ref().expect("a logged shard").high_watermark()
}

/// Rows, live rows and deleted rows of the prefix.
fn counts(end: &ReadWalResponse) -> (u64, u64, u64) {
    assert_eq!(end.num_vectors, end.document_slots);
    (end.num_vectors, end.live_docs, end.deleted_docs)
}

fn documents(records: &[Op]) -> usize {
    let documents = records
        .iter()
        .filter(|op| matches!(op, Op::AddDocuments(_)));
    documents.count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_of_the_log_leaves_a_row_open() {
    // The open row is the only one that is not sealed, or follows another.
    for unsealed in [0, 1] {
        let fixture = Fixture::new();
        fixture.whole_row();
        fixture.node.flush_index().unwrap();
        for _ in 0..unsealed {
            fixture.whole_row();
        }
        fixture.document();
        let (records, end) = fixture.read_log(0).await.unwrap();
        assert_eq!((documents(&records), counts(&end)), (1, (1, 1, 0)));
        fixture.vector().unwrap();
        let (rest, end) = fixture.read_log(end.high_watermark).await.unwrap();
        let rows = 2 + unsealed;
        assert_eq!(documents(&rest) as u64, rows - 1);
        assert_eq!(counts(&end), (rows, rows, 0));
    }
}

/// The document is larger than the write buffer of the log, so it is in
/// the file before anything syncs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_of_the_log_gets_no_record_that_a_crash_takes_back() {
    let fixture = Fixture::new();
    fixture.whole_row();
    let index_path = fixture.config.index_path.clone().unwrap();
    segment_staging_hook::install_at(Point::FlushSealed, index_path, |node| {
        append_row(node, "one part ".repeat(4096), None);
        Ok(())
    });
    let (read, end) = fixture.read_log(0).await.unwrap();
    let (node, directory) = fixture.reopened_after_a_crash();
    let kept = end_of_log(&node);
    assert_eq!((read.len() as u64, end.high_watermark), (kept, kept));
    assert_eq!(counts(&end), (1, 1, 0));
    drop(node);
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A delete that is logged after an open row is not durable before the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_of_the_log_gets_the_deletes_ahead_of_an_open_row() {
    let fixture = Fixture::new();
    fixture.whole_row();
    fixture.whole_row();
    fixture.node.flush_index().unwrap();
    fixture.delete(0);
    fixture.document();
    fixture.delete(1);
    let (_, end) = fixture.read_log(0).await.unwrap();
    assert_eq!(counts(&end), (2, 1, 1));
    fixture.vector().unwrap();
    let (_, end) = fixture.read_log(end.high_watermark).await.unwrap();
    assert_eq!(counts(&end), (3, 1, 2));
}

/// A reader can have more of the log than the shard has sealed. It is told
/// to wait, and is not sent back to the last sealed row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reader_past_the_sealed_rows_waits_for_the_next() {
    let fixture = Fixture::new();
    fixture.whole_row();
    fixture.document();
    let position = end_of_log(&fixture.node);
    let refused = fixture.read_log(position).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("retry once"), "{refused}");
    fixture.vector().unwrap();
    let (rest, end) = fixture.read_log(position).await.unwrap();
    assert_eq!((documents(&rest), counts(&end)), (0, (2, 2, 0)));
}

/// The caller of `Flush` says that no vector comes. From then on no
/// document waits for one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documents_wait_for_no_vector_once_a_flush_closed_one() {
    let fixture = Fixture::new();
    fixture.document();
    let (_, end) = fixture.read_log(0).await.unwrap();
    assert_eq!(counts(&end), (0, 0, 0));
    fixture.node.flush_index().unwrap();
    fixture.vector().unwrap_err();
    fixture.document();
    let (_, end) = fixture.read_log(end.high_watermark).await.unwrap();
    assert_eq!(counts(&end), (2, 2, 0));
}

/// Another client's document lands between the call that finds the tail full
/// and the seal, with the full tail before it or after a flush sealed that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_seal_of_a_full_tail_leaves_a_row_open() {
    for flushed in [false, true] {
        let fixture = Fixture::sealing_at(2);
        fixture.whole_row();
        fixture.whole_row();
        let index_path = fixture.config.index_path.clone().unwrap();
        segment_staging_hook::install_at(Point::SealDue, index_path, move |node| {
            if flushed {
                node.flush_index().map_err(|status| status.to_string())?;
            }
            append_row(node, "one part".to_string(), None);
            Ok(())
        });
        assert!(!fixture.node.seal_if_due_blocking().unwrap(), "{flushed}");
        fixture.vector().unwrap();
        fixture.node.flush_index().unwrap();
        assert_eq!(fixture.sealed_rows(), 3, "{flushed}");
    }
}

/// Rows in the snapshot and rows it lacks.
#[test]
fn an_export_leaves_an_open_row_in_place() {
    for wal in [true, false] {
        let fixture = Fixture::logging(wal);
        let export = |name: &str| {
            let repository = fixture.directory.join(name);
            let exported = fixture.node.export_snapshot_blocking(&repository).unwrap();
            let manifest = exported.manifest.unwrap();
            assert_eq!(manifest.vector_rows, manifest.document_rows);
            (manifest.document_rows, manifest.unsealed_rows)
        };
        fixture.document();
        let repository = fixture.directory.join("one-document");
        let refused = fixture.node.export_snapshot_blocking(&repository);
        let refused = refused.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains("1 rows are not"), "{refused}");
        fixture.vector().unwrap();
        assert_eq!(export("whole-row"), (1, 0), "log: {wal}");
        fixture.whole_row();
        fixture.document();
        assert_eq!(export("three-documents-two-vectors"), (1, 2), "log: {wal}");
        fixture.vector().unwrap();
        assert_eq!(export("whole-again"), (3, 0), "log: {wal}");
        fixture.document();
        fixture.node.flush_index().unwrap();
        fixture.document();
        let every_row = (5, 0);
        assert_eq!(export("no-vector-to-come"), every_row, "log: {wal}");
    }
}

/// Without a log a delete of a sealed row is in every copy at once. With one
/// it is durable no earlier than the row that was logged before it.
#[test]
fn an_export_counts_the_deletes_of_its_own_rows_alone() {
    for (wal, live) in [(true, 2), (false, 1)] {
        let fixture = Fixture::logging(wal);
        fixture.whole_row();
        fixture.whole_row();
        fixture.node.flush_index().unwrap();
        fixture.whole_row();
        fixture.document();
        fixture.delete(2);
        fixture.delete(0);
        let repository = fixture.directory.join("repository");
        let exported = fixture.node.export_snapshot_blocking(&repository).unwrap();
        let manifest = exported.manifest.unwrap();
        assert_eq!((manifest.document_rows, manifest.unsealed_rows), (2, 2));
        assert_eq!(manifest.live_rows, live, "log: {wal}");
    }
}

/// Without a log there is nothing to keep the rows in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_without_a_log_leaves_an_open_row_and_says_so() {
    // The shard holds a vector in a sealed row, in an unsealed one, or both.
    for (sealed, unsealed) in [(1, 0), (0, 1), (1, 1)] {
        let fixture = Fixture::logging(false);
        for _ in 0..sealed {
            fixture.whole_row();
            fixture.node.flush_index().unwrap();
        }
        for _ in 0..unsealed {
            fixture.whole_row();
        }
        fixture.document();
        let last = fixture.node.flush_before_exit().await;
        last.flushed.unwrap();
        assert_eq!(last.unsealed, 1 + unsealed);
        last.kept.unwrap_err();
        let (node, directory) = fixture.reopened();
        assert_eq!(physical_rows(&read_shard(&node.state)), sealed);
        let vector = crate::harness::unit_vectors(1, DIM, 3);
        append_row(&node, "after the start".to_string(), Some(vector));
        let last = node.flush_before_exit().await;
        assert_eq!((last.unsealed, last.kept), (0, Ok(())));
        drop(node);
        std::fs::remove_dir_all(&directory).unwrap();
    }
}

/// Documents may be all that such a shard was to hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_without_a_log_keeps_the_documents_of_a_shard_without_vectors() {
    let fixture = Fixture::logging(false);
    fixture.document();
    fixture.document();
    let last = fixture.node.flush_before_exit().await;
    assert_eq!((last.unsealed, last.kept), (0, Ok(())));
    let (node, directory) = fixture.reopened();
    assert_eq!(physical_rows(&read_shard(&node.state)), 2);
    drop(node);
    std::fs::remove_dir_all(&directory).unwrap();
}
