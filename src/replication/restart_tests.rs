//! A shard whose process ends in order while a document waits for its
//! vector, and starts again over the same files.

use super::keyed_request;
use super::live_fixture::{document, health, key, Shard};
use crate::compaction::segment_staging_hook::{install_at, Point};
use crate::node::{read_shard, write_shard, Bm25Shard, NodeConfig, NodeServiceImpl};
use crate::pb::{
    CommitReplacementsRequest, DeleteDocumentsRequest, DocLineage, FlushRequest,
    GetDocumentsRequest, Replacement,
};
use crate::wal;

pub(super) fn text(row: u64) -> String {
    format!("text of row {row}")
}

pub(super) fn unchanged(_: &mut NodeConfig) {}

impl Shard {
    /// The first of a row's two calls.
    pub(super) async fn open_row(&mut self, row: u64) {
        self.add_document(row, text(row)).await;
    }

    pub(super) async fn whole_row(&mut self, row: u64) {
        self.open_row(row).await;
        self.add_vector(row).await;
    }

    pub(super) async fn flush(&mut self) {
        self.client.flush(FlushRequest {}).await.unwrap();
    }

    pub(super) async fn delete(&mut self, rows: &[u64]) -> Result<u64, tonic::Status> {
        let request = DeleteDocumentsRequest {
            doc_ids: rows.to_vec(),
            expected_wal_generation: None,
        };
        let response = self.client.delete_documents(request).await?;
        Ok(response.into_inner().deleted)
    }

    /// End the process in order and start it again. Returns how many rows
    /// the log kept for the start.
    pub(super) async fn restart(&mut self) -> u64 {
        let kept = self.stop().await;
        self.start_again(unchanged).await;
        kept
    }

    /// Return once the shard serves every row that its log kept. Each write
    /// waits for that, so one that changes nothing does it.
    pub(super) async fn settle(&mut self) {
        assert_eq!(self.delete(&[]).await.unwrap(), 0);
    }

    /// Vectors, document slots, live rows and deleted rows.
    pub(super) async fn counts(&self) -> (u64, u64, u64, u64) {
        let health = health(self).await;
        (
            health.num_vectors,
            health.document_slots,
            health.live_docs,
            health.deleted_docs,
        )
    }

    /// The rows among `0..8` whose text the shard serves as it was sent.
    pub(super) async fn rows_read(&mut self) -> Vec<u64> {
        let request = GetDocumentsRequest {
            doc_ids: (0..8).collect(),
            ..Default::default()
        };
        let read = self.client.get_documents(request).await.unwrap();
        let mut rows = Vec::new();
        for document in read.into_inner().documents {
            assert_eq!(document.text, text(document.doc_id));
            rows.push(document.doc_id);
        }
        rows
    }

    /// Where the note is that a stop leaves beside the log.
    fn note(&self) -> std::path::PathBuf {
        let (_, generation) = wal::latest_gen(&wal::wal_dir(&self.index_path))
            .unwrap()
            .unwrap();
        generation.join("kept-rows.toml")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_finds_its_vector_after_a_restart() {
    for (sealed, beside) in [(0, 0), (1, 0), (0, 2), (2, 1)] {
        let mut shard = Shard::start(&format!("restart-{sealed}-{beside}")).await;
        for row in 0..sealed {
            shard.whole_row(row).await;
            shard.flush().await;
        }
        let open = sealed + beside;
        for row in sealed..open {
            shard.whole_row(row).await;
        }
        shard.open_row(open).await;
        assert_eq!(shard.restart().await, beside + 1);
        shard.add_vector(open).await;
        assert_eq!(shard.counts().await, (open + 1, open + 1, open + 1, 0));

        shard.whole_row(open + 1).await;
        assert_eq!(shard.restart().await, 0, "every row is sealed");
        let rows: Vec<u64> = (0..open + 2).collect();
        assert_eq!(shard.counts().await, (open + 2, open + 2, open + 2, 0));
        assert_eq!(shard.rows_read().await, rows);
        for row in rows {
            assert_eq!(shard.slot_of_vector(row).await, Some(row));
        }
    }
}

/// The vector takes any number of restarts to come, also when the shard
/// takes other writes between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_waits_through_several_restarts() {
    let mut shard = Shard::start("restart-again").await;
    shard.open_row(0).await;
    assert_eq!(shard.restart().await, 1);
    assert_eq!(shard.restart().await, 1, "nothing was written in between");
    shard.settle().await;
    assert_eq!(shard.restart().await, 1, "the shard served it in between");
    shard.open_row(1).await;
    assert_eq!(shard.restart().await, 2);
    shard.add_vector(0).await;
    shard.add_vector(1).await;
    shard.flush().await;
    assert_eq!(shard.restart().await, 0);
    assert_eq!(shard.counts().await, (2, 2, 2, 0));
    assert_eq!(shard.slot_of_vector(1).await, Some(1));
}

/// A deleted row is not served again, not even until the rows are back. A
/// replaced one is, until the row that replaces it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deletes_and_replacements_beside_an_open_row_survive_a_restart() {
    let mut shard = Shard::start("restart-delete").await;
    shard.whole_row(0).await;
    shard.whole_row(1).await;
    shard.flush().await;
    shard.whole_row(2).await;
    shard.whole_row(3).await;
    shard.open_row(4).await;
    assert_eq!(shard.delete(&[0, 3]).await.unwrap(), 2);
    let replacement = Replacement {
        old_doc_id: 1,
        new_doc_id: 2,
    };
    let request = CommitReplacementsRequest {
        replacements: vec![replacement],
        expected_wal_generation: None,
    };
    shard.client.commit_replacements(request).await.unwrap();
    assert_eq!(shard.restart().await, 3);
    assert_eq!(shard.rows_read().await, [1]);
    assert_eq!(shard.counts().await, (4, 5, 2, 3));
    shard.settle().await;
    assert_eq!(shard.rows_read().await, [2, 4]);
    assert_eq!(shard.counts().await, (4, 5, 2, 3));
    shard.add_vector(4).await;
    assert_eq!(shard.restart().await, 0);
    assert_eq!(shard.rows_read().await, [2, 4]);
    assert_eq!(shard.counts().await, (5, 5, 2, 3));
}

/// Rows that were deleted or replaced before the stop are among the ones that
/// come back, and no search finds them on the way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_row_is_not_served_while_the_others_come_back() {
    let mut shard = Shard::start("restart-delete-between").await;
    shard.whole_row(0).await;
    shard.flush().await;
    for row in 1..4 {
        shard.whole_row(row).await;
    }
    shard.open_row(4).await;
    assert_eq!(shard.delete(&[1]).await.unwrap(), 1);
    let request = CommitReplacementsRequest {
        replacements: vec![Replacement {
            old_doc_id: 2,
            new_doc_id: 3,
        }],
        expected_wal_generation: None,
    };
    shard.client.commit_replacements(request).await.unwrap();
    assert_eq!(shard.counts().await, (4, 5, 3, 2));
    assert_eq!(shard.restart().await, 4);
    assert_eq!(shard.counts().await, (4, 5, 3, 2));
    let (_, exported) = shard.export("between").await;
    assert_eq!((exported.live_rows, exported.unsealed_rows), (1, 4));
    let half_back = |_: &NodeServiceImpl| Err("away".into());
    install_at(Point::DocumentsBack, shard.index_path.clone(), half_back);
    shard.delete(&[]).await.unwrap_err();
    assert_eq!(shard.rows_read().await, [0, 3, 4]);
    shard.settle().await;
    assert_eq!(shard.rows_read().await, [0, 3, 4]);
    assert_eq!(shard.counts().await, (4, 5, 3, 2));
    shard.add_vector(4).await;
    assert_eq!(shard.restart().await, 0);
    assert_eq!(shard.rows_read().await, [0, 3, 4]);
    assert_eq!(shard.counts().await, (5, 5, 3, 2));
}

/// A chunk that came under a routing key is in the shard of its parent. A
/// start that forgot the key would take that from every later answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_chunk_that_comes_back_still_has_its_routing_key() {
    for keyed in [true, false] {
        let mut shard = Shard::start(&format!("restart-key-{keyed}")).await;
        let mut chunk = document(text(0));
        chunk.lineage = Some(DocLineage {
            parent_id: 7,
            ..Default::default()
        });
        let chunk = match keyed {
            true => keyed_request(chunk, &key(0)).unwrap(),
            false => tonic::Request::new(tokio_stream::iter([chunk])),
        };
        let added = shard.client.add_documents(chunk).await.unwrap();
        let named = added.into_inner().first_row.unwrap();
        shard.waiting.insert(0, named);
        assert_eq!(shard.restart().await, 1);
        shard.add_vector(0).await;
        for sealed in [false, true] {
            if sealed {
                shard.flush().await;
            }
            let guard = read_shard(&shard.node.state);
            let Some(Bm25Shard::Segmented(rows)) = guard.bm25.as_ref() else {
                panic!("a segmented shard");
            };
            assert_eq!(rows.parents_colocated(), keyed, "sealed: {sealed}");
        }
    }
}

/// Vectors can come without documents. The next document opens the row
/// behind them, before a restart and after it, also on a shard that seals
/// after fewer rows since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_without_a_document_keep_their_place_in_a_restart() {
    let mut shard = Shard::start("restart-gap").await;
    shard.add_vector(0).await;
    shard.add_vector(1).await;
    shard.open_row(2).await;
    assert_eq!(shard.stop().await, 3);
    shard
        .start_again(|config: &mut NodeConfig| config.seal_tail_docs = 1)
        .await;
    shard.settle().await;
    assert_eq!(shard.counts().await, (2, 3, 3, 0));
    shard.add_vector(2).await;
    assert_eq!(shard.rows_read().await, [2]);
    for row in 0..3 {
        assert_eq!(shard.slot_of_vector(row).await, Some(row));
    }
}

/// The configuration of the vectors reaches the disk with the first sealed
/// one, and a mapping with the first sealed row. This shard has neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_without_a_sealed_row_keeps_its_configuration_in_a_restart() {
    let mut shard = Shard::calibrated("restart-calibration", 3.0).await;
    let binding = crate::postings::StoredBinding {
        plan_fingerprint: "a".repeat(64),
        body_path: "body".into(),
        ..Default::default()
    };
    NodeServiceImpl::apply_binding_locked(&mut write_shard(&shard.node.state), binding.clone())
        .unwrap();
    shard.whole_row(0).await;
    shard.open_row(1).await;
    let scoring = health(&shard).await.scoring_fingerprint;
    assert_eq!(shard.restart().await, 2);
    shard.settle().await;
    assert_eq!(health(&shard).await.scoring_fingerprint, scoring);
    let held = write_shard(&shard.node.state).mapped_binding.clone();
    assert_eq!(held, Some(binding));
    shard.add_vector(1).await;
    assert_eq!(shard.counts().await, (2, 2, 2, 0));
}

/// The first vector of a shard without a calibration settles how the others
/// are stored. The rows that come back were stored that way, whatever the node
/// is started with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_keeps_the_configuration_of_its_first_vector_in_a_restart() {
    let mut shard = Shard::without_vectors("restart-first-vector").await;
    shard.whole_row(0).await;
    shard.open_row(1).await;
    let scoring = health(&shard).await.scoring_fingerprint;
    assert_eq!(shard.stop().await, 2);
    shard.start_again(|config| config.bit_width = 2).await;
    shard.settle().await;
    assert_eq!(health(&shard).await.scoring_fingerprint, scoring);
    shard.add_vector(1).await;
    assert_eq!(shard.restart().await, 0, "every row is sealed");
    assert_eq!(shard.counts().await, (2, 2, 2, 0));
}

/// What an orderly stop kept is safe from a later crash. What came after
/// the start is as in any crash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_the_start_keeps_the_rows_of_the_stop() {
    let mut shard = Shard::start("restart-crash").await;
    shard.whole_row(0).await;
    shard.flush().await;
    shard.whole_row(1).await;
    shard.open_row(2).await;
    assert_eq!(shard.restart().await, 2);
    shard.crash();
    shard.start_again(unchanged).await;
    shard.settle().await;
    assert_eq!(shard.counts().await, (2, 3, 3, 0));
    shard.add_vector(2).await;
    shard.whole_row(3).await;
    shard.crash();
    shard.start_again(unchanged).await;
    shard.settle().await;
    assert_eq!(shard.counts().await, (2, 3, 3, 0));
    shard.add_vector(2).await;
    shard.whole_row(3).await;
    shard.flush().await;
    shard.crash();
    shard.start_again(unchanged).await;
    assert_eq!(shard.counts().await, (4, 4, 4, 0));
    assert_eq!(shard.rows_read().await, [0, 1, 2, 3]);
}

/// A build that does not know the note cuts the log at the last sealed row
/// and writes on from there. The note does not describe that log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_note_of_a_stop_does_not_fit_a_log_that_was_cut_since() {
    let mut shard = Shard::start("restart-older").await;
    shard.whole_row(0).await;
    shard.flush().await;
    shard.open_row(1).await;
    assert_eq!(shard.stop().await, 1);
    let (note, away) = (shard.note(), shard.index_path.with_extension("away"));
    std::fs::rename(&note, &away).unwrap();
    shard.start_again(unchanged).await;
    shard.settle().await;
    assert_eq!(shard.counts().await, (1, 1, 1, 0));
    shard.add_document(5, text(5)).await;
    shard.add_vector(5).await;
    shard.crash();
    std::fs::rename(&away, &note).unwrap();
    shard.start_again(unchanged).await;
    shard.settle().await;
    assert_eq!(shard.counts().await, (1, 1, 1, 0));
    shard.whole_row(1).await;
    assert_eq!(shard.restart().await, 0);
    assert!(!note.exists(), "nothing is left for it to say");
    assert_eq!(shard.rows_read().await, [0, 1]);
}
