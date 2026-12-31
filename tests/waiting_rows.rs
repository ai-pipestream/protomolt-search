//! A row comes in two calls, its document and then its vector, and a client can end
//! between them. What another client saves afterwards never gets mixed up with it.

#[path = "common/dir.rs"]
mod dir;

use std::path::Path;
use std::sync::Arc;

use dir::tempdir;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, stated_embedding, unit_vectors, TEST_MODEL,
};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::*;
use tonic::{Code, Request, Status};

const DIM: usize = 16;
const OFFSET: u64 = 1_000;

fn vector(row: u64) -> Vec<f32> {
    unit_vectors(1, DIM, 0xD0C + row)
}

struct Shard {
    config: NodeConfig,
    node: Arc<NodeServiceImpl>,
    link: NodeLink,
}

impl Shard {
    fn config(dir: &Path, wal: bool) -> NodeConfig {
        NodeConfig {
            index_path: Some(dir.join("shard.tv")),
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            slot_offset: OFFSET,
            wal,
            ..stated_embedding(TEST_MODEL, DIM)
        }
    }

    async fn new(dir: &Path, wal: bool) -> Self {
        let mut shard = Self::open(Self::config(dir, wal));
        let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(64, DIM, 3));
        let backend = embedded_backend_request(DIM, 4, &shift, &scale);
        shard.link.configure_vector_backend(backend).await.unwrap();
        shard
    }

    fn open(config: NodeConfig) -> Self {
        let node = Arc::new(NodeServiceImpl::open(config.clone(), None).unwrap());
        let link = NodeLink::local(Arc::clone(&node));
        Self { config, node, link }
    }

    /// The shard after an orderly stop, or after a crash.
    async fn restarted(self, orderly: bool) -> Self {
        if orderly {
            let last = self.node.flush_before_exit().await;
            assert_eq!(last.kept, Ok(()));
        }
        let Self { config, node, link } = self;
        drop((node, link));
        Self::open(config)
    }

    async fn documents(
        &mut self,
        rows: std::ops::Range<u64>,
        own: Option<RowRef>,
    ) -> Result<AddDocumentsResponse, Status> {
        let mut own = own;
        let documents = rows.map(move |row| AddDocumentsRequest {
            text: format!("text {row}"),
            analysis: Some(body_spec()),
            open_from: own.take(),
            ..Default::default()
        });
        let documents: Vec<_> = documents.collect();
        let added = self
            .link
            .add_documents(tokio_stream::iter(documents))
            .await?;
        Ok(added.into_inner())
    }

    /// One message for each vector.
    async fn vectors(
        &mut self,
        rows: std::ops::Range<u64>,
        named: Option<RowRef>,
    ) -> Result<AddVectorsResponse, Status> {
        let mut named = named;
        let vectors = rows.map(move |row| {
            AddVectorsRequest::vectors_only(vector(row), DIM as u32, TEST_MODEL)
                .beside(named.take())
        });
        let vectors: Vec<_> = vectors.collect();
        let added = self.link.add_vectors(tokio_stream::iter(vectors)).await?;
        Ok(added.into_inner())
    }

    async fn save(&mut self, rows: std::ops::Range<u64>) -> Result<(), Status> {
        let added = self.documents(rows.clone(), None).await?;
        self.vectors(rows, added.first_row).await.map(drop)
    }

    async fn compact(&self, request: CompactShardRequest) {
        let node = Arc::clone(&self.node);
        let compacted = tokio::task::spawn_blocking(move || node.compact_shard(&request));
        compacted.await.unwrap().unwrap();
    }

    async fn delete(&mut self, doc_ids: &[u64]) {
        let request = DeleteDocumentsRequest {
            doc_ids: doc_ids.to_vec(),
            ..Default::default()
        };
        self.link.delete_documents(request).await.unwrap();
    }

    async fn flush(&mut self) -> Result<FlushResponse, Status> {
        Ok(self.link.flush(FlushRequest {}).await?.into_inner())
    }

    async fn health(&mut self) -> HealthResponse {
        let health = self.link.health(HealthRequest {}).await;
        health.unwrap().into_inner()
    }

    async fn slots(&mut self) -> (u64, u64) {
        let health = self.health().await;
        (health.document_slots, health.num_vectors)
    }

    /// Each document has the vector that was made for it: a search for that vector
    /// finds its text first.
    async fn assert_paired(&mut self, rows: &[u64]) {
        for row in rows {
            let hit = self.nearest(*row).await;
            let texts = GetDocumentsRequest {
                doc_ids: vec![hit],
                ..Default::default()
            };
            let found = self.link.get_documents(texts).await.unwrap().into_inner();
            assert_eq!(found.documents[0].text, format!("text {row}"));
        }
    }

    async fn nearest(&mut self, row: u64) -> u64 {
        let request = SearchRequest {
            k: 1,
            vector: vector(row),
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            ..Default::default()
        };
        let name = "in-process://shard";
        let over =
            CoordinatorServiceImpl::new(vec![name.into()]).with_link(name, self.link.clone());
        let answer = over.search(Request::new(request)).await.unwrap();
        answer.into_inner().hits[0].vector_id
    }
}

fn assert_refused(refused: Status, code: Code, says: &[&str]) {
    assert_eq!(refused.code(), code, "{refused}");
    for part in says {
        assert!(refused.message().contains(part), "{part:?} in {refused}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_waits_for_the_vectors_of_another_one() {
    let dir = tempdir("waits");
    let mut shard = Shard::new(&dir, true).await;
    shard.save(0..3).await.unwrap();
    let first = shard.documents(3..5, None).await.unwrap();
    // Another client comes in between, and stores nothing.
    let refused = shard.save(5..7).await.unwrap_err();
    let rows = format!("rows {} to {}", OFFSET + 3, OFFSET + 4);
    assert_refused(refused, Code::Unavailable, &[&rows, "waits_for_vector"]);
    assert_eq!(shard.slots().await, (5, 3));
    // So does one that has vectors and does not say whose they are.
    let refused = shard.vectors(5..7, None).await.unwrap_err();
    assert_refused(refused, Code::FailedPrecondition, &[&rows, "first_row"]);
    assert_eq!(shard.slots().await, (5, 3));

    let added = shard.vectors(3..5, first.first_row).await.unwrap();
    assert_eq!((added.first_id, added.added), (OFFSET + 3, 2));
    shard.save(5..7).await.unwrap();
    shard.flush().await.unwrap();
    assert_eq!(shard.slots().await, (7, 7));
    shard.assert_paired(&[0, 3, 4, 5, 6]).await;
}

/// The first rows of a shard. Until one vector is there, nobody knows that any come,
/// so documents get in.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_vectors_of_a_shard_name_their_rows_too() {
    for wal in [true, false] {
        let dir = tempdir(&format!("first-{wal}"));
        let mut shard = Shard::new(&dir, wal).await;
        let first = shard.documents(0..2, None).await.unwrap();
        let second = shard.documents(2..4, None).await.unwrap();
        let refused = shard.vectors(2..4, second.first_row.clone()).await;
        let says = format!("belong to the rows from {} on", OFFSET + 2);
        assert_refused(
            refused.unwrap_err(),
            Code::Unavailable,
            &[&says, "send it again"],
        );
        assert_eq!(shard.slots().await, (4, 0));
        shard.vectors(0..2, first.first_row).await.unwrap();
        shard.vectors(2..4, second.first_row).await.unwrap();
        shard.flush().await.unwrap();
        shard.assert_paired(&[0, 1, 2, 3]).await;
    }
}

/// A flush does not decide for a client that is gone, and anybody can bring what it
/// left out.
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_a_client_left_can_be_completed_by_another_one() {
    for wal in [true, false] {
        let dir = tempdir(&format!("left-{wal}"));
        let mut shard = Shard::new(&dir, wal).await;
        shard.save(0..3).await.unwrap();
        shard.flush().await.unwrap();
        assert_eq!(shard.health().await.waits_for_vector, None);
        shard.documents(3..5, None).await.unwrap();
        let refused = shard.flush().await.unwrap_err();
        assert_refused(
            refused,
            Code::FailedPrecondition,
            &["2 documents and 0 vectors"],
        );

        let left = shard.health().await.waits_for_vector;
        assert_eq!(left.as_ref().map(|row| row.id), Some(OFFSET + 3));
        shard.vectors(3..5, left).await.unwrap();
        shard.save(5..7).await.unwrap();
        assert_eq!(shard.flush().await.unwrap().num_vectors, 7);
        shard.assert_paired(&[2, 3, 4, 5, 6]).await;
    }
}

/// A loader sends some blocks of documents ahead of their vectors.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_goes_on_behind_its_own_documents() {
    let dir = tempdir("own");
    let mut shard = Shard::new(&dir, true).await;
    shard.save(0..1).await.unwrap();
    let first = shard.documents(1..3, None).await.unwrap().first_row;
    let second = shard.documents(3..5, first.clone()).await.unwrap();
    // A client whose rows are not the first that wait has to wait itself.
    let refused = shard.documents(5..6, second.first_row.clone()).await;
    assert_refused(
        refused.unwrap_err(),
        Code::Unavailable,
        &["send this one again"],
    );
    shard.vectors(1..3, first.clone()).await.unwrap();
    let again = shard.vectors(1..3, first).await.unwrap_err();
    assert_refused(
        again,
        Code::FailedPrecondition,
        &["Nothing of this call was stored"],
    );
    shard.vectors(3..5, second.first_row).await.unwrap();
    shard.assert_paired(&[0, 1, 2, 3, 4]).await;
}

/// The log keeps the open rows over an orderly stop, and their client goes on. A crash
/// takes them away, and the numbers go to the rows of others.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_holds_as_long_as_its_row_is_there() {
    for (wal, orderly) in [(true, true), (true, false), (false, false)] {
        let dir = tempdir(&format!("restart-{wal}-{orderly}"));
        let mut shard = Shard::new(&dir, wal).await;
        shard.save(0..3).await.unwrap();
        shard.flush().await.unwrap();
        let left = shard.documents(3..5, None).await.unwrap().first_row;
        let mut shard = shard.restarted(orderly).await;
        if orderly {
            shard.vectors(3..5, left).await.unwrap();
            shard.save(5..6).await.unwrap();
            shard.assert_paired(&[2, 3, 4, 5]).await;
            continue;
        }
        assert_eq!(shard.slots().await, (3, 3));
        // Right after the start, and once others have written.
        let refused = shard.vectors(3..5, left.clone()).await.unwrap_err();
        assert_refused(refused, Code::FailedPrecondition, &["does not have"]);
        assert_eq!(shard.slots().await, (3, 3));
        let other = shard.documents(5..7, None).await.unwrap();
        assert_eq!(other.first_id, left.as_ref().unwrap().id);
        let refused = shard.vectors(3..5, left).await.unwrap_err();
        assert_refused(refused, Code::FailedPrecondition, &["does not have"]);
        shard.vectors(5..7, other.first_row).await.unwrap();
        shard.assert_paired(&[0, 1, 2, 5, 6]).await;
    }
}

/// One call gives up what a client left. Its rows stay hidden, and neither a restart
/// nor a compaction brings them back.
#[tokio::test(flavor = "multi_thread")]
async fn deleting_the_rows_that_a_client_left_lets_the_shard_go_on() {
    for wal in [true, false] {
        let dir = tempdir(&format!("deleted-{wal}"));
        let mut shard = Shard::new(&dir, wal).await;
        shard.save(0..3).await.unwrap();
        let before = shard.health().await;
        assert_eq!(before.waits_since_unix_ms, None);
        let left = shard.documents(3..5, None).await.unwrap().first_row;
        let since = shard.health().await.waits_since_unix_ms.unwrap();
        // One of them is live, so its client can still come.
        shard.delete(&[OFFSET + 3]).await;
        let waits = shard.health().await;
        assert_eq!(waits.waits_since_unix_ms, Some(since));
        shard.save(5..6).await.unwrap_err();
        shard.delete(&[OFFSET + 4]).await;
        let health = shard.health().await;
        assert_eq!((health.document_slots, health.num_vectors), (5, 5));
        assert_eq!(health.waits_for_vector, None);
        let late = shard.vectors(3..5, left).await.unwrap_err();
        assert_refused(late, Code::FailedPrecondition, &["no document waits"]);

        shard.save(5..7).await.unwrap();
        shard.flush().await.unwrap();
        let mut shard = shard.restarted(false).await;
        let health = shard.health().await;
        assert_eq!((health.live_docs, health.deleted_docs), (5, 2));
        shard.assert_paired(&[0, 1, 2, 5, 6]).await;
        // Compacting this shard takes its log.
        if wal {
            shard.compact(CompactShardRequest::default()).await;
            let health = shard.health().await;
            assert_eq!((health.live_docs, health.deleted_docs), (5, 0));
            shard.assert_paired(&[0, 1, 2, 5, 6]).await;
        }
    }
}

/// Two clients write the first rows of a shard, and one of them is gone. Deleting its
/// documents alone brings no vector into a shard that may never hold any.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_vectors_get_past_documents_that_were_given_up() {
    let dir = tempdir("first-deleted");
    let mut shard = Shard::new(&dir, true).await;
    shard.documents(0..2, None).await.unwrap();
    let second = shard.documents(2..4, None).await.unwrap().first_row;
    shard.delete(&[OFFSET]).await;
    let early = shard.vectors(2..4, second.clone()).await.unwrap_err();
    assert_refused(early, Code::Unavailable, &["send it again"]);
    shard.delete(&[OFFSET + 1]).await;
    assert_eq!(shard.slots().await, (4, 0));
    let added = shard.vectors(2..4, second).await.unwrap();
    assert_eq!(added.first_id, OFFSET + 2);
    shard.flush().await.unwrap();
    assert_eq!(shard.slots().await, (4, 4));
    shard.assert_paired(&[2, 3]).await;
}

/// After a restart the shard no longer knows where the documents of the second client
/// begin, but that client does.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_rows_of_one_client_can_be_given_up_after_a_restart() {
    let dir = tempdir("first-restarted");
    let mut shard = Shard::new(&dir, true).await;
    shard.documents(0..2, None).await.unwrap();
    let second = shard.documents(2..4, None).await.unwrap().first_row;
    let mut shard = shard.restarted(true).await;
    shard.delete(&[OFFSET]).await;
    let early = shard.vectors(2..4, second.clone()).await.unwrap_err();
    assert_refused(early, Code::Unavailable, &["send it again"]);
    shard.delete(&[OFFSET + 1]).await;
    let added = shard.vectors(2..4, second).await.unwrap();
    assert_eq!(added.first_id, OFFSET + 2);
    assert_eq!(shard.slots().await, (4, 4));
    shard.assert_paired(&[2, 3]).await;
}

/// Each tier is cut out of the vector as it comes, so the one that the shard makes has to be
/// as wide as the widest.
#[tokio::test(flavor = "multi_thread")]
async fn rows_can_be_given_up_on_a_shard_that_keeps_several_widths() {
    let dir = tempdir("tiers-deleted");
    let mut shard = Shard::open(NodeConfig {
        matryoshka_prefix_dims: vec![8, DIM as u32],
        matryoshka_active_dim: Some(8),
        ..Shard::config(&dir, true)
    });
    shard.save(0..3).await.unwrap();
    shard.documents(3..5, None).await.unwrap();
    shard.delete(&[OFFSET + 3, OFFSET + 4]).await;
    assert_eq!(shard.slots().await, (5, 5));
    shard.save(5..7).await.unwrap();
    shard.flush().await.unwrap();
}

/// Nothing says how wide the vectors of the shard are before the first ones come. The
/// ones that it refuses do not decide it.
#[tokio::test(flavor = "multi_thread")]
async fn rows_can_be_given_up_before_the_width_of_the_vectors_is_known() {
    let dir = tempdir("first-width");
    let mut shard = Shard::open(Shard::config(&dir, true));
    shard.documents(0..2, None).await.unwrap();
    let second = shard.documents(2..4, None).await.unwrap().first_row;
    shard.delete(&[OFFSET, OFFSET + 1]).await;
    let bad = AddVectorsRequest::vectors_only(vec![0.5; DIM + 3], DIM as u32 + 8, TEST_MODEL);
    let bad = tokio_stream::iter([bad.beside(second.clone())]);
    let refused = shard.link.add_vectors(bad).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    assert_eq!(shard.slots().await, (4, 0));
    let added = shard.vectors(2..4, second).await.unwrap();
    assert_eq!(added.first_id, OFFSET + 2);
    shard.assert_paired(&[2, 3]).await;
}

/// Somebody deletes the documents while their vectors are on the way. The rest of the
/// stream still goes where it belongs.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_of_vectors_keeps_its_place_when_its_documents_are_deleted() {
    let dir = tempdir("deleted-meanwhile");
    let mut shard = Shard::new(&dir, true).await;
    shard.save(0..3).await.unwrap();
    let mut named = shard.documents(3..5, None).await.unwrap().first_row;
    let (vectors, stream) = tokio::sync::mpsc::channel(1);
    let mut link = shard.link.clone();
    let stream = tokio_stream::wrappers::ReceiverStream::new(stream);
    let call = tokio::spawn(async move { link.add_vectors(stream).await });
    let mut next = |row| {
        AddVectorsRequest::vectors_only(vector(row), DIM as u32, TEST_MODEL).beside(named.take())
    };
    vectors.send(next(3)).await.unwrap();
    while shard.slots().await != (5, 4) {
        tokio::task::yield_now().await;
    }
    shard.delete(&[OFFSET + 3, OFFSET + 4]).await;
    assert_eq!(shard.slots().await, (5, 4));
    vectors.send(next(4)).await.unwrap();
    drop(vectors);
    call.await.unwrap().unwrap();
    assert_eq!(shard.slots().await, (5, 5));
    shard.save(5..6).await.unwrap();
    shard.assert_paired(&[0, 1, 2, 5]).await;
}

/// The delete finds another stream on the shard, so the rows wait on, and nobody writes
/// after it. The next flush has to end their wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_ends_the_wait_of_rows_that_were_deleted_beside_a_stream() {
    let dir = tempdir("flush-ends-it");
    let mut shard = Shard::new(&dir, true).await;
    shard.save(0..3).await.unwrap();
    shard.documents(3..5, None).await.unwrap();
    let (vectors, stream) = tokio::sync::mpsc::channel::<AddVectorsRequest>(1);
    let mut link = shard.link.clone();
    let stream = tokio_stream::wrappers::ReceiverStream::new(stream);
    let call = tokio::spawn(async move { link.add_vectors(stream).await });
    while !shard.health().await.ingest_active {
        tokio::task::yield_now().await;
    }
    shard.delete(&[OFFSET + 3, OFFSET + 4]).await;
    drop(vectors);
    call.await.unwrap().unwrap();
    assert_eq!(shard.slots().await, (5, 3));
    shard.flush().await.unwrap();
    assert_eq!(shard.slots().await, (5, 5));
}

/// What earlier versions could leave: documents with the vectors that were made for the
/// next ones, and as many at the end without any. No confirmed row is lost by repairing it.
#[tokio::test(flavor = "multi_thread")]
async fn rows_with_the_vectors_of_other_documents_are_saved_anew() {
    let dir = tempdir("shifted");
    let mut shard = Shard::new(&dir, true).await;
    shard.save(0..3).await.unwrap();
    // The documents 3 to 6, with the vectors of 4 and 5 on the first two.
    let first = shard.documents(3..7, None).await.unwrap().first_row;
    shard.vectors(4..6, first).await.unwrap();
    shard.flush().await.unwrap_err();

    let left = shard.health().await.waits_for_vector;
    shard.vectors(5..7, left).await.unwrap();
    shard.flush().await.unwrap();
    shard.save(3..5).await.unwrap();
    let replacements = [(3, 7), (4, 8)].map(|(old, new)| Replacement {
        old_doc_id: OFFSET + old,
        new_doc_id: OFFSET + new,
    });
    let request = CommitReplacementsRequest {
        replacements: replacements.into(),
        ..Default::default()
    };
    shard.link.commit_replacements(request).await.unwrap();
    shard.flush().await.unwrap();
    let mut shard = shard.restarted(false).await;
    let health = shard.health().await;
    assert_eq!((health.live_docs, health.deleted_docs), (7, 2));
    shard.assert_paired(&[0, 1, 2, 3, 4, 5, 6]).await;
}
