//! A vector's source span survives the paths that move rows: flush into
//! segments, a reopen, a crash after a seal, a compaction, a reshard
//! split, a placement split built from the logs, and the live reshard
//! tail. Each
//! row's text names its row, so a span is checked against the row it was
//! sent for however the path renumbers rows. A batch whose spans do not fit
//! its rows' texts fails before anything changes.

mod common;

use pipestream_search::harness::TEST_MODEL;
use std::path::{Path, PathBuf};

use common::{fit_calibration, unit_vectors, BIT_WIDTH, DIM};
use pipestream_search::analyzer;
use pipestream_search::harness::mock_analysis;
use pipestream_search::node::{segments_root, NodeConfig};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddDocumentsRequest, AddVectorsRequest, AnalysisSpec, CompactShardRequest, DocLineage,
    FlushRequest, HealthRequest, IntegerValue, OffsetSpan,
};
use pipestream_search::postings::{AnalyzedDoc, Bm25Index};
use pipestream_search::reshard;
use pipestream_search::segments::OpenedSegmentSet;
use tonic::transport::Channel;

#[path = "common/dir.rs"]
mod dir;
use dir::tempdir;

#[path = "vector_span_paths/moves.rs"]
mod moves;

const ROWS: usize = 120;
const WORDS: [&str; 4] = ["gamma", "épsilon", "delta", "zeta"];

/// Row `i`'s text: `alpha <word> row<i>`; its span covers `<word>`.
fn text(i: usize) -> String {
    format!("alpha {} row{i}", WORDS[i % WORDS.len()])
}

fn span(i: usize) -> OffsetSpan {
    OffsetSpan {
        start: 6,
        end: 6 + WORDS[i % WORDS.len()].len() as u32,
    }
}

/// Row `i`'s lineage: four chunks to a parent.
fn lineage(i: usize) -> DocLineage {
    DocLineage {
        parent_id: parent_of(i),
        group_id: 3,
        span_start: 0,
        span_end: text(i).len() as u32,
    }
}

fn parent_of(i: usize) -> u64 {
    1_000 + (i / 4) as u64
}

/// The row a stored text names.
fn row_of(text: &str) -> usize {
    text.rsplit("row").next().unwrap().parse().unwrap()
}

fn config(index_path: &Path, analysis: &str) -> NodeConfig {
    NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        index_path: Some(index_path.to_path_buf()),
        analysis_addr: Some(analysis.to_string()),
        wal: true,
        wal_buckets: 8,
        integer_fields: vec!["num".into(), "placement".into()],
        ..Default::default()
    }
}

type Server = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

struct Fixture {
    dir: dir::TestDir,
    index_path: PathBuf,
    analysis: String,
    calibration: (Vec<f32>, Vec<f32>),
    corpus: Vec<f32>,
}

impl Fixture {
    async fn new(name: &str) -> Self {
        let dir = tempdir(name);
        let corpus = unit_vectors(ROWS, DIM, 0x5A_A115);
        let calibration = fit_calibration(DIM, BIT_WIDTH, &corpus);
        let (analysis, server) = mock_analysis::start_mock_analysis().await;
        std::mem::forget(server);
        let index_path = dir.join("shard.tv");
        Self {
            dir,
            index_path,
            analysis,
            calibration,
            corpus,
        }
    }

    async fn start(&self) -> (Server, NodeServiceClient<Channel>) {
        let (handle, _, client) = self.serve().await;
        (handle, client)
    }

    /// [`Self::start`], with the node's address.
    async fn serve(&self) -> (Server, String, NodeServiceClient<Channel>) {
        let (addr, handle) =
            common::start_empty_node(config(&self.index_path, &self.analysis)).await;
        let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
        let (shift, scale) = &self.calibration;
        client
            .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
                DIM, BIT_WIDTH, shift, scale,
            ))
            .await
            .unwrap();
        (handle, addr, client)
    }

    fn vectors(&self, rows: std::ops::Range<usize>) -> Vec<f32> {
        self.corpus[rows.start * DIM..rows.end * DIM].to_vec()
    }
}

async fn add_documents(client: &mut NodeServiceClient<Channel>, rows: std::ops::Range<usize>) {
    let docs: Vec<AddDocumentsRequest> = rows
        .clone()
        .map(|i| AddDocumentsRequest {
            text: text(i),
            integers: vec![IntegerValue {
                field: "num".into(),
                value: i as i64,
            }],
            lineage: Some(lineage(i)),
            ..Default::default()
        })
        .collect();
    let added = client
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(added.added as usize, rows.len());
}

async fn add_vectors(
    client: &mut NodeServiceClient<Channel>,
    vectors: Vec<f32>,
    spans: Vec<OffsetSpan>,
) -> Result<u64, tonic::Status> {
    client
        .add_vectors(tokio_stream::iter([AddVectorsRequest {
            materialized_rows: Vec::new(),
            vectors,
            dim: DIM as u32,
            source_spans: spans,
            embedding_model: TEST_MODEL.into(),
        }]))
        .await
        .map(|r| r.into_inner().added)
}

/// Ingest every row: documents, then vectors with their spans.
async fn ingest(fixture: &Fixture, client: &mut NodeServiceClient<Channel>) {
    add_documents(client, 0..ROWS).await;
    let spans = (0..ROWS).map(span).collect();
    let added = add_vectors(client, fixture.vectors(0..ROWS), spans)
        .await
        .unwrap();
    assert_eq!(added as usize, ROWS);
}

/// Check every row of the segment set at `root`: a row with text has the
/// span its text names, the lineage of that row, and a place in the
/// segment's rows for that parent; each segment's parent rows list
/// only such rows. Returns how many rows were checked.
fn check_spans(root: &Path) -> usize {
    let set = OpenedSegmentSet::open(root).unwrap();
    let mut checked = 0;
    for i in 0..set.len() {
        let reader = set.bm25(i);
        let mut listed = 0;
        for parent in parent_of(0)..=parent_of(ROWS - 1) {
            for &row in reader.parent_rows(parent) {
                let stored = Bm25Index::text(reader, row).expect("a parent row has text");
                assert_eq!(parent_of(row_of(&stored)), parent, "segment {i} row {row}");
                listed += 1;
            }
        }
        let mut with_text = 0;
        for row in 0..reader.next_doc_id() {
            let Some(stored) = Bm25Index::text(reader, row) else {
                continue;
            };
            with_text += 1;
            let source = row_of(&stored);
            let held = Bm25Index::lineage(reader, row).expect("lineage");
            assert_eq!(
                (held.parent_id, held.group_id, held.span_end as usize),
                (parent_of(source), 3, stored.len()),
                "segment {i} row {row}"
            );
            assert!(reader.parent_rows(parent_of(source)).contains(&row));
            let expected = span(source);
            assert_eq!(
                reader.vector_span("vector", row),
                Some((expected.start, expected.end)),
                "segment {i} row {row} ({stored:?})"
            );
            let (start, end) = (expected.start as usize, expected.end as usize);
            assert_eq!(&stored[start..end], WORDS[row_of(&stored) % WORDS.len()]);
            checked += 1;
        }
        assert_eq!(
            listed, with_text,
            "segment {i}: parent rows vs rows with text"
        );
    }
    checked
}

async fn flush(client: &mut NodeServiceClient<Channel>) {
    client.flush(FlushRequest {}).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_reach_the_flushed_segments() {
    let fixture = Fixture::new("span-flush").await;
    let (_server, mut client) = fixture.start().await;
    ingest(&fixture, &mut client).await;
    flush(&mut client).await;
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopened_shard_keeps_its_spans_and_takes_more() {
    let fixture = Fixture::new("span-reopen").await;
    let (server, mut client) = fixture.start().await;
    let half = ROWS / 2;
    add_documents(&mut client, 0..half).await;
    let spans = (0..half).map(span).collect();
    add_vectors(&mut client, fixture.vectors(0..half), spans)
        .await
        .unwrap();
    flush(&mut client).await;
    drop(client);
    server.abort();
    let _ = server.await;
    let (addr, handle) =
        common::start_opened_node(config(&fixture.index_path, &fixture.analysis)).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    add_documents(&mut client, half..ROWS).await;
    let spans = (half..ROWS).map(span).collect();
    add_vectors(&mut client, fixture.vectors(half..ROWS), spans)
        .await
        .unwrap();
    flush(&mut client).await;
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), ROWS);
    handle.abort();
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_survive_a_compaction() {
    let fixture = Fixture::new("span-compact").await;
    let (_server, mut client) = fixture.start().await;
    ingest(&fixture, &mut client).await;
    flush(&mut client).await;
    let compacted = client
        .compact_shard(CompactShardRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(compacted.rows_after as usize, ROWS);
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_survive_a_partitioned_compaction_from_segments() {
    let fixture = Fixture::new("span-partition").await;
    let (_server, mut client) = fixture.start().await;
    ingest(&fixture, &mut client).await;
    flush(&mut client).await;
    let compacted = client
        .compact_shard(CompactShardRequest {
            partition_column: "num".into(),
            tail_bound: 32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(compacted.layout, "segments");
    assert_eq!(compacted.rows_after as usize, ROWS);
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_survive_a_reshard_split() {
    let fixture = Fixture::new("span-split").await;
    let (_server, mut client) = fixture.start().await;
    ingest(&fixture, &mut client).await;
    flush(&mut client).await;
    let out = fixture.dir.join("split");
    let generation =
        reshard::resolve_gen(&pipestream_search::wal::wal_dir(&fixture.index_path)).unwrap();
    let request = reshard::SplitRequest::new(std::slice::from_ref(&generation), 2, &out)
        .slot_stride(25_000_000);
    let output =
        reshard::split_logs_with(&request, &mut replay_analyzer(&fixture.analysis)).unwrap();
    let checked: usize = output
        .children
        .iter()
        .map(|child| check_spans(&segments_root(&child.vector_path)))
        .sum();
    assert_eq!(checked, ROWS);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_whose_spans_do_not_fit_is_refused_whole() {
    let fixture = Fixture::new("span-refuse").await;
    let (_server, mut client) = fixture.start().await;
    add_documents(&mut client, 0..4).await;
    let vectors = fixture.vectors(0..4);
    let good: Vec<OffsetSpan> = (0..4).map(span).collect();
    let mut past_end = good.clone();
    past_end[2].end = text(2).len() as u32 + 1;
    let mut inside_char = good.clone();
    inside_char[1] = OffsetSpan { start: 6, end: 7 }; // inside the two-byte é
    let mut empty = good.clone();
    empty[3] = OffsetSpan { start: 6, end: 6 };
    for (spans, needle) in [
        (good[..3].to_vec(), "4 vectors but 3 source spans"),
        (past_end, "row 2 is not a non-empty character range"),
        (inside_char, "row 1 is not a non-empty character range"),
        (empty, "row 3 is not a non-empty character range"),
    ] {
        let status = add_vectors(&mut client, vectors.clone(), spans)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().contains(needle), "{}", status.message());
    }
    // Nothing above changed the shard: the good batch lands at row 0.
    assert_eq!(add_vectors(&mut client, vectors, good).await.unwrap(), 4);
    flush(&mut client).await;
    assert_eq!(check_spans(&segments_root(&fixture.index_path)), 4);
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

/// Vectors with spans for rows that sealed without vectors. After a
/// restart the vector index is empty, so the batch lands on the sealed
/// document rows, which cannot take a span: the batch is refused before
/// any vector is stored or logged, and the next restart finds the same
/// shard. (Before the restart the index counts the sealed rows, so the
/// batch lands past the documents and is refused for having no text.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_for_sealed_rows_are_refused_before_anything_changes() {
    let fixture = Fixture::new("span-sealed").await;
    let (server, mut client) = fixture.start().await;
    add_documents(&mut client, 0..4).await;
    flush(&mut client).await;
    let state = |health: pipestream_search::pb::HealthResponse| {
        (
            health.num_vectors,
            health.exact_vector_rows,
            health.wal_high_watermark,
            health.document_slots,
        )
    };
    let mut server = Some(server);
    let mut after_refusal = None;
    for (round, needle) in [
        "(shard row 4)",
        "row 0 is already sealed",
        "row 0 is already sealed",
    ]
    .into_iter()
    .enumerate()
    {
        if round > 0 {
            drop(client);
            let running = server.take().expect("a node is running");
            running.abort();
            let _ = running.await;
            let (addr, handle) =
                common::start_opened_node(config(&fixture.index_path, &fixture.analysis)).await;
            server = Some(handle);
            client = NodeServiceClient::connect(addr).await.unwrap();
        }
        let before = state(client.health(HealthRequest {}).await.unwrap().into_inner());
        if round == 2 {
            assert_eq!(
                Some(before),
                after_refusal,
                "the restart finds the same shard"
            );
        }
        let spans = (0..4).map(span).collect();
        let status = add_vectors(&mut client, fixture.vectors(0..4), spans)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains(needle), "{}", status.message());
        let after = state(client.health(HealthRequest {}).await.unwrap().into_inner());
        assert_eq!(after, before, "round {round}: nothing was stored or logged");
        after_refusal = Some(after);
    }
    server.expect("a node is running").abort();
    std::fs::remove_dir_all(&*fixture.dir).ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_only_shard_refuses_spans() {
    let dir = tempdir("span-vector-only");
    let corpus = unit_vectors(2, DIM, 7);
    let (shift, scale) = fit_calibration(DIM, BIT_WIDTH, &corpus);
    let (addr, handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, BIT_WIDTH, &shift, &scale,
        ))
        .await
        .unwrap();
    let status = add_vectors(&mut client, corpus, vec![span(0), span(1)])
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status.message().contains("stores no documents"),
        "{}",
        status.message()
    );
    handle.abort();
    std::fs::remove_dir_all(&*dir).ok();
}

/// The reshard replay analyzer: the same mock sidecar the node used.
#[allow(clippy::type_complexity)]
fn replay_analyzer(
    analysis_addr: &str,
) -> impl FnMut(
    &[(
        &str,
        Option<&AnalysisSpec>,
        pipestream_search::analyzer::SessionLayers,
    )],
) -> Result<Vec<AnalyzedDoc>, String>
       + '_ {
    let handle = tokio::runtime::Handle::current();
    move |docs| {
        tokio::task::block_in_place(|| {
            handle.block_on(async {
                let mut out = Vec::with_capacity(docs.len());
                for (text, spec, layers) in docs {
                    let analyzed = if *layers != Default::default() {
                        analyzer::analyze_batch(analysis_addr, &[(*text, *spec, *layers)])
                            .await
                            .map(|mut batch| batch.remove(0))
                    } else {
                        analyzer::analyze_document(analysis_addr, text, *spec).await
                    };
                    out.push(analyzed.map_err(|e| e.to_string())?);
                }
                Ok(out)
            })
        })
    }
}
