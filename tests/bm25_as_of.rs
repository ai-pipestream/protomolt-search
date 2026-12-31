//! Text search scores the rows its statistics counted, whatever is written
//! between the two calls: rows added since stay out, rows deleted or
//! replaced since stay in, and every score, facet and candidate is the one
//! the shard gave before the writes. A version that ended is refused by
//! name, never answered from other rows.

#[path = "common/dir.rs"]
mod dir;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{embedded_backend_request, embedding, TEST_MODEL};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl, WhileOpen};
use pipestream_search::pb::node_service_server::NodeServiceServer;
use pipestream_search::pb::{
    bm25_query_stream_request, bm25_query_stream_response, AddDocumentsRequest, AddVectorsRequest,
    Bm25FieldLeg, Bm25Hit, Bm25QueryRequest, Bm25QueryResponse, Bm25QueryStreamRequest,
    CommitReplacementsRequest, CompactShardRequest, DeleteDocumentsRequest, FacetValue, FieldTerms,
    FlushRequest, Replacement, TermStatsRequest, TermStatsResponse,
};
use pipestream_search::stats_identity::is_stale_stats_epoch;
use tonic::codegen::{http, Service};

const DIM: usize = 8;
const OFFSET: u64 = 1000;
const TEXTS: [&str; 6] = [
    "rust search rust fast",
    "vector search rust",
    "search engines love rust",
    "vector vector vector",
    "rust",
    "nothing relevant here",
];

fn config(index_path: Option<std::path::PathBuf>) -> NodeConfig {
    NodeConfig {
        slot_offset: OFFSET,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        facet_fields: vec!["length".into()],
        wal: index_path.is_some(),
        index_path,
        ..Default::default()
    }
}

fn node(config: NodeConfig) -> Arc<NodeServiceImpl> {
    Arc::new(NodeServiceImpl::open(config, None).unwrap())
}

async fn add(node: &Arc<NodeServiceImpl>, texts: &[&str]) {
    let rows: Vec<_> = texts
        .iter()
        .map(|text| AddDocumentsRequest {
            text: (*text).into(),
            analysis: Some(body_spec()),
            facets: vec![FacetValue {
                field: "length".into(),
                value: text.split(' ').count().to_string(),
            }],
            ..Default::default()
        })
        .collect();
    NodeLink::local(node.clone())
        .add_documents(tokio_stream::iter(rows))
        .await
        .unwrap();
}

async fn delete(node: &Arc<NodeServiceImpl>, rows: &[u64]) {
    let request = DeleteDocumentsRequest {
        doc_ids: rows.iter().map(|row| OFFSET + row).collect(),
        ..Default::default()
    };
    let deleted = NodeLink::local(node.clone())
        .delete_documents(request)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(deleted.deleted as usize, rows.len());
}

async fn stats(node: &Arc<NodeServiceImpl>) -> TermStatsResponse {
    let terms = vec!["rust".to_string(), "search".into()];
    NodeLink::local(node.clone())
        .term_stats(TermStatsRequest {
            terms: terms.clone(),
            fields: vec![FieldTerms {
                field: "body".into(),
                terms,
            }],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
}

/// The flat query and the fused one, under `stats` and its rows.
fn queries(stats: &TermStatsResponse) -> [Bm25QueryRequest; 2] {
    let terms = vec!["rust".to_string(), "search".into()];
    let flat = Bm25QueryRequest {
        terms: terms.clone(),
        k: 10,
        global_doc_count: stats.doc_count,
        global_total_doc_length: stats.total_doc_length,
        global_doc_frequencies: stats.doc_frequencies.clone(),
        facet_fields: vec!["length".into()],
        expected_stats_epoch: stats.stats_epoch,
        expected_stats_incarnation: stats.stats_incarnation.clone(),
        as_of: stats.rows.clone(),
        ..Default::default()
    };
    let field = &stats.field_stats[0];
    let fused = Bm25QueryRequest {
        fields: vec![Bm25FieldLeg {
            field: "body".into(),
            terms,
            global_total_doc_length: field.total_doc_length,
            global_doc_frequencies: field.doc_frequencies.clone(),
            weight: 1.0,
            ..Default::default()
        }],
        terms: Vec::new(),
        global_doc_frequencies: Vec::new(),
        ..flat.clone()
    };
    [flat, fused]
}

async fn stream(
    node: &Arc<NodeServiceImpl>,
    query: Bm25QueryRequest,
) -> Result<(Vec<(u64, u32)>, Bm25QueryResponse), tonic::Status> {
    let start = Bm25QueryStreamRequest {
        payload: Some(bm25_query_stream_request::Payload::Start(query)),
    };
    let mut frames = NodeLink::local(node.clone())
        .bm25_query_stream(tokio_stream::iter([start]))
        .await?
        .into_inner();
    let mut candidates = Vec::new();
    while let Some(frame) = frames.message().await? {
        match frame.payload.expect("a frame has a payload") {
            bm25_query_stream_response::Payload::CandidateBatch(batch) => {
                // Each record is a u64 id and an f32 score, little-endian.
                candidates.extend(batch.candidates.as_chunks::<12>().0.iter().map(|row| {
                    let (id, score) = row.split_at(8);
                    (
                        u64::from_le_bytes(id.try_into().unwrap()),
                        u32::from_le_bytes(score.try_into().unwrap()),
                    )
                }));
            }
            bm25_query_stream_response::Payload::FloorUpdate(_) => {}
            bm25_query_stream_response::Payload::Completion(done) => {
                return Ok((candidates, done.response.expect("a finished scan")));
            }
        }
    }
    panic!("the stream ended without its completion");
}

/// Every answer of the shard to the queries of `stats`, without what a flush
/// may change: how the rows are stored, and the order facet values are in.
async fn answers(node: &Arc<NodeServiceImpl>, stats: &TermStatsResponse) -> Vec<Bm25QueryResponse> {
    let mut out = Vec::new();
    for query in queries(stats) {
        let mut link = NodeLink::local(node.clone());
        let unary = link.bm25_query(query.clone()).await;
        out.push(unary.unwrap().into_inner());
        let (candidates, response) = stream(node, query).await.unwrap();
        for hit in &response.hits {
            let sent = (hit.doc_id, hit.score.to_bits());
            assert!(candidates.contains(&sent), "{sent:?} was never streamed");
        }
        assert_eq!(candidates.len(), response.hits.len());
        out.push(response);
    }
    for response in &mut out {
        response.segments_total = 0;
        for facet in &mut response.facets {
            facet.counts.sort_by(|a, b| a.value.cmp(&b.value));
        }
    }
    out
}

fn ids(response: &Bm25QueryResponse) -> Vec<u64> {
    let mut ids: Vec<u64> = response.hits.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_scores_the_rows_its_statistics_counted() {
    let dir = dir::tempdir("rows");
    let node = node(config(Some(dir.join("shard.tv"))));
    add(&node, &TEXTS).await;
    delete(&node, &[4]).await;
    let first = stats(&node).await;
    let before = answers(&node, &first).await;
    for answer in &before {
        assert_eq!(ids(answer), [1000, 1001, 1002]);
    }

    add(&node, &["rust rust rust rust", "search rust"]).await;
    assert_eq!(answers(&node, &first).await, before, "rows were added");

    delete(&node, &[0]).await;
    let replaced = CommitReplacementsRequest {
        replacements: vec![Replacement {
            old_doc_id: 1001,
            new_doc_id: 1007,
        }],
        ..Default::default()
    };
    let mut link = NodeLink::local(node.clone());
    link.commit_replacements(replaced).await.unwrap();
    let second = stats(&node).await;
    let now = answers(&node, &second).await;
    assert_eq!(ids(&now[0]), [1002, 1006, 1007]);
    assert_eq!(answers(&node, &first).await, before, "rows were retired");

    link.flush(FlushRequest {}).await.unwrap();
    add(&node, &["rust"]).await;
    delete(&node, &[2]).await;
    assert_eq!(answers(&node, &first).await, before, "the tail was sealed");
    assert_eq!(answers(&node, &second).await, now);
}

/// Rows added since stay out also when the shard never deleted one.
#[tokio::test(flavor = "multi_thread")]
async fn added_rows_stay_out_of_a_shard_without_deletes() {
    let node = node(config(None));
    add(&node, &TEXTS).await;
    let first = stats(&node).await;
    let before = answers(&node, &first).await;
    add(&node, &["rust rust rust rust", "search rust"]).await;
    assert_eq!(answers(&node, &first).await, before);
}

async fn refusals(node: &Arc<NodeServiceImpl>, stats: &TermStatsResponse) -> Vec<tonic::Status> {
    let mut out = Vec::new();
    for query in queries(stats) {
        let mut link = NodeLink::local(node.clone());
        out.push(link.bm25_query(query.clone()).await.unwrap_err());
        out.push(stream(node, query).await.unwrap_err());
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_that_ended_is_refused_by_name() {
    let dir = dir::tempdir("ended");
    let node = node(NodeConfig {
        vector_embedding: Some(embedding(TEST_MODEL, DIM)),
        ..config(Some(dir.join("shard.tv")))
    });
    let mut link = NodeLink::local(node.clone());
    // A compaction takes only a shard with vectors.
    let backend = embedded_backend_request(DIM, 4, &[0.1; DIM], &[2.0; DIM]);
    link.configure_vector_backend(backend).await.unwrap();
    add(&node, &TEXTS).await;
    let vectors = vec![0.5; TEXTS.len() * DIM];
    let vectors = AddVectorsRequest::vectors_only(vectors, DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
    link.flush(FlushRequest {}).await.unwrap();
    delete(&node, &[0]).await;
    link.flush(FlushRequest {}).await.unwrap();
    let first = stats(&node).await;

    let mut never = first.clone();
    never.rows.as_mut().unwrap().revision += 1;
    for refused in refusals(&node, &never).await {
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
    let mut too_many = first.clone();
    too_many.rows.as_mut().unwrap().documents += 1;
    for refused in refusals(&node, &too_many).await {
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    }

    let compacted = node.clone();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&CompactShardRequest::default()))
        .await
        .unwrap()
        .unwrap();
    for refused in refusals(&node, &first).await {
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
}

/// A node that is written to right before every scoring call it gets: a row
/// is added and the best row so far is deleted.
#[derive(Clone)]
struct Written {
    node: Arc<NodeServiceImpl>,
    server: WhileOpen<NodeServiceServer<NodeServiceImpl>>,
    scored: Arc<AtomicUsize>,
}

impl tonic::server::NamedService for Written {
    const NAME: &'static str =
        <NodeServiceServer<NodeServiceImpl> as tonic::server::NamedService>::NAME;
}

impl Service<http::Request<tonic::body::Body>> for Written {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        // The wrapped generated tonic server is always ready.
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let mut this = self.clone();
        Box::pin(async move {
            if request.uri().path().contains("/Bm25Query") {
                let row = this.scored.fetch_add(1, Ordering::SeqCst) as u64;
                add(&this.node, &["rust rust rust rust rust rust"]).await;
                delete(&this.node, &[row]).await;
            }
            this.server.call(request).await
        })
    }
}

fn signature(hits: &[Bm25Hit]) -> Vec<(u64, u32)> {
    hits.iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect()
}

/// Every query is written over between its two calls. The first of each pair
/// reads its own statistics; the second tries cached ones, which the shard
/// refuses as before, and then reads its own.
#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_a_text_search() {
    let node = node(config(None));
    add(&node, &TEXTS).await;
    let service = Written {
        node: node.clone(),
        server: node.as_ref().clone().into_server(16 * 1024 * 1024),
        scored: Arc::default(),
    };
    let scored = service.scored.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let served = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let coordinator = CoordinatorServiceImpl::new(vec![address])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
    let spec = body_spec();
    let quiet = CoordinatorServiceImpl::with_local_nodes(vec![node.clone()])
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default());
    let expected = quiet.fanout_bm25("rust", 10, Some(&spec)).await.unwrap();
    let first = coordinator.fanout_bm25("rust", 10, Some(&spec)).await;
    assert_eq!(signature(&first.unwrap()), signature(&expected));
    assert_eq!(scored.load(Ordering::SeqCst), 1, "no second try");

    let again = coordinator.fanout_bm25("rust", 10, Some(&spec)).await;
    let mut again: Vec<u64> = again.unwrap().iter().map(|hit| hit.doc_id).collect();
    again.sort_unstable();
    assert_eq!(
        again,
        [1002, 1004, 1006, 1007],
        "as the second try read them"
    );
    assert_eq!(scored.load(Ordering::SeqCst), 3);
    served.abort();
}

/// Between a search's two calls the shard takes a snapshot with fewer rows,
/// as a replica does when its primary was compacted. The rows the statistics
/// counted are gone, and the search reads the new ones.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_that_takes_a_smaller_snapshot_still_answers() {
    use pipestream_search::pb::install_snapshot_from_request::Source;
    use pipestream_search::pb::node_service_server::NodeService;
    use pipestream_search::pb::InstallSnapshotFromRequest;

    let dir = dir::tempdir("smaller");
    let source = node(config(Some(dir.join("source.tv"))));
    add(&source, &["rust"]).await;
    NodeLink::local(source.clone())
        .flush(FlushRequest {})
        .await
        .unwrap();
    let export = pipestream_search::pb::ExportSnapshotRequest {
        directory: dir.join("image").to_str().unwrap().into(),
    };
    NodeService::export_snapshot(&*source, tonic::Request::new(export))
        .await
        .unwrap();

    let node = node(config(Some(dir.join("shard.tv"))));
    add(&node, &TEXTS).await;
    NodeLink::local(node.clone())
        .flush(FlushRequest {})
        .await
        .unwrap();
    let first = stats(&node).await;
    let install = InstallSnapshotFromRequest {
        source: Some(Source::Directory(
            dir.join("image").to_str().unwrap().into(),
        )),
        ..Default::default()
    };
    NodeService::install_snapshot_from(&*node, tonic::Request::new(install))
        .await
        .unwrap();
    for refused in refusals(&node, &first).await {
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
}
