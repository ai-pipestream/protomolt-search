//! The text the Stage-2 reranker is asked about, and the passages it is
//! sent, read from the `RerankAndHighlight` requests a mock receives.

use super::*;
use crate::tap::Tap;
use common::{fit_calibration, unit_vectors};
use pipestream_search::analyzer::RemoteClient;
use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::mock_analysis::MockAnalysis;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    search_query, selection_query, AddDocumentsRequest, AddVectorsRequest, DenseQuery,
    HighlightSpec, QueryRequest, QueryResponse, SearchQuery, SelectionQuery,
};
use pipestream_search::turbo_bridge::rerank::{
    rerank_and_highlight_shortlist, RerankBackend, RerankCandidate, RerankSpec,
};
use tonic::{Code, Request, Status};
use turbo_client::proto::result::analysis_service_server::AnalysisServiceServer;
use turbo_client::proto::result::RerankAndHighlightRequest;
use turbo_client::{RemoteEndpointConfig, RemotePriority};

const DIM: usize = 32;
pub(crate) const QUERY_TEXT: &str = "constitutional appellate jurisdiction";
pub(crate) const DOCS: [&str; 4] = [
    "Industrial boiler valve pressure inspection log.",
    "The appellate court affirmed constitutional jurisdiction over maritime appeals.",
    "Municipal street lighting maintenance schedule.",
    "Agricultural grain elevator storage inventory.",
];
/// Request ids that each read as a query for a different document: a
/// reranker handed one of them would put that document first.
const REQUEST_IDS: [&str; 4] = [
    "boiler valve pressure inspection",
    "street lighting maintenance schedule",
    "grain elevator storage inventory",
    "",
];

pub(crate) struct Fixture {
    pub(crate) plain: CoordinatorServiceImpl,
    vectors: Vec<f32>,
    pub(crate) reranker: Arc<Tap>,
    reranker_addr: String,
    server: ServerTask,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    /// Two shards over [`DOCS`], with `textless` extra vector rows on the
    /// second shard that have no document behind them.
    pub(crate) async fn start(textless: usize) -> Self {
        let rows = DOCS.len() + textless;
        let vectors = unit_vectors(rows, DIM, 0x0247_CAFE);
        let (shift, scale) = fit_calibration(DIM, 4, &vectors);
        let mut nodes = Vec::new();
        for (shard, span) in [(0, 0..2), (1, 2..rows)] {
            let node = Arc::new(NodeServiceImpl::new(
                None,
                NodeConfig {
                    vector_embedding: pipestream_search::harness::test_embedding(DIM),
                    slot_offset: span.start as u64,
                    analysis_addr: Some(TURBO_ANALYSIS_BACKEND.to_string()),
                    sentence_fields: vec!["body".into()],
                    ..Default::default()
                },
            ));
            let mut link = NodeLink::local(Arc::clone(&node));
            link.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
                DIM, 4, &shift, &scale,
            ))
            .await
            .unwrap();
            let documents = DOCS[span.start..span.end.min(DOCS.len())]
                .iter()
                .map(|text| AddDocumentsRequest {
                    text: text.to_string(),
                    analysis: Some(body_spec()),
                    ..Default::default()
                });
            link.add_documents(tokio_stream::iter(documents.collect::<Vec<_>>()))
                .await
                .unwrap_or_else(|e| panic!("shard {shard} documents: {e}"));
            pipestream_search::harness::add_vectors(
                &link,
                tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
                    vectors[span.start * DIM..span.end * DIM].to_vec(),
                    DIM as u32,
                    TEST_MODEL,
                )]),
            )
            .await
            .unwrap_or_else(|e| panic!("shard {shard} vectors: {e}"));
            nodes.push(node);
        }
        let reranker = Tap::open("RerankAndHighlight");
        let service = reranker.wrap(AnalysisServiceServer::new(MockAnalysis::default()));
        let (reranker_addr, server) = serve(service).await;
        Self {
            plain: CoordinatorServiceImpl::with_local_nodes(nodes)
                .with_bm25(Some(TURBO_ANALYSIS_BACKEND.to_string()), Default::default()),
            vectors,
            reranker,
            reranker_addr,
            server,
        }
    }

    fn remote_spec(&self) -> RerankSpec {
        let client = RemoteClient::new(
            RemoteEndpointConfig::new(self.reranker_addr.clone())
                .with_priority(RemotePriority::Interactive),
        );
        let mut spec = RerankSpec::new(RerankBackend::Remote {
            client: Box::new(client),
            rerank_model: "bge-reranker-v2-m3".into(),
            embed_model: String::new(),
            qa_model: String::new(),
            temperature: 1.0,
        });
        spec.shortlist_size = 8;
        spec
    }

    pub(crate) fn reranking(&self) -> CoordinatorServiceImpl {
        self.plain.clone().with_rerank_spec(self.remote_spec())
    }

    /// The reranker's requests so far.
    fn sent(&self) -> Vec<RerankAndHighlightRequest> {
        self.reranker.requests()
    }

    /// A dense query for document 0's own vector.
    pub(crate) fn dense(&self, request_id: &str, query_text: &str) -> QueryRequest {
        self.dense_near(0, request_id, query_text)
    }

    /// A dense query for row `row`'s own vector.
    pub(crate) fn dense_near(
        &self,
        row: usize,
        request_id: &str,
        query_text: &str,
    ) -> QueryRequest {
        QueryRequest {
            request_id: request_id.into(),
            k: 8,
            selection_k: 8,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "vec".into(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        field: "vector".into(),
                        embedding_model: TEST_MODEL.into(),
                        vector: self.vectors[row * DIM..(row + 1) * DIM].to_vec(),
                        execution_mode: pipestream_search::pb::DenseExecutionMode::Exhaustive
                            as i32,
                        query_text: query_text.into(),
                        ..Default::default()
                    })),
                })),
            }),
            ..Default::default()
        }
    }
}

pub(crate) async fn query(
    coordinator: &CoordinatorServiceImpl,
    request: QueryRequest,
) -> Result<QueryResponse, Status> {
    SearchService::query(coordinator, Request::new(request))
        .await
        .map(tonic::Response::into_inner)
}

/// Each hit's id, score bits and snippet texts: what a client can tell
/// two answers apart by.
pub(crate) fn ranking(response: &QueryResponse) -> Vec<(u64, u32, Vec<String>)> {
    response
        .hits
        .iter()
        .map(|hit| {
            let snippets = hit.snippets.iter().map(|s| s.text.clone()).collect();
            (hit.doc_id, hit.score.to_bits(), snippets)
        })
        .collect()
}

fn deterministic_spec() -> RerankSpec {
    let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 2.2,
        platt_intercept: -0.4,
    });
    spec.shortlist_size = 8;
    spec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_request_id_never_reaches_the_reranker_and_never_moves_a_score() {
    let fixture = Fixture::start(0).await;
    let remote = fixture.reranking();
    let deterministic = fixture.plain.clone().with_rerank_spec(deterministic_spec());
    for (label, coordinator) in [("remote", &remote), ("deterministic", &deterministic)] {
        let mut answers = Vec::new();
        for request_id in REQUEST_IDS {
            let response = query(coordinator, fixture.dense(request_id, QUERY_TEXT))
                .await
                .unwrap();
            assert_eq!(response.executed, "search:turbo_rerank", "{label}");
            assert_eq!(response.hits.len(), DOCS.len(), "{label}");
            assert_eq!(
                response.hits[0].doc_id, 1,
                "{label}: request id {request_id:?} must not pick the winner"
            );
            answers.push(ranking(&response));
        }
        for (request_id, answer) in REQUEST_IDS.iter().zip(&answers) {
            assert_eq!(
                answer, &answers[0],
                "{label}: request id {request_id:?} changed the reranked answer"
            );
        }
    }
    let sent = fixture.sent();
    assert_eq!(sent.len(), REQUEST_IDS.len());
    for request in &sent {
        assert_eq!(request.query, QUERY_TEXT);
        assert_eq!(request.candidates.len(), DOCS.len());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reranker_is_asked_to_break_sentences_as_english() {
    let fixture = Fixture::start(0).await;
    let response = query(&fixture.reranking(), fixture.dense("", QUERY_TEXT))
        .await
        .unwrap();
    assert_eq!(response.executed, "search:turbo_rerank");
    let sent = fixture.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].language, "en");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dense_request_without_text_skips_the_reranker_or_refuses_highlight() {
    let fixture = Fixture::start(0).await;
    let reranking = fixture.reranking();
    for request_id in REQUEST_IDS {
        let plain = query(&fixture.plain, fixture.dense(request_id, ""))
            .await
            .unwrap();
        for blank in ["", " \t"] {
            let skipped = query(&reranking, fixture.dense(request_id, blank))
                .await
                .unwrap();
            assert_eq!(skipped.executed, "search");
            assert_eq!(ranking(&skipped), ranking(&plain));
            assert!(skipped
                .hits
                .iter()
                .all(|hit| hit.signals.iter().all(|s| s.id != "turbo_rerank")));
        }
        let mut highlighted = fixture.dense(request_id, "");
        highlighted.highlight = Some(HighlightSpec::default());
        let refused = query(&reranking, highlighted).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert!(
            refused.message().contains("DenseQuery.query_text"),
            "{}",
            refused.message()
        );
    }
    assert_eq!(fixture.reranker.calls().arrived, 0);
    assert!(fixture.sent().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shortlisted_row_without_text_keeps_its_stage1_place_behind_the_reranked_hits() {
    let fixture = Fixture::start(1).await;
    let textless = DOCS.len() as u64;
    let remote = fixture.reranking();
    let deterministic = fixture.plain.clone().with_rerank_spec(deterministic_spec());
    // Asked for the textless row's own vector, so Stage 1 puts it first
    // and the reranked hits stand behind it in the shortlist.
    let ask = || fixture.dense_near(DOCS.len(), "r", QUERY_TEXT);
    let plain = query(&fixture.plain, ask()).await.unwrap();
    assert_eq!(plain.hits[0].doc_id, textless, "{:?}", ranking(&plain));
    let stage1 = plain.hits[0].score;
    for (label, coordinator) in [("remote", &remote), ("deterministic", &deterministic)] {
        let mut answers = Vec::new();
        for _ in 0..2 {
            let response = query(coordinator, ask()).await.unwrap();
            assert_eq!(response.executed, "search:turbo_rerank", "{label}");
            let (reranked, rest) = response.hits.split_at(DOCS.len());
            assert_eq!(reranked[0].doc_id, 1, "{label}");
            for hit in reranked {
                assert_ne!(hit.doc_id, textless, "{label}");
                assert!(hit.signals.iter().any(|s| s.id == "turbo_rerank"));
            }
            let [skipped] = rest else {
                panic!("{label}: one hit after the reranked ones: {rest:?}");
            };
            assert_eq!(skipped.doc_id, textless, "{label}");
            assert_eq!(skipped.score.to_bits(), stage1.to_bits(), "{label}");
            assert!(skipped.signals.iter().all(|s| s.id != "turbo_rerank"));
            answers.push(ranking(&response));
        }
        assert_eq!(
            answers[0], answers[1],
            "{label}: the same data, the same answer"
        );
    }
    let sent = fixture.sent();
    assert_eq!(sent.len(), 2, "only the remote backend calls the mock");
    for request in &sent {
        assert_eq!(request.candidates.len(), DOCS.len());
        assert!(request.candidates.iter().all(|c| !c.text.is_empty()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_passage_handed_to_the_bridge_refuses_for_every_backend() {
    let fixture = Fixture::start(0).await;
    let passage = |doc_id: u64, text: &str| RerankCandidate {
        doc_id,
        prior_score: 1.0,
        text: text.into(),
        sentence_spans: Vec::new(),
        lineage_span_start: 0,
    };
    let shortlist = [passage(7, DOCS[1]), passage(9, ""), passage(11, DOCS[0])];
    for spec in [fixture.remote_spec(), deterministic_spec()] {
        let refused = rerank_and_highlight_shortlist(&spec, QUERY_TEXT, &shortlist, 0)
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        assert!(
            refused
                .message()
                .starts_with("rerank candidate 9 has no stored text"),
            "{}",
            refused.message()
        );
        let scored = rerank_and_highlight_shortlist(&spec, QUERY_TEXT, &shortlist[..1], 0)
            .await
            .unwrap();
        assert_eq!(scored.len(), 1);
    }
    let sent = fixture.sent();
    assert_eq!(
        sent.len(),
        1,
        "only the all-text shortlist reaches the mock"
    );
    assert!(sent[0].candidates.iter().all(|c| !c.text.is_empty()));
}
