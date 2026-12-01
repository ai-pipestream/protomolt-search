//! The text the Stage-2 reranker is asked about, and the passages it is
//! sent, read from the `RerankAndHighlight` requests a mock receives.

use super::*;
use crate::tap::Tap;
use common::{fit_calibration, unit_vectors};
use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::mock_analysis::MockAnalysis;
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
use turbo_client::{RemoteClient, RemoteEndpointConfig, RemotePriority};

const DIM: usize = 32;
const QUERY_TEXT: &str = "constitutional appellate jurisdiction";
const DOCS: [&str; 4] = [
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

struct Fixture {
    plain: CoordinatorServiceImpl,
    vectors: Vec<f32>,
    reranker: Arc<Tap>,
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
    async fn start(textless: usize) -> Self {
        let rows = DOCS.len() + textless;
        let vectors = unit_vectors(rows, DIM, 0x0247_CAFE);
        let (shift, scale) = fit_calibration(DIM, 4, &vectors);
        let mut nodes = Vec::new();
        for (shard, span) in [(0, 0..2), (1, 2..rows)] {
            let node = Arc::new(NodeServiceImpl::new(
                None,
                NodeConfig {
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
            link.add_vectors(tokio_stream::iter(vec![AddVectorsRequest {
                materialized_rows: Vec::new(),
                vectors: vectors[span.start * DIM..span.end * DIM].to_vec(),
                dim: DIM as u32,
            }]))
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

    fn reranking(&self) -> CoordinatorServiceImpl {
        self.plain.clone().with_rerank_spec(self.remote_spec())
    }

    /// The reranker's requests so far.
    fn sent(&self) -> Vec<RerankAndHighlightRequest> {
        self.reranker.requests()
    }

    /// A dense query for document 0's own vector.
    fn dense(&self, request_id: &str, query_text: &str) -> QueryRequest {
        QueryRequest {
            request_id: request_id.into(),
            k: 8,
            selection_k: 8,
            selection: Some(SelectionQuery {
                node: Some(selection_query::Node::Search(SearchQuery {
                    id: "vec".into(),
                    query: Some(search_query::Query::Dense(DenseQuery {
                        vector: self.vectors[..DIM].to_vec(),
                        query_text: query_text.into(),
                        ..Default::default()
                    })),
                })),
            }),
            ..Default::default()
        }
    }
}

async fn query(
    coordinator: &CoordinatorServiceImpl,
    request: QueryRequest,
) -> Result<QueryResponse, Status> {
    SearchService::query(coordinator, Request::new(request))
        .await
        .map(tonic::Response::into_inner)
}

/// Each hit's id, score bits and snippet texts: what a client can tell
/// two answers apart by.
fn ranking(response: &QueryResponse) -> Vec<(u64, u32, Vec<String>)> {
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
async fn a_shortlisted_row_without_text_refuses_before_any_reranker_sees_it() {
    let fixture = Fixture::start(1).await;
    let textless = DOCS.len() as u64;
    let remote = fixture.reranking();
    let deterministic = fixture.plain.clone().with_rerank_spec(deterministic_spec());
    let plain = query(&fixture.plain, fixture.dense("r", QUERY_TEXT))
        .await
        .unwrap();
    assert!(
        plain.hits.iter().any(|hit| hit.doc_id == textless),
        "the textless row is in the shortlist: {:?}",
        ranking(&plain)
    );
    for coordinator in [&remote, &deterministic] {
        let refused = query(coordinator, fixture.dense("r", QUERY_TEXT))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        assert!(
            refused
                .message()
                .starts_with(&format!("rerank candidate {textless} has no stored text")),
            "{}",
            refused.message()
        );
    }
    assert_eq!(fixture.reranker.calls().arrived, 0);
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
