//! A shard that has started again and is still bringing back rows its last
//! stop kept in the log: a WARN answer naming it when the request accepts a
//! partial answer, a failed query when it does not, on every route, also
//! when the shard stands behind relays.

use std::sync::Arc;

use super::*;
use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
use pipestream_search::harness::{serve_node, start_relay, TEST_MODEL};
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    bm25_query_stream_request, bm25_query_stream_response, Bm25QueryRequest,
    Bm25QueryStreamRequest, Bm25SearchResponse, BrowseShardRequest, DocumentChunkOrder,
    DocumentMode, HybridSearchResponse, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage,
    QueryStatus, RowsComingBack, SearchResponse, SuggestRequest, TermStatsRequest,
    TermSuggestRequest,
};
use pipestream_search::phrases::PhraseIndex;
use prost::Message;
use tonic::{Code, Status};

#[path = "rows_coming_back/clustered.rs"]
mod clustered;
#[path = "rows_coming_back/copies.rs"]
mod copies;
#[path = "rows_coming_back/listings.rs"]
mod listings;
use listings::listings;
#[path = "rows_coming_back/single_calls.rs"]
mod single_calls;

/// Rows of shard 1 that its last stop kept in the log: a whole one that every
/// search here finds, and a document without its vector behind it.
const KEPT: u64 = 2;

/// Two shards. The second has started again over [`KEPT`] rows, and nothing
/// has asked for them yet, so it stays without them until
/// [`Restarted::bring_back`].
struct Restarted {
    addrs: Vec<String>,
    node: NodeServiceImpl,
    qvec: Vec<f32>,
    _handles: Vec<ShardGuard>,
    _dir: dir::TestDir,
}

impl Restarted {
    async fn start(name: &str) -> Self {
        Self::start_with(name, None).await
    }

    /// The same, with `phrases` as the glossary of the second shard.
    async fn start_with(name: &str, phrases: Option<Arc<PhraseIndex>>) -> Self {
        let dir = dir::tempdir(name);
        let mut spec = fleet_shard_spec(0, false, TURBO_ANALYSIS_BACKEND);
        spec.config.index_path = Some(dir.join("whole.tv"));
        let (addr_0, shard_0) = start_shard(spec).await;
        let mut whole = NodeServiceClient::connect(addr_0.clone()).await.unwrap();
        whole.flush(FlushRequest {}).await.unwrap();
        let mut spec = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
        spec.config.index_path = Some(dir.join("shard.tv"));
        spec.config.wal = true;
        if let Some(phrases) = &phrases {
            spec.config.bm25_fields = vec!["body".into(), phrases.phrase_field().into()];
        }
        let config = spec.config.clone();
        let node = NodeServiceImpl::open(config.clone(), None)
            .unwrap()
            .with_phrase_index(phrases.clone());
        let mut link = NodeLink::local(Arc::new(node.clone()));
        load_linked_shard(link.clone(), spec).await;
        link.flush(FlushRequest {}).await.unwrap();
        let kept = [N_DOCS, N_DOCS + 1].map(|id| fleet_document(id, false));
        link.add_documents(tokio_stream::iter(kept)).await.unwrap();
        let near = AddVectorsRequest::vectors_only(
            fleet_corpus()[..DIM].to_vec(),
            DIM as u32,
            pipestream_search::harness::TEST_MODEL,
        );
        pipestream_search::harness::add_vectors(&link, tokio_stream::iter([near]))
            .await
            .unwrap();
        let last = node.flush_before_exit().await;
        last.flushed.unwrap();
        last.kept.unwrap();
        assert_eq!(last.unsealed, KEPT);
        drop((link, node));

        let node = NodeServiceImpl::open(config, None)
            .unwrap()
            .with_phrase_index(phrases);
        let (addr_1, shard_1) = serve_node(node.clone()).await;
        Self {
            addrs: vec![addr_0, addr_1],
            node,
            qvec: fleet_corpus()[..DIM].to_vec(),
            _handles: vec![shard_0, shard_1.into()],
            _dir: dir,
        }
    }

    /// A coordinator over `shards` that accepts a partial answer unless a
    /// request refuses one.
    fn over(&self, shards: Vec<String>) -> CoordinatorServiceImpl {
        CoordinatorServiceImpl::new(shards)
            .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
            .with_vector_field("vector", TEST_MODEL)
            .with_allow_partial_results(true)
    }

    fn coordinator(&self) -> CoordinatorServiceImpl {
        self.over(self.addrs.clone())
    }

    /// Any write has the shard bring its rows back first.
    async fn bring_back(&self) {
        let mut link = NodeLink::local(Arc::new(self.node.clone()));
        let nothing = DeleteDocumentsRequest::default();
        link.delete_documents(nothing).await.unwrap();
    }
}

/// What each public search route says of an answer, and which rows it has.
#[derive(Debug, Clone, PartialEq)]
struct Said {
    status: i32,
    coverage: Option<QueryCoverage>,
    issues: Vec<QueryIssue>,
    rows: Vec<u64>,
}

macro_rules! said {
    ($response:ty, $rows:expr) => {
        impl From<$response> for Said {
            fn from(answer: $response) -> Self {
                let rows: fn(&$response) -> Vec<u64> = $rows;
                Self {
                    rows: rows(&answer),
                    status: answer.status,
                    coverage: answer.coverage,
                    issues: answer.issues,
                }
            }
        }
    };
}

said!(QueryResponse, |a| a.hits.iter().map(|h| h.doc_id).collect());
said!(SearchResponse, |a| a
    .hits
    .iter()
    .map(|h| h.vector_id)
    .collect());
said!(Bm25SearchResponse, |a| a
    .hits
    .iter()
    .map(|h| h.doc_id)
    .collect());
said!(HybridSearchResponse, |a| a
    .hits
    .iter()
    .map(|h| h.doc_id)
    .collect());

fn both_legs(qvec: &[f32]) -> Vec<SelectionQuery> {
    vec![dense_leaf("vec", qvec), lexical_leaf("lex", "zebra")]
}

/// The `Query` shapes that can go on without a row.
fn shapes(qvec: &[f32]) -> Vec<(&'static str, QueryRequest)> {
    let rrf = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let fused = composite(SelectionOperator::Or, both_legs(qvec), Some(rrf));
    let shape = |selection| QueryRequest {
        k: 10,
        selection: Some(selection),
        ..Default::default()
    };
    let mut shapes = vec![
        ("dense", shape(dense_leaf("vec", qvec))),
        ("fp32", shape(fp32_dense_leaf("vec", qvec))),
        ("lexical", shape(lexical_leaf("lex", "zebra"))),
        ("fused", shape(fused)),
        (
            "whole documents",
            QueryRequest {
                k: 5,
                collapse: Some(CollapseSpec {
                    column: "parent_id".into(),
                    ..Default::default()
                }),
                document: Some(DocumentMode {
                    max_chunks_per_document: 4,
                    chunk_order: DocumentChunkOrder::Score as i32,
                }),
                ..shape(lexical_leaf("lex", "zebra"))
            },
        ),
    ];
    shapes.extend(listings());
    shapes
}

async fn searched(
    fleet: &CoordinatorServiceImpl,
    qvec: &[f32],
    partial: Option<bool>,
) -> Result<Said, Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: qvec.to_vec(),
        k: 10,
        allow_partial_results: partial,
        ..Default::default()
    };
    let answer = fleet.search(Request::new(request)).await?;
    Ok(answer.into_inner().into())
}

async fn matched(fleet: &CoordinatorServiceImpl, partial: Option<bool>) -> Result<Said, Status> {
    let request = Bm25SearchRequest {
        text: "zebra".into(),
        k: 10,
        allow_partial_results: partial,
        ..Default::default()
    };
    let answer = fleet.bm25_search(Request::new(request)).await?;
    Ok(answer.into_inner().into())
}

async fn fused(
    fleet: &CoordinatorServiceImpl,
    qvec: &[f32],
    mode: FusionMode,
    partial: Option<bool>,
) -> Result<Said, Status> {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "zebra".into(),
        vector: qvec.to_vec(),
        k: 10,
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k: 10,
            ..Default::default()
        }),
        allow_partial_results: partial,
        ..Default::default()
    };
    let answer = fleet.hybrid_search(Request::new(request)).await?;
    Ok(answer.into_inner().into())
}

/// Every route that can go on without a row, each asked with `partial`: the
/// shapes of `Query`, streamed and not, and the routes of their own.
async fn ask_all(
    fleet: &CoordinatorServiceImpl,
    qvec: &[f32],
    partial: Option<bool>,
) -> Vec<(String, Result<Said, Status>)> {
    let mut said = Vec::new();
    for (streaming, fleet) in [
        ("", fleet.clone()),
        (
            ", shards streaming",
            fleet
                .clone()
                .with_stream_search(true)
                .with_bm25_stream(true),
        ),
    ] {
        let mut note = |route: &str, answer| said.push((format!("{route}{streaming}"), answer));
        for (shape, mut request) in shapes(qvec) {
            request.allow_partial_results = partial;
            let answer = query(&fleet, request.clone()).await.map(Said::from);
            note(shape, answer);
            let events = streamed_query(&fleet, Some(request)).await;
            let (_, end) = stream_parts(&events);
            let answer = match end.response.clone() {
                Some(answer) => Ok(answer.into()),
                None => Err(Status::new(
                    Code::from_i32(end.error_code as i32),
                    end.error_message.clone(),
                )),
            };
            note(&format!("QueryStream {shape}"), answer);
        }
        note("Search", searched(&fleet, qvec, partial).await);
        note("Bm25Search", matched(&fleet, partial).await);
        for mode in [FusionMode::TwoLevel, FusionMode::GlobalRank] {
            note(
                &format!("HybridSearch {mode:?}"),
                fused(&fleet, qvec, mode, partial).await,
            );
        }
    }
    said
}

fn counted(planned: u32, complete: u32, partial: u32) -> Option<QueryCoverage> {
    Some(QueryCoverage {
        shards_planned: planned,
        shards_complete: complete,
        shards_partial: partial,
        shards_missing: 0,
        timed_out: false,
    })
}

/// A WARN answer without the rows that are away, whose one issue names
/// shard 1 and says how many rows it is bringing back.
fn assert_says_so(route: &str, said: &Said, target: &str) {
    assert_eq!(said.status, QueryStatus::Warn as i32, "{route}");
    assert_eq!(said.issues.len(), 1, "{route}: {:?}", said.issues);
    let mut issue = said.issues[0].clone();
    assert!(issue.detail.contains("2 rows"), "{route}: {}", issue.detail);
    issue.detail.clear();
    let expected = QueryIssue {
        reason: QueryIssueReason::RowsComingBack as i32,
        stage: QueryStage::Unspecified as i32,
        shard: Some(1),
        target: target.into(),
        detail: String::new(),
        rows_retained: 0,
    };
    assert_eq!(issue, expected, "{route}");
    assert!(!said.rows.is_empty(), "{route}: the rows that are there");
    let away = said.rows.iter().find(|row| **row >= N_DOCS as u64);
    assert_eq!(away, None, "{route}");
}

fn assert_refused(route: &str, error: &Status) {
    assert_eq!(error.code(), Code::Unavailable, "{route}: {error}");
    let message = error.message();
    assert!(message.contains("shard 1"), "{route}: {message}");
    assert!(
        message.contains("bringing back 2 rows"),
        "{route}: {message}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_without_rows_that_are_coming_back_says_so_on_every_route() {
    let fleet = Restarted::start("coming_back_says").await;
    let coordinator = fleet.coordinator();
    for partial in [None, Some(true)] {
        for (route, answer) in ask_all(&coordinator, &fleet.qvec, partial).await {
            let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
            assert_says_so(&route, &said, &fleet.addrs[1]);
            assert_eq!(said.coverage, counted(2, 1, 1), "{route}");
        }
    }
    fleet.bring_back().await;
    for (route, answer) in ask_all(&coordinator, &fleet.qvec, Some(false)).await {
        let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
        assert_eq!(said.status, QueryStatus::Success as i32, "{route}");
        assert_eq!(said.issues, vec![], "{route}");
        assert_eq!(said.coverage, counted(2, 2, 0), "{route}");
        let back = said.rows.iter().any(|row| *row >= N_DOCS as u64);
        assert!(back, "{route}: {:?}", said.rows);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_refuses_a_partial_answer_fails_while_rows_are_coming_back() {
    let fleet = Restarted::start("coming_back_refused").await;
    let coordinator = fleet.coordinator();
    for (route, answer) in ask_all(&coordinator, &fleet.qvec, Some(false)).await {
        let error = answer.expect_err(&route);
        assert_refused(&route, &error);
    }
}

/// Routes whose answers count rows or are exact sets, and those that have no
/// place to say that they are short.
async fn ask_those_that_need_every_row(
    fleet: &CoordinatorServiceImpl,
    qvec: &[f32],
) -> Vec<(&'static str, Result<(), Status>)> {
    let must = vec![
        lexical_leaf("body", "document"),
        cel_filter("adult", "year >= 1"),
    ];
    let cascade = selection_score_strategy::Strategy::Cascade(CascadeScore {
        gate_id: "vec".into(),
    });
    let decomposed = selection_score_strategy::Strategy::Decomposed(DecomposedScore::default());
    let either = SelectionOperator::Or;
    let selections = [
        ("Boolean", boolean(must, Vec::new(), Vec::new(), 0, None)),
        (
            "cascade",
            composite(
                SelectionOperator::Unspecified,
                both_legs(qvec),
                Some(cascade),
            ),
        ),
        (
            "decomposed hybrid",
            composite(either, both_legs(qvec), Some(decomposed)),
        ),
    ];
    let mut said = Vec::new();
    for (route, selection) in selections {
        let request = QueryRequest {
            k: 10,
            selection: Some(selection),
            allow_partial_results: Some(true),
            ..Default::default()
        };
        said.push((route, query(fleet, request).await.map(drop)));
    }
    let count = AggregateRequest {
        aggregations: vec![Aggregation {
            name: "rows".into(),
            op: AggregateOp::Count as i32,
            expression: "year".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let [(_, listing), _] = listings();
    let over_a_listing = QueryRequest {
        aggregate: Some(count.clone()),
        allow_partial_results: Some(true),
        ..listing
    };
    let over_a_listing = query(fleet, over_a_listing).await.map(drop);
    said.push(("a count over a browse", over_a_listing));
    let counted = fleet.aggregate(Request::new(count)).await.map(drop);
    said.push(("Aggregate", counted));
    let completed = SuggestRequest {
        field: "body".into(),
        prefix: "ze".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let completed = fleet.suggest(Request::new(completed)).await.map(drop);
    said.push(("Suggest", completed));
    let corrected = TermSuggestRequest {
        field: "body".into(),
        text: "zebro".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let corrected = fleet.term_suggest(Request::new(corrected)).await.map(drop);
    said.push(("TermSuggest", corrected));
    said
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_that_needs_every_row_fails_until_they_are_back() {
    let fleet = Restarted::start("coming_back_exact").await;
    let coordinator = fleet.coordinator();
    for (route, answer) in ask_those_that_need_every_row(&coordinator, &fleet.qvec).await {
        assert_refused(route, &answer.expect_err(route));
    }
    fleet.bring_back().await;
    for (route, answer) in ask_those_that_need_every_row(&coordinator, &fleet.qvec).await {
        answer.unwrap_or_else(|error| panic!("{route}: {error}"));
    }
}

/// Shard 1 behind one relay, and behind two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_passes_on_that_rows_below_it_are_coming_back() {
    let fleet = Restarted::start("coming_back_relayed").await;
    let (near, _, _near) = start_relay(vec![fleet.addrs[1].clone()]).await;
    let (far, _, _far) = start_relay(vec![near.clone()]).await;
    for relay in [near, far] {
        let coordinator = fleet.over(vec![fleet.addrs[0].clone(), relay.clone()]);
        for (route, answer) in ask_all(&coordinator, &fleet.qvec, None).await {
            // A relay serves no two-level fusion.
            if route.contains("TwoLevel") {
                continue;
            }
            let said = answer.unwrap_or_else(|error| panic!("{route}: {error}"));
            assert_eq!(said.coverage, counted(2, 1, 1), "{route}");
            // Whoever was asked: the relay, or the child it asked in turn.
            let asked = said.issues.first().map_or("", |issue| &issue.target);
            assert!(!asked.is_empty(), "{route}");
            assert_says_so(&route, &said, asked);
        }
        for (route, answer) in ask_all(&coordinator, &fleet.qvec, Some(false)).await {
            if !route.contains("TwoLevel") {
                assert_refused(&route, &answer.expect_err(&route));
            }
        }
        for (route, answer) in ask_those_that_need_every_row(&coordinator, &fleet.qvec).await {
            assert_refused(route, &answer.expect_err(route));
        }
    }
}

/// The note beside `response`.
fn note<T>(response: &tonic::Response<T>) -> Option<RowsComingBack> {
    let note = response
        .metadata()
        .get_bin("psearch-rows-coming-back-bin")?;
    Some(RowsComingBack::decode(note.to_bytes().unwrap()).unwrap())
}

/// The terminal message of a keyword stream, and the note beside the stream
/// itself.
async fn streamed_keywords(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    request: Bm25QueryRequest,
) -> (Option<RowsComingBack>, Option<RowsComingBack>) {
    let start = Bm25QueryStreamRequest {
        payload: Some(bm25_query_stream_request::Payload::Start(request)),
    };
    let (tx, rx) = mpsc::channel(1);
    tx.send(start).await.unwrap();
    let response = client.bm25_query_stream(ReceiverStream::new(rx)).await;
    let response = response.unwrap();
    let beside = note(&response);
    let mut stream = response.into_inner();
    while let Some(message) = stream.message().await.unwrap() {
        if let Some(bm25_query_stream_response::Payload::Completion(end)) = message.payload {
            return (beside, end.rows_coming_back);
        }
    }
    panic!("the stream ended without a completion");
}

/// Each call says it for itself: nobody has to have asked for something else
/// before. A relay's keyword stream opens before its children answer, so
/// there the end of the stream says it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_and_a_relay_say_so_beside_every_single_answer() {
    let fleet = Restarted::start("coming_back_single").await;
    let shard = fleet.addrs[1].clone();
    let (near, _, _near) = start_relay(vec![shard.clone()]).await;
    let (far, _, _far) = start_relay(vec![near.clone()]).await;
    let away = Some(RowsComingBack {
        rows: KEPT,
        shards: 1,
    });
    for expected in [away, None] {
        for (addr, is_relay) in [(&shard, false), (&near, true), (&far, true)] {
            let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
            let terms = vec!["zebra".to_string()];
            let stats = client
                .term_stats(TermStatsRequest {
                    terms: terms.clone(),
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(note(&stats), expected, "TermStats of {addr}");
            let stats = stats.into_inner();
            let request = Bm25QueryRequest {
                terms,
                k: 5,
                global_doc_count: stats.doc_count,
                global_total_doc_length: stats.total_doc_length,
                global_doc_frequencies: stats.doc_frequencies,
                k1: 1.2,
                b: 0.75,
                ..Default::default()
            };
            let hits = client.bm25_query(request.clone()).await.unwrap();
            assert_eq!(note(&hits), expected, "Bm25Query of {addr}");
            let browsed = BrowseShardRequest {
                k: 5,
                ..Default::default()
            };
            let browsed = client.browse_shard(browsed).await.unwrap();
            assert_eq!(note(&browsed), expected, "BrowseShard of {addr}");
            let (beside, at_the_end) = streamed_keywords(&mut client, request).await;
            let said = if is_relay { at_the_end } else { beside };
            assert_eq!(said, expected, "Bm25QueryStream of {addr}");
        }
        fleet.bring_back().await;
    }
}
