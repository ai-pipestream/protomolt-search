//! One shard holds documents and no vectors, sealed on disk. It has no part a
//! vector scan can count, and that never fails a search of the shards that do
//! hold vectors: not a unary search, a streamed one or a hybrid one, not
//! behind a relay, and not once the shard has lost the vectors it had.

mod common;
#[path = "common/dir.rs"]
mod dir;

use std::path::Path;
use std::sync::Arc;

use common::in_process_node::serve_in_process;
use dir::tempdir;
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::bm25::Bm25Params;
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, stated_embedding, unit_vectors, TEST_MODEL,
};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::node_service_server::NodeService;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::*;
use pipestream_search::relay::RelayService;
use pipestream_search::MAX_MESSAGE_BYTES;
use tokio_stream::StreamExt;
use tonic::{Request, Status};

const DIM: usize = 16;
const ROWS: usize = 40;
const K: u32 = 5;

/// A shard with its rows on disk: `documents` of them, the first `vectors`
/// with a vector.
async fn node(dir: &Path, offset: u64, documents: usize, vectors: usize) -> Arc<NodeServiceImpl> {
    let config = NodeConfig::default();
    node_with(config.coalesce, dir, offset, (documents, vectors)).await
}

/// As [`node`], with searches that share one scan or not.
async fn node_with(
    coalesce: bool,
    dir: &Path,
    offset: u64,
    (documents, vectors): (usize, usize),
) -> Arc<NodeServiceImpl> {
    let config = NodeConfig {
        coalesce,
        slot_offset: offset,
        analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
        wal: true,
        seal_tail_docs: 1000,
        index_path: Some(dir.join(format!("{offset}.tv"))),
        ..stated_embedding(TEST_MODEL, DIM)
    };
    let node = Arc::new(NodeServiceImpl::open(config, None).unwrap());
    let mut link = NodeLink::local(node.clone());
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(ROWS, DIM, 40));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    link.configure_vector_backend(backend).await.unwrap();
    add_documents(&node, documents).await;
    if vectors > 0 {
        let rows = unit_vectors(vectors, DIM, 60 + offset);
        let rows = AddVectorsRequest::vectors_only(rows, DIM as u32, TEST_MODEL);
        pipestream_search::harness::add_vectors(&link, tokio_stream::iter([rows]))
            .await
            .unwrap();
    }
    node
}

async fn add_documents(node: &Arc<NodeServiceImpl>, documents: usize) {
    let rows: Vec<_> = (0..documents)
        .map(|row| AddDocumentsRequest {
            text: format!("zebra {}", "stripe ".repeat(row % 7)),
            analysis: Some(body_spec()),
            ..Default::default()
        })
        .collect();
    let mut link = NodeLink::local(node.clone());
    link.add_documents(tokio_stream::iter(rows)).await.unwrap();
}

/// Seal what the shard holds so far.
async fn seal(node: &Arc<NodeServiceImpl>) {
    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
}

/// The two shards as one coordinator sees them.
#[derive(Clone, Copy, Debug)]
enum Tree {
    Direct,
    BothBelowOneRelay,
    /// The relay answers for no vector at all.
    TextBelowARelay,
    /// The relay's own children all have vectors.
    VectorsBelowARelay,
}

const TREES: [Tree; 4] = [
    Tree::Direct,
    Tree::BothBelowOneRelay,
    Tree::TextBelowARelay,
    Tree::VectorsBelowARelay,
];

fn over(targets: &[(&str, NodeLink)]) -> CoordinatorServiceImpl {
    let names = targets.iter().map(|(name, _)| name.to_string()).collect();
    let coordinator = CoordinatorServiceImpl::new(names)
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Bm25Params::default());
    targets.iter().fold(coordinator, |over, (name, link)| {
        over.with_link(name, link.clone())
    })
}

fn relay_over(targets: &[(&str, NodeLink)]) -> NodeLink {
    let relay = RelayService::new(Arc::new(over(targets)));
    serve_in_process(relay.into_server(MAX_MESSAGE_BYTES)).0
}

fn coordinator(
    tree: Tree,
    vectors: &Arc<NodeServiceImpl>,
    text: &Arc<NodeServiceImpl>,
) -> CoordinatorServiceImpl {
    let link = |node: &Arc<NodeServiceImpl>| {
        let server = NodeServiceImpl::into_server(node.as_ref().clone(), MAX_MESSAGE_BYTES);
        serve_in_process(server).0
    };
    let vectors = ("in-process://vectors", link(vectors));
    let text = ("in-process://text", link(text));
    let relay = "in-process://relay";
    match tree {
        Tree::Direct => over(&[vectors, text]),
        Tree::BothBelowOneRelay => over(&[(relay, relay_over(&[vectors, text]))]),
        Tree::TextBelowARelay => over(&[vectors, (relay, relay_over(&[text]))]),
        Tree::VectorsBelowARelay => over(&[(relay, relay_over(&[vectors])), text]),
    }
}

fn target() -> Vec<f32> {
    unit_vectors(1, DIM, 5)
}

fn dense(mode: DenseExecutionMode, precision: DensePrecisionRequest) -> QueryRequest {
    let selection_k = 20 * u32::from(mode == DenseExecutionMode::Balanced);
    let dense = DenseQuery {
        vector: target(),
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        execution_mode: mode as i32,
        precision: precision as i32,
        ..Default::default()
    };
    QueryRequest {
        k: K,
        selection_k,
        selection: Some(leaf("v", search_query::Query::Dense(dense))),
        ..Default::default()
    }
}

fn leaf(id: &str, query: search_query::Query) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: id.into(),
            query: Some(query),
        })),
    }
}

/// Words or a vector, ranked by their places in the two lists.
fn words_or_vector() -> QueryRequest {
    let vector = dense(
        DenseExecutionMode::Exhaustive,
        DensePrecisionRequest::Quantized,
    );
    let words = LexicalQuery {
        text: "zebra stripe".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    let words = leaf("t", search_query::Query::Lexical(words));
    let ranks = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let both = CompositeSearchStrategy {
        operator: SelectionOperator::Or as i32,
        clauses: vec![vector.selection.unwrap(), words],
        scoring: Some(SelectionScoreStrategy {
            strategy: Some(ranks),
        }),
    };
    QueryRequest {
        k: K,
        selection_k: 20,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(both)),
        }),
        ..Default::default()
    }
}

/// The ids and score bits of an answer, best first.
type Hits = Vec<(u64, u32)>;

async fn search(over: &CoordinatorServiceImpl) -> Result<Hits, Status> {
    let request = SearchRequest {
        k: K,
        vector: target(),
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        ..Default::default()
    };
    let answer = over.search(Request::new(request)).await?.into_inner();
    let hits = answer.hits.iter();
    Ok(hits
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect())
}

fn query_hits(answer: &QueryResponse) -> Hits {
    let hits = answer.hits.iter();
    hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
}

async fn query_stream(over: &CoordinatorServiceImpl, query: QueryRequest) -> Result<Hits, Status> {
    let request = QueryStreamRequest {
        query: Some(query),
        ..Default::default()
    };
    let mut events = over.query_stream(Request::new(request)).await?.into_inner();
    let mut done = None;
    while let Some(event) = events.next().await {
        if let Some(query_stream_response::Payload::Completion(end)) = event?.payload {
            let failed = Status::new((end.error_code as i32).into(), end.error_message);
            done = Some(query_hits(&end.response.ok_or(failed)?));
        }
    }
    Ok(done.expect("the stream ended without its completion"))
}

async fn hybrid(over: &CoordinatorServiceImpl, mode: FusionMode) -> Result<Hits, Status> {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "zebra stripe".into(),
        vector: target(),
        k: K,
        analysis: Some(body_spec()),
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let answer = over
        .hybrid_search(Request::new(request))
        .await?
        .into_inner();
    let fused = answer.hits.iter();
    let fused = fused.map(|hit| (hit.doc_id, hit.fused_score.to_bits()));
    // A cascade answers in a list of its own.
    let ranked = answer.cascade_hits.iter();
    let ranked = ranked.map(|hit| (hit.doc_id, hit.bm25_score.to_bits()));
    Ok(fused.chain(ranked).collect())
}

/// Every kind of search with a vector in it, each answered once.
async fn ask(tree: Tree, over: CoordinatorServiceImpl) -> Vec<(String, Result<Hits, String>)> {
    use {DenseExecutionMode as Mode, DensePrecisionRequest as Precision};
    let mut answers = Vec::new();
    for streamed in [false, true] {
        let over = over.clone().with_stream_search(streamed);
        let mut keep = |what: &str, answer: Result<Hits, Status>| {
            let answer = answer.map_err(|error| error.message().to_string());
            answers.push((format!("{what}, shards stream {streamed}"), answer));
        };
        keep("Search", search(&over).await);
        for (what, query) in [
            ("quantized", dense(Mode::Exhaustive, Precision::Quantized)),
            ("every row", dense(Mode::Exhaustive, Precision::Fp32)),
            ("a pool", dense(Mode::Balanced, Precision::Fp32)),
            ("words or vector", words_or_vector()),
        ] {
            let answer = over.query(Request::new(query.clone())).await;
            let answer = answer.map(|answer| query_hits(answer.get_ref()));
            keep(&format!("Query {what}"), answer);
            let answer = query_stream(&over, query).await;
            keep(&format!("QueryStream {what}"), answer);
        }
        for mode in [
            FusionMode::Cascade,
            FusionMode::GlobalRank,
            FusionMode::TwoLevel,
            FusionMode::ScoreBlend,
            FusionMode::Decomposed,
        ] {
            // A relay is no single shard, so it refuses this mode.
            if mode == FusionMode::TwoLevel && !matches!(tree, Tree::Direct) {
                continue;
            }
            keep(&format!("{mode:?}"), hybrid(&over, mode).await);
        }
    }
    answers
}

fn compare(
    case: &str,
    before: Vec<(String, Result<Hits, String>)>,
    after: Vec<(String, Result<Hits, String>)>,
) -> Vec<String> {
    let mut wrong = Vec::new();
    for ((what, before), (_, after)) in before.into_iter().zip(after) {
        let found = before.as_ref().is_ok_and(|hits| hits.len() == K as usize);
        if !found || before != after {
            wrong.push(format!("{case}: {what}: {before:?} and then {after:?}"));
        }
    }
    wrong
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_sealed_without_vectors_fails_no_search() {
    sealed_without_vectors(true).await;
}

/// Each search scans alone, which is a route of its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_sealed_without_vectors_fails_no_search_that_scans_alone() {
    sealed_without_vectors(false).await;
}

async fn sealed_without_vectors(coalesce: bool) {
    let dir = tempdir(&format!("sealed-without-vectors-{coalesce}"));
    let vectors = node_with(coalesce, &dir, 0, (ROWS, ROWS)).await;
    let text = node_with(coalesce, &dir, ROWS as u64, (ROWS, 0)).await;
    let mut before = Vec::new();
    for tree in TREES {
        before.push(ask(tree, coordinator(tree, &vectors, &text)).await);
    }
    seal(&text).await;
    let mut wrong = Vec::new();
    for (tree, before) in TREES.into_iter().zip(before) {
        let after = ask(tree, coordinator(tree, &vectors, &text)).await;
        wrong.extend(compare(&format!("{tree:?}"), before, after));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A coordinator keeps how many rows a shard had. The vectors can go while the
/// documents stay, and the next search must not wait for parts that are gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_that_lost_its_vectors_fails_no_search() {
    let mut wrong = Vec::new();
    for tree in TREES {
        let dir = tempdir("lost-its-vectors");
        let vectors = node(&dir, 0, ROWS, ROWS).await;
        let text = node(&dir, ROWS as u64, 5, 5).await;
        seal(&text).await;
        add_documents(&text, ROWS - 5).await;
        // Earlier versions sealed documents alone for a client.
        text.flush_index().unwrap();
        let over = coordinator(tree, &vectors, &text);
        ask(tree, over.clone()).await;
        let mut link = NodeLink::local(text.clone());
        let gone = DeleteDocumentsRequest {
            doc_ids: (40..45).collect(),
            ..Default::default()
        };
        link.delete_documents(gone).await.unwrap();
        // A cascade can score by the word counts from before the delete once.
        ask(tree, over.clone()).await;
        let before = ask(tree, over.clone()).await;
        let compact = Request::new(CompactShardRequest::default());
        NodeService::compact_shard(text.as_ref(), compact)
            .await
            .unwrap();
        // The compaction numbers the documents that stay anew.
        let scores = |answers: Vec<(String, Result<Hits, String>)>| -> Vec<_> {
            let scores = |hits: Hits| hits.into_iter().map(|(_, score)| (0, score)).collect();
            let kept = answers.into_iter();
            kept.map(|(what, hits)| (what, hits.map(scores))).collect()
        };
        let after = ask(tree, over).await;
        wrong.extend(compare(&format!("{tree:?}"), scores(before), scores(after)));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The first vector of a shard that had none is found by the next search.
#[tokio::test(flavor = "multi_thread")]
async fn a_vector_that_comes_later_is_found() {
    for tree in TREES {
        let dir = tempdir("comes-later");
        let vectors = node(&dir, 0, ROWS, ROWS).await;
        let text = node(&dir, ROWS as u64, ROWS, 0).await;
        let over = coordinator(tree, &vectors, &text);
        ask(tree, over.clone()).await;
        let row = AddVectorsRequest::vectors_only(target(), DIM as u32, TEST_MODEL);
        let link = NodeLink::local(text.clone());
        pipestream_search::harness::add_vectors(&link, tokio_stream::iter([row]))
            .await
            .unwrap();
        let first = search(&over).await.unwrap()[0].0;
        assert_eq!(first, ROWS as u64, "{tree:?}");
        let new = ask(tree, coordinator(tree, &vectors, &text)).await;
        let wrong = compare(&format!("{tree:?}"), new, ask(tree, over).await);
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}
