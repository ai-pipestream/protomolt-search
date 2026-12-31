//! A vector search answers from the rows its first call named, whatever is
//! written while it runs: rows added since stay out, rows deleted since stay
//! in, and every score is the one the shard gave before. A version that ended
//! is refused by name, never answered from other rows.

#[path = "vector_as_of/boolean.rs"]
mod boolean;
mod common;
#[path = "common/dir.rs"]
mod dir;
#[path = "vector_as_of/documents.rs"]
mod documents;
#[path = "vector_as_of/hybrid.rs"]
mod hybrid;
#[path = "vector_as_of/hybrid_shards.rs"]
mod hybrid_shards;
#[path = "vector_as_of/named_versions.rs"]
mod named_versions;
#[path = "vector_as_of/pruned_columns.rs"]
mod pruned_columns;
#[path = "vector_as_of/queries.rs"]
mod queries;
#[path = "vector_as_of/query_ruled_out.rs"]
mod query_ruled_out;
#[path = "vector_as_of/ruled_out_below.rs"]
mod ruled_out_below;
#[path = "vector_as_of/ruled_out_down.rs"]
mod ruled_out_down;
#[path = "vector_as_of/ruled_out_restart.rs"]
mod ruled_out_restart;
#[path = "vector_as_of/ruled_out_writes_below.rs"]
mod ruled_out_writes_below;
#[path = "vector_as_of/scanned_then_down.rs"]
mod scanned_then_down;
#[path = "vector_as_of/shard_reads.rs"]
mod shard_reads;
#[path = "vector_as_of/start_over.rs"]
mod start_over;
#[path = "vector_as_of/start_over_ruled_out.rs"]
mod start_over_ruled_out;
#[path = "vector_as_of/two_dead_primaries.rs"]
mod two_dead_primaries;
#[path = "vector_as_of/word_beginnings.rs"]
mod word_beginnings;

use std::sync::Arc;

use common::faulty_node::{serve_faulty_in_process, Faults};
use pipestream_search::analyzer::{body_spec, NATIVE_ANALYSIS_BACKEND};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::{
    embedded_backend_request, fit_calibration, stated_embedding, unit_vectors, StatesHealth,
    TEST_MODEL,
};
use pipestream_search::link::NodeLink;
use pipestream_search::node::{NodeConfig, NodeServiceImpl};
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::*;
use pipestream_search::stats_identity::is_stale_stats_epoch;
use tokio_stream::StreamExt;
use tonic::{Request, Status};

const DIM: usize = 16;
const ROWS: usize = 80;
const K: u32 = 6;

fn target() -> Vec<f32> {
    unit_vectors(1, DIM, 5)
}

/// A shard of `ROWS` rows, each a document and its vector.
async fn node(offset: u64, dir: Option<&std::path::Path>) -> Arc<NodeServiceImpl> {
    node_with(offset, dir, &["size"]).await
}

/// The same for a node with these integer columns.
async fn node_with(
    offset: u64,
    dir: Option<&std::path::Path>,
    integers: &[&str],
) -> Arc<NodeServiceImpl> {
    let node = NodeServiceImpl::open(
        NodeConfig {
            slot_offset: offset,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.into()),
            facet_fields: vec!["color".into()],
            integer_fields: integers.iter().map(|field| field.to_string()).collect(),
            position_fields: vec!["body".into()],
            wal: dir.is_some(),
            index_path: dir.map(|dir| dir.join("shard.tv")),
            ..stated_embedding(TEST_MODEL, DIM)
        },
        None,
    );
    let node = Arc::new(node.unwrap());
    let vectors = unit_vectors(ROWS, DIM, 40 + offset);
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(ROWS, DIM, 40));
    let backend = embedded_backend_request(DIM, 4, &shift, &scale);
    let mut link = NodeLink::local(node.clone());
    link.configure_vector_backend(backend).await.unwrap();
    add(&node, vectors, offset).await;
    node
}

async fn add(node: &Arc<NodeServiceImpl>, vectors: Vec<f32>, key: u64) {
    add_documents(node, 0..vectors.len() / DIM, key).await;
    add_vectors(node, vectors).await;
}

async fn add_documents(node: &Arc<NodeServiceImpl>, rows: std::ops::Range<usize>, key: u64) {
    let mut link = NodeLink::local(node.clone());
    let open_from = link.health_now().await.waits_for_vector;
    let rows: Vec<_> = rows
        .map(|row| AddDocumentsRequest {
            open_from: open_from.clone(),
            text: format!("row {row}"),
            analysis: Some(body_spec()),
            facets: vec![FacetValue {
                field: "color".into(),
                value: ["red", "blue"][row % 2].into(),
            }],
            integers: vec![IntegerValue {
                field: "size".into(),
                value: (key as i64 + 7 * row as i64) % 50,
            }],
            lineage: Some(DocLineage {
                parent_id: key + row as u64 / 3,
                ..Default::default()
            }),
            ..Default::default()
        })
        .collect();
    link.add_documents(tokio_stream::iter(rows)).await.unwrap();
}

async fn add_vectors(node: &Arc<NodeServiceImpl>, vectors: Vec<f32>) {
    let link = NodeLink::local(node.clone());
    let vectors = AddVectorsRequest::vectors_only(vectors, DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
}

async fn delete(node: &Arc<NodeServiceImpl>, rows: Vec<u64>) {
    let count = rows.len() as u64;
    let deleted = NodeLink::local(node.clone())
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: rows,
            ..Default::default()
        })
        .await;
    assert_eq!(deleted.unwrap().into_inner().deleted, count);
}

/// Add rows better than every other and delete `gone`.
async fn overtake(node: Arc<NodeServiceImpl>, gone: u64) {
    add(&node, [target(), target()].concat(), 1 << 40).await;
    delete(&node, vec![gone]).await;
}

struct Fleet {
    nodes: Vec<Arc<NodeServiceImpl>>,
    faults: Vec<Faults>,
    links: Vec<NodeLink>,
    coordinator: CoordinatorServiceImpl,
    _served: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

async fn fleet() -> Fleet {
    let names = vec!["in-process://a".to_string(), "in-process://b".into()];
    let mut fleet = Fleet {
        nodes: Vec::new(),
        faults: Vec::new(),
        links: Vec::new(),
        coordinator: CoordinatorServiceImpl::new(names.clone()),
        _served: Vec::new(),
    };
    for (shard, name) in names.iter().enumerate() {
        let node = node(shard as u64 * 1000, None).await;
        let faults = Faults::default();
        let (link, served) = serve_faulty_in_process(node.as_ref().clone(), faults.clone());
        fleet.coordinator = fleet.coordinator.with_link(name, link.clone());
        fleet.links.push(link);
        fleet.nodes.push(node);
        fleet.faults.push(faults);
        fleet._served.push(served);
    }
    fleet
}

fn dense(mode: DenseExecutionMode, precision: DensePrecisionRequest) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "v".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                vector: target(),
                field: "vector".into(),
                embedding_model: TEST_MODEL.into(),
                execution_mode: mode as i32,
                precision: precision as i32,
                ..Default::default()
            })),
        })),
    }
}

fn filtered(leaf: SelectionQuery) -> SelectionQuery {
    let red = SelectionQuery {
        node: Some(selection_query::Node::Filter(FilterQuery {
            id: "red".into(),
            predicate: Some(filter_query::Predicate::Cel("color == 'red'".into())),
        })),
    };
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::And as i32,
            clauses: vec![red, leaf],
            ..Default::default()
        })),
    }
}

/// Every way a query runs one vector scan.
fn queries() -> Vec<(&'static str, QueryRequest)> {
    use {DenseExecutionMode as Mode, DensePrecisionRequest as Precision};
    let quantized = dense(Mode::Exhaustive, Precision::Quantized);
    let every_row = dense(Mode::Exhaustive, Precision::Fp32);
    let pool = dense(Mode::Balanced, Precision::Fp32);
    let query = |selection, selection_k| QueryRequest {
        k: K,
        selection_k,
        selection: Some(selection),
        ..Default::default()
    };
    vec![
        ("quantized", query(quantized.clone(), 0)),
        ("quantized, filtered", query(filtered(quantized), 0)),
        ("every original row", query(every_row.clone(), 0)),
        (
            "every original row, filtered",
            query(filtered(every_row), 0),
        ),
        ("a pool rescored", query(pool, 20)),
    ]
}

async fn ask(
    coordinator: &CoordinatorServiceImpl,
    query: QueryRequest,
    streamed: bool,
) -> Result<Vec<(u64, u32)>, Status> {
    let response = if streamed {
        let request = QueryStreamRequest {
            query: Some(query),
            ..Default::default()
        };
        let events = coordinator.query_stream(Request::new(request)).await?;
        let mut events = events.into_inner();
        let mut done = None;
        while let Some(event) = events.next().await {
            if let Some(query_stream_response::Payload::Completion(end)) = event?.payload {
                let failed = Status::new((end.error_code as i32).into(), end.error_message);
                done = Some(end.response.ok_or(failed)?);
            }
        }
        done.expect("the stream ended without its completion")
    } else {
        coordinator.query(Request::new(query)).await?.into_inner()
    };
    let hits = response.hits.iter();
    Ok(hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect())
}

/// Each query is asked once more for every call it makes after its first, with
/// one shard written to right before that call.
#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_vector_query() {
    let fleet = fleet().await;
    for (what, query) in queries() {
        for streamed in [false, true] {
            let before = [
                "SearchShard",
                "StreamSearch",
                "ExactVectorRescore",
                "FetchValues",
            ]
            .map(|rpc| (rpc, fleet.faults[0].calls(rpc)));
            let coordinator = &fleet.coordinator;
            ask(coordinator, query.clone(), streamed).await.unwrap();
            let made = before
                .into_iter()
                .filter(|(rpc, calls)| fleet.faults[0].calls(rpc) > *calls);
            let made: Vec<_> = made.map(|(rpc, _)| rpc).collect();
            assert!(made.contains(&"FetchValues") && made.len() >= 2, "{made:?}");
            for rpc in made {
                let case = format!("{what}, streamed {streamed}, a write before {rpc}");
                let expected = ask(coordinator, query.clone(), streamed).await.unwrap();
                assert_eq!(expected.len(), K as usize, "{case}");
                let gone = expected.iter().find(|(row, _)| *row < 1000);
                let write = overtake(fleet.nodes[0].clone(), gone.expect("a row of shard 0").0);
                fleet.faults[0].change_after(rpc, 0, write);
                let answer = ask(coordinator, query.clone(), streamed).await;
                assert!(fleet.faults[0].changed(), "{case}");
                assert_eq!(answer.expect(&case), expected, "{case}");
                let now = ask(coordinator, query.clone(), streamed).await.unwrap();
                assert_ne!(now, expected, "{case}: the write is seen afterwards");
            }
        }
    }
}

type Rows = Vec<(u64, u32, u64)>;

/// What one shard answers to every vector call that may name a version.
async fn answers(
    node: &Arc<NodeServiceImpl>,
    stats: &TermStatsResponse,
) -> Result<Vec<(String, Rows)>, Status> {
    let mut link = NodeLink::local(node.clone());
    let mut out = Vec::new();
    for (exact, collapse, filter) in [
        (false, false, ""),
        (false, true, ""),
        (true, false, ""),
        (true, true, ""),
        (false, false, "color == 'red'"),
        (true, false, "color == 'red'"),
    ] {
        let case = format!("exact {exact}, collapse {collapse}, filter {filter:?}");
        let filter = pipestream_search::cel::compile_filter(filter).unwrap();
        // The unary scan collapses quantized scores only.
        if !(exact && collapse) {
            let hits = shard_search(&mut link, stats, (exact, collapse), filter.clone()).await?;
            out.push((format!("SearchShard, {case}"), hits));
        }
        let hits = stream_search(&mut link, stats, (exact, collapse), filter).await?;
        out.push((format!("StreamSearch, {case}"), hits));
    }
    let candidate_ids: Vec<u64> = (0..ROWS as u64 + 20).collect();
    let (expected_stats_epoch, expected_stats_incarnation) =
        (stats.stats_epoch, stats.stats_incarnation.clone());
    let rescored = link
        .vector_rescore(VectorRescoreRequest {
            vector: target(),
            candidate_ids: candidate_ids.clone(),
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            expected_stats_epoch,
            expected_stats_incarnation: expected_stats_incarnation.clone(),
            as_of: stats.rows.clone(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(rescored.stats_epoch, expected_stats_epoch);
    out.push(("VectorRescore".into(), raw(&rescored.hits)));
    let exact = link
        .exact_vector_rescore(ExactVectorRescoreRequest {
            vector: target(),
            candidate_ids: candidate_ids.clone(),
            max_logical_bytes: 1 << 20,
            field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            expected_stats_epoch,
            expected_stats_incarnation: expected_stats_incarnation.clone(),
            as_of: stats.rows.clone(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(exact.stats_epoch, expected_stats_epoch);
    out.push(("ExactVectorRescore".into(), raw(&exact.hits)));
    let named = link
        .fetch_values(FetchValuesRequest {
            candidate_ids,
            include_identities: true,
            expected_stats_epoch,
            expected_stats_incarnation,
            as_of: stats.rows.clone(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(named.stats_epoch, expected_stats_epoch);
    let named = named.identities.iter().map(|row| (row.doc_id, 0, 0));
    out.push(("FetchValues".into(), named.collect()));
    Ok(out)
}

fn raw(hits: &[RawLegHit]) -> Rows {
    let mut rows: Rows = hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits(), 0))
        .collect();
    rows.sort_unstable();
    rows
}

async fn shard_search(
    link: &mut NodeLink,
    stats: &TermStatsResponse,
    (exact_fp32_scan, collapse_parents): (bool, bool),
    filter: Option<FilterExpr>,
) -> Result<Rows, Status> {
    let start = StartShardSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: target(),
        k: K,
        exact_fp32_scan,
        collapse_parents,
        filter,
        as_of: stats.rows.clone(),
        ..Default::default()
    };
    let start = SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(start)),
    };
    let mut frames = link
        .search_shard(tokio_stream::iter([start]))
        .await?
        .into_inner();
    while let Some(frame) = frames.message().await? {
        if let Some(search_shard_response::Payload::Done(done)) = frame.payload {
            let hits = done.hits.iter();
            return Ok(hits
                .map(|hit| (hit.vector_id, hit.score.to_bits(), hit.parent_id))
                .collect());
        }
    }
    panic!("the shard search ended without its answer");
}

async fn stream_search(
    link: &mut NodeLink,
    stats: &TermStatsResponse,
    (exact_fp32_scan, collapse_parents): (bool, bool),
    filter: Option<FilterExpr>,
) -> Result<Rows, Status> {
    let start = StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        vector: target(),
        exact_fp32_scan,
        collapse_parents,
        filter,
        as_of: stats.rows.clone(),
        ..Default::default()
    };
    let start = StreamSearchRequest {
        payload: Some(stream_search_request::Payload::Start(start)),
    };
    let mut frames = link
        .stream_search(tokio_stream::iter([start]))
        .await?
        .into_inner();
    let mut rows = Vec::new();
    while let Some(frame) = frames.message().await? {
        match frame.payload {
            Some(stream_search_response::Payload::Batch(batch)) => {
                let record = if collapse_parents { 20 } else { 12 };
                for hit in batch.hits.chunks_exact(record) {
                    let id = u64::from_le_bytes(hit[..8].try_into().unwrap());
                    let score = u32::from_le_bytes(hit[8..12].try_into().unwrap());
                    let parent = hit.get(12..).filter(|parent| !parent.is_empty());
                    let parent = parent.map_or(0, |p| u64::from_le_bytes(p.try_into().unwrap()));
                    rows.push((id, score, parent));
                }
            }
            Some(stream_search_response::Payload::Summary(_)) => {
                rows.sort_unstable();
                return Ok(rows);
            }
            _ => {}
        }
    }
    panic!("the stream ended without its summary");
}

async fn version(node: &Arc<NodeServiceImpl>) -> TermStatsResponse {
    let request = TermStatsRequest {
        version_only: true,
        ..Default::default()
    };
    let mut link = NodeLink::local(node.clone());
    link.term_stats(request).await.unwrap().into_inner()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_answers_every_vector_call_as_of_a_version() {
    let dir = dir::tempdir("vector-as-of");
    let node = node(0, Some(dir.as_ref())).await;
    delete(&node, vec![3, 7]).await;
    let first = version(&node).await;
    let before = answers(&node, &first).await.unwrap();

    add(&node, [target(), target()].concat(), 1 << 40).await;
    assert_eq!(answers(&node, &first).await.unwrap(), before, "rows added");

    let best: Vec<u64> = before[0].1.iter().map(|hit| hit.0).take(3).collect();
    delete(&node, best).await;
    let second = version(&node).await;
    let now = answers(&node, &second).await.unwrap();
    assert_ne!(now, before);
    assert_eq!(answers(&node, &first).await.unwrap(), before, "rows gone");

    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    add(&node, target(), 1 << 41).await;
    assert_eq!(answers(&node, &first).await.unwrap(), before, "sealed");
    assert_eq!(answers(&node, &second).await.unwrap(), now);

    let compacted = node.clone();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&CompactShardRequest::default()))
        .await
        .unwrap()
        .unwrap();
    for ended in [&first, &second] {
        let refused = answers(&node, ended).await.unwrap_err();
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
}

/// Without its documents a vector row passes no filter yet. Once they are
/// there, a filtered scan of the version before them has no right answer.
#[tokio::test(flavor = "multi_thread")]
async fn documents_that_follow_their_vectors_end_a_version_for_filters_only() {
    let node = node(0, None).await;
    let mut link = NodeLink::local(node.clone());
    let vectors = AddVectorsRequest::vectors_only(target(), DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
    let first = version(&node).await;
    let modes = (false, false);
    let red = pipestream_search::cel::compile_filter("color == 'red'").unwrap();
    let all = shard_search(&mut link, &first, modes, None).await.unwrap();
    assert_eq!(all[0].0, ROWS as u64);
    let filtered = shard_search(&mut link, &first, modes, red.clone()).await;
    assert!(filtered.unwrap().iter().all(|hit| hit.0 != ROWS as u64));

    let document = AddDocumentsRequest {
        text: "late".into(),
        analysis: Some(body_spec()),
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([document]))
        .await
        .unwrap();
    let again = shard_search(&mut link, &first, modes, None).await.unwrap();
    assert_eq!(again, all);
    let refused = shard_search(&mut link, &first, modes, red).await;
    assert!(is_stale_stats_epoch(&refused.unwrap_err()));
}
