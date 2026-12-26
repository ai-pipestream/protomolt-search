//! Deleted rows under the clustered vector provider, which holds no
//! tombstones: the coordinator tells it which rows are live, so its answers
//! match those of the shards' own vectors over the same fleet.

use super::clustered_loss::clustered_service;
use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::link::NodeLink;
use pipestream_search::pb::{DocumentChunkOrder, DocumentMode, FilterBitmapRequest};

const K: u32 = 3;
const MODES: [FusionMode; 5] = [
    FusionMode::GlobalRank,
    FusionMode::TwoLevel,
    FusionMode::Cascade,
    FusionMode::ScoreBlend,
    FusionMode::Decomposed,
];

async fn clustered(fleet: &FaultyFleet) -> CoordinatorServiceImpl {
    fleet.coordinator().with_clustered_turbovec(
        ClusteredTurboVecBackend::in_process(clustered_service().await),
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
    )
}

async fn delete(mut node: NodeLink, doc_ids: Vec<u64>) {
    let count = doc_ids.len() as u64;
    let request = DeleteDocumentsRequest {
        doc_ids,
        ..Default::default()
    };
    let answer = node.delete_documents(request).await.unwrap().into_inner();
    assert_eq!(answer.deleted, count);
}

fn search_request(fleet: &FaultyFleet, filter: &str, collapse_parents: bool) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        request_id: "clustered-deletes".into(),
        vector: fleet.qvec.clone(),
        k: K,
        filter: filter.into(),
        collapse_parents,
        ..Default::default()
    }
}

fn dense_query(fleet: &FaultyFleet) -> QueryRequest {
    let balanced = DenseExecutionMode::Balanced as i32;
    QueryRequest {
        k: K,
        selection: Some(common::dense_selection(
            "vec",
            fleet.qvec.clone(),
            balanced,
            0,
        )),
        ..Default::default()
    }
}

fn document_query(fleet: &FaultyFleet) -> QueryRequest {
    QueryRequest {
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            ..Default::default()
        }),
        document: Some(DocumentMode {
            max_chunks_per_document: 4,
            chunk_order: DocumentChunkOrder::Score as i32,
        }),
        ..dense_query(fleet)
    }
}

/// The rows of a query's groups, or of its hits when it has no groups.
fn query_rows(response: &QueryResponse) -> Vec<(u64, u32)> {
    let grouped = response.groups.iter().flat_map(|group| &group.hits);
    let mut rows: Vec<_> = grouped
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect();
    if rows.is_empty() {
        rows = fixtures::rows(response);
    }
    rows
}

async fn hybrid_rows(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
    filter: &str,
    mode: FusionMode,
) -> Vec<(u64, u32)> {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: K,
        filter: filter.into(),
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k: K,
            vector_weight: Some(1.0),
            bm25_weight: Some(1.0),
            rrf_k: 60.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    let response = coordinator.hybrid_search(Request::new(request)).await;
    let response = response.unwrap().into_inner();
    let cascade = response.cascade_hits.iter();
    let cascade = cascade.map(|hit| (hit.doc_id, hit.vector_score.to_bits()));
    let fused = response.hits.iter();
    let fused = fused.map(|hit| (hit.doc_id, hit.fused_score.to_bits()));
    cascade.chain(fused).collect()
}

/// Every read the clustered backend serves, by name, with its rows.
async fn every_read(
    coordinator: &CoordinatorServiceImpl,
    fleet: &FaultyFleet,
) -> Vec<(String, Vec<(u64, u32)>)> {
    let mut reads = Vec::new();
    for filter in ["", "year >= 0"] {
        for collapse in [false, true] {
            let request = Request::new(search_request(fleet, filter, collapse));
            let hits = coordinator.search(request).await.unwrap().into_inner().hits;
            let rows = hits.iter().map(|hit| (hit.vector_id, hit.score.to_bits()));
            reads.push((
                format!("Search {filter:?} collapse {collapse}"),
                rows.collect(),
            ));
        }
        for mode in MODES {
            let rows = hybrid_rows(coordinator, fleet, filter, mode).await;
            reads.push((format!("HybridSearch {filter:?} {mode:?}"), rows));
        }
    }
    for (name, request) in [
        ("Query", dense_query(fleet)),
        ("Query documents", document_query(fleet)),
    ] {
        let unary = query(coordinator, request.clone()).await.unwrap();
        reads.push((name.into(), query_rows(&unary)));
        let events = streamed_query(coordinator, Some(request)).await;
        let (_, done) = stream_parts(&events);
        let streamed = done.response.as_ref().expect("a complete stream");
        reads.push((format!("{name} streamed"), query_rows(streamed)));
    }
    reads
}

/// Every read equals the same read over the shards' own vectors, and shows
/// no row of `deleted`.
async fn assert_reads_leave_out(fleet: &FaultyFleet, deleted: &[u64]) {
    let got = every_read(&clustered(fleet).await, fleet).await;
    let want = every_read(&fleet.coordinator(), fleet).await;
    for ((name, got), (_, want)) in got.into_iter().zip(want) {
        assert!(!got.is_empty(), "{name}, {deleted:?} deleted");
        assert_eq!(got, want, "{name}, {deleted:?} deleted");
        let shown = got.iter().any(|(id, _)| deleted.contains(id));
        assert!(!shown, "{name} shows one of {deleted:?}: {got:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clustered_reads_leave_out_deleted_rows() {
    let fleet = FaultyFleet::start().await;
    assert_reads_leave_out(&fleet, &[]).await;
    // Document 0 is the query's own vector, so a read that ignores the
    // delete shows it first. Its parent keeps document 1.
    delete(fleet.node(0), vec![0]).await;
    delete(fleet.node(1), vec![5]).await;
    assert_reads_leave_out(&fleet, &[0, 5]).await;
}

/// An empty list of live rows admits none of the shard; it is not the
/// absence of a filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_with_every_row_deleted_shows_none() {
    let fleet = FaultyFleet::start().await;
    let shard_0: Vec<u64> = (0..SHARD_DOCS as u64).collect();
    delete(fleet.node(0), shard_0.clone()).await;
    assert_reads_leave_out(&fleet, &shard_0).await;

    delete(fleet.node(1), (SHARD_DOCS as u64..N_DOCS as u64).collect()).await;
    let coordinator = clustered(&fleet).await;
    for collapse in [false, true] {
        let request = Request::new(search_request(&fleet, "", collapse));
        let response = coordinator.search(request).await.unwrap().into_inner();
        assert_eq!(response.hits, [], "collapse {collapse}");
    }
}

/// A delete between the count of deleted rows and the read of the live ones
/// is seen by the read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_before_the_live_rows_are_read_is_left_out() {
    let fleet = FaultyFleet::start().await;
    delete(fleet.node(1), vec![5]).await;
    let coordinator = clustered(&fleet).await;
    let late = delete(fleet.node(0), vec![0]);
    fleet
        .shard_0_calls
        .change_after("ResolveFilterBitmap", 0, late);
    let request = Request::new(search_request(&fleet, "", false));
    let hits = coordinator.search(request).await.unwrap().into_inner().hits;
    assert!(fleet.shard_0_calls.changed());
    assert!(hits.iter().all(|hit| hit.vector_id != 0), "{hits:?}");
}

/// A delete after the live rows were read, and before the answer is
/// certified, fails a `Query`: its rows are of no version it can name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_after_the_live_rows_are_read_fails_the_query() {
    let fleet = FaultyFleet::start().await;
    let coordinator = clustered(&fleet).await;
    // The first version read pins the query, the second certifies it.
    let late = delete(fleet.node(0), vec![0]);
    fleet.shard_0_calls.change_after("TermStats", 1, late);
    let refused = query(&coordinator, dense_query(&fleet)).await.unwrap_err();
    assert!(fleet.shard_0_calls.changed());
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let after = query(&coordinator, dense_query(&fleet)).await.unwrap();
    assert!(after.hits.iter().all(|hit| hit.doc_id != 0));
}

/// A shard may hold vectors and no documents. Its live rows are members of
/// the bitmap a request without a filter resolves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_of_vectors_alone_lists_its_live_rows() {
    let (shift, scale) = fit_calibration(DIM, 4, &fleet_corpus());
    let (addr, _node) = start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut node = NodeServiceClient::connect(addr).await.unwrap();
    node.configure_vector_backend(pipestream_search::harness::embedded_backend_request(
        DIM, 4, &shift, &scale,
    ))
    .await
    .unwrap();
    let vectors = AddVectorsRequest::vectors_only(
        fleet_corpus(),
        DIM as u32,
        pipestream_search::harness::TEST_MODEL,
    );
    node.add_vectors(tokio_stream::iter([vectors]))
        .await
        .unwrap();
    let request = DeleteDocumentsRequest {
        doc_ids: vec![2],
        ..Default::default()
    };
    node.delete_documents(request).await.unwrap();
    let bitmap = node.resolve_filter_bitmap(FilterBitmapRequest::default());
    let bitmap = bitmap.await.unwrap().into_inner();
    assert_eq!(bitmap.label_count, N_DOCS as u64);
    assert_eq!(bitmap.bits, [0b1111_1011]);
}

/// A row deleted after the live rows were read and before its parent is, is
/// left out of a collapsed `Search`. The delete does not fail the search, as
/// it does not over the shards' own vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_before_the_parents_are_read_does_not_fail_a_collapse() {
    let fleet = FaultyFleet::start().await;
    let coordinator = clustered(&fleet).await;
    let late = delete(fleet.node(0), vec![0]);
    fleet.shard_0_calls.change_after("ResolveParents", 0, late);
    let request = Request::new(search_request(&fleet, "", true));
    let answer = coordinator.search(request).await;
    assert!(fleet.shard_0_calls.changed());
    let hits = answer.unwrap().into_inner().hits;
    assert_eq!(hits.len(), K as usize);
    assert!(hits.iter().all(|hit| hit.vector_id != 0), "{hits:?}");
}
