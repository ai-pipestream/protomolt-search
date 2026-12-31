//! Streaming is the default transport of a single dense leaf
//! (`--stream-search`). A streamed search returns what the unary fan-out
//! returns, bit for bit, on shards past turbovec's 32,768-row bit-plane
//! threshold, and both equal an exhaustive monolithic reference. A request
//! whose plan needs a technique only the unary route has (staged selection,
//! or a policy point measured unary) still runs unary on a streaming
//! coordinator, returns what a unary coordinator returns, and its receipt
//! names why it did not stream.

mod common;

use common::policy::staged_policy;
use common::{dense_query_request, fit_calibration, monolithic_topk, start_node, unit_vectors};
use common::{Cluster, DIM};
use pipestream_search::coordinator::{dense_policy_drifts, CoordinatorServiceImpl};
use pipestream_search::harness::{fake_ann, seeded_index, stated_embedding, TEST_MODEL};
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{
    AddVectorsRequest, DenseExecutionMode as Mode, DenseExecutionOutcome, DenseExecutionShape,
    DenseTechnique, DenseUnaryReason, QueryRequest, QueryResponse, SearchRequest,
};
use tonic::Request;

/// Past `PLANES_MIN_VECTORS` (32,768), where turbovec's own small-k unary
/// search is staged and approximate, so an exhaustive answer is not free.
const ROWS_PER_SHARD: usize = 33_000;
const STAGED_DIM: usize = 32;

fn search_request(vector: &[f32], k: u32, staged_selection: bool) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k,
        vector: vector.to_vec(),
        staged_selection,
        ..Default::default()
    }
}

async fn searched(coordinator: &CoordinatorServiceImpl, request: SearchRequest) -> Vec<(u64, u32)> {
    let response = coordinator
        .search(Request::new(request))
        .await
        .unwrap()
        .into_inner();
    response
        .hits
        .iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

async fn queried(coordinator: &CoordinatorServiceImpl, request: QueryRequest) -> QueryResponse {
    coordinator
        .query(Request::new(request))
        .await
        .unwrap()
        .into_inner()
}

fn hit_bits(response: &QueryResponse) -> Vec<(u64, u32)> {
    response
        .hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits()))
        .collect()
}

fn receipt(response: &QueryResponse) -> &DenseExecutionOutcome {
    response.dense_execution.as_ref().expect("a dense receipt")
}

fn assert_transport(
    outcome: &DenseExecutionOutcome,
    shape: DenseExecutionShape,
    reason: DenseUnaryReason,
) {
    assert_eq!(outcome.shape(), shape, "{outcome:?}");
    assert_eq!(outcome.unary_reason(), reason, "{outcome:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streamed_and_unary_vector_search_agree_bit_for_bit_past_the_bit_plane_threshold() {
    let cluster = Cluster::start_sharded(2 * ROWS_PER_SHARD, 2, 8, true).await;
    let unary = CoordinatorServiceImpl::new(cluster.node_addrs.clone()).with_stream_search(false);
    let streaming = unary.clone().with_stream_search(true);
    let queries = unit_vectors(3, DIM, 0x57E4_0001);
    for query in queries.chunks(DIM) {
        for k in [10u32, 1_000] {
            let reference = monolithic_topk(&cluster.monolithic, query, k as usize);
            let plain = search_request(query, k, false);
            assert_eq!(
                searched(&unary, plain.clone()).await,
                reference,
                "unary k={k}"
            );
            assert_eq!(
                searched(&streaming, plain).await,
                reference,
                "streamed k={k}"
            );
            for mode in [Mode::Exhaustive, Mode::Auto] {
                let request = || dense_query_request(k, "vec", query.to_vec(), mode as i32);
                let from_unary = queried(&unary, request()).await;
                let from_stream = queried(&streaming, request()).await;
                assert_eq!(
                    hit_bits(&from_stream),
                    hit_bits(&from_unary),
                    "{mode:?} k={k}"
                );
                assert_eq!(hit_bits(&from_stream).len(), k as usize);
                assert_transport(
                    receipt(&from_unary),
                    DenseExecutionShape::Unary,
                    DenseUnaryReason::StreamingDisabled,
                );
                assert_transport(
                    receipt(&from_stream),
                    DenseExecutionShape::Streaming,
                    DenseUnaryReason::Unspecified,
                );
            }
        }
    }
    cluster.shutdown().await;
}

/// One shard whose provider advertises staged selection on any host.
async fn staged_coordinators() -> (CoordinatorServiceImpl, CoordinatorServiceImpl, Vec<f32>) {
    let corpus = unit_vectors(256, STAGED_DIM, 0x57E4_1001);
    let (shift, scale) = fit_calibration(STAGED_DIM, 4, &corpus);
    let index = fake_ann::fake_staged_index(seeded_index(STAGED_DIM, 4, &shift, &scale));
    let (addr, _handle) = start_node(index, stated_embedding(TEST_MODEL, STAGED_DIM)).await;
    let client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter([AddVectorsRequest::vectors_only(
            corpus,
            STAGED_DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    let unary = CoordinatorServiceImpl::new(vec![addr])
        .with_topology_generation(3)
        .with_stream_search(false);
    let streaming = unary.clone().with_stream_search(true);
    (unary, streaming, unit_vectors(1, STAGED_DIM, 0x57E4_1002))
}

fn dense(vector: &[f32], k: u32, mode: Mode) -> QueryRequest {
    dense_query_request(k, "vec", vector.to_vec(), mode as i32)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_staged_selection_runs_unary_on_a_streaming_coordinator_and_says_why() {
    let (unary, streaming, query) = staged_coordinators().await;
    let from_unary = queried(&unary, dense(&query, 10, Mode::Balanced)).await;
    let from_stream = queried(&streaming, dense(&query, 10, Mode::Balanced)).await;
    assert_eq!(hit_bits(&from_stream), hit_bits(&from_unary));
    for response in [&from_unary, &from_stream] {
        let outcome = receipt(response);
        assert_eq!(outcome.resolved_mode, Mode::Balanced as i32);
        assert_eq!(
            outcome.techniques[0].technique,
            DenseTechnique::BitplaneStaged as i32
        );
    }
    assert_transport(
        receipt(&from_stream),
        DenseExecutionShape::Unary,
        DenseUnaryReason::StagedSelection,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raw_staged_search_runs_unary_on_a_streaming_coordinator() {
    let (unary, streaming, query) = staged_coordinators().await;
    let staged = search_request(&query, 10, true);
    let from_unary = searched(&unary, staged.clone()).await;
    assert_eq!(from_unary.len(), 10);
    assert_eq!(searched(&streaming, staged).await, from_unary);
    // A plain search on the same coordinator still streams and is exact.
    let plain = search_request(&query, 10, false);
    assert_eq!(
        searched(&streaming, plain.clone()).await,
        searched(&unary, plain).await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_policy_point_measured_unary_still_serves_auto_on_a_streaming_coordinator() {
    let (unary, streaming, query) = staged_coordinators().await;
    let live = unary.live_dense_identity().await.unwrap();
    let policy = staged_policy(&live, 10, 24, 32);
    let unary = unary.with_dense_execution_policy(policy.clone());
    let streaming = streaming.with_dense_execution_policy(policy);
    let from_unary = queried(&unary, dense(&query, 10, Mode::Auto)).await;
    let from_stream = queried(&streaming, dense(&query, 10, Mode::Auto)).await;
    assert_eq!(hit_bits(&from_stream), hit_bits(&from_unary));
    for response in [&from_unary, &from_stream] {
        let outcome = receipt(response);
        assert!(outcome.policy_qualified, "{}", outcome.fallback_reason);
        assert_eq!(outcome.candidate_depth, 24);
    }
    assert_transport(
        receipt(&from_stream),
        DenseExecutionShape::Unary,
        DenseUnaryReason::UnaryPolicyPoint,
    );
    assert_eq!(dense_policy_drifts(&streaming), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exhaustive_request_streams_on_a_staged_fleet() {
    let (unary, streaming, query) = staged_coordinators().await;
    let from_unary = queried(&unary, dense(&query, 10, Mode::Exhaustive)).await;
    let from_stream = queried(&streaming, dense(&query, 10, Mode::Exhaustive)).await;
    assert_eq!(hit_bits(&from_stream), hit_bits(&from_unary));
    assert_transport(
        receipt(&from_stream),
        DenseExecutionShape::Streaming,
        DenseUnaryReason::Unspecified,
    );
}
