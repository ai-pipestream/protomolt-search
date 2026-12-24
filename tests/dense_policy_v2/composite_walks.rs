//! The vector leg of a fused hybrid over HNSW shards streams only where walks
//! do (`--stream-hnsw`), or where the plan chose the stream itself.

use super::composite_shapes::{composite_request, streaming_walk_policy};
use super::selectivity_once::counted_fleet;
use super::*;
use common::faulty_node::Faults;
use pipestream_search::pb::{
    selection_score_strategy::Strategy, BlendScore, DenseUnaryReason, FusionMode, HybridLegOptions,
    HybridSearchRequest, RrfScore,
};

const K: u32 = 5;

/// The streams each shard was asked to open so far.
fn streams(calls: &[Faults]) -> Vec<usize> {
    calls
        .iter()
        .map(|shard| shard.calls("StreamSearch"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_streams_its_walk_only_where_walks_stream() {
    let (fleet, calls) = counted_fleet(0x4A5E_B001).await;
    let vector = unit_vectors(1, DIM, 0x4A5E_B002);
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let request = |enumerate_all| HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "appellate review".into(),
            vector: vector.clone(),
            k: K,
            analysis: Some(body_spec()),
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                ..Default::default()
            }),
            enumerate_all,
            ..Default::default()
        };
        let mut answers = Vec::new();
        for (stream_hnsw, enumerate_all, opened) in
            [(true, false, 1), (false, false, 0), (false, true, 1)]
        {
            let coordinator = fleet.coordinator.clone().with_stream_hnsw(stream_hnsw);
            let before = streams(&calls);
            let asked = Request::new(request(enumerate_all));
            let answer = coordinator.hybrid_search(asked).await.unwrap().into_inner();
            let case = format!("{mode:?} stream_hnsw={stream_hnsw} all={enumerate_all}");
            let want: Vec<usize> = before.iter().map(|n| n + opened).collect();
            assert_eq!(streams(&calls), want, "{case}");
            assert_eq!(answer.hits.len(), K as usize, "{case}");
            answers.push(answer.hits);
        }
        assert_eq!(answers[0], answers[1], "{mode:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_composite_query_runs_its_walk_over_the_transport_of_its_receipt() {
    let (fleet, calls) = counted_fleet(0x4A5E_B003).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let vector = unit_vectors(1, DIM, 0x4A5E_B004);
    let coordinator = (fleet.coordinator.clone())
        .with_stream_hnsw(false)
        .with_dense_execution_policy(streaming_walk_policy(&live, K, 24));
    let unary = (DenseExecutionShape::Unary, DenseUnaryReason::HnswWalk);
    let streamed = (
        DenseExecutionShape::Streaming,
        DenseUnaryReason::Unspecified,
    );
    for strategy in [
        Strategy::Rrf(RrfScore::default()),
        Strategy::ScoreBlend(BlendScore::default()),
    ] {
        // Only the streamed walk was measured, so AUTO takes it from there.
        for (mode, ran, opened) in [
            (DenseExecutionMode::Balanced, unary, 0),
            (DenseExecutionMode::Exhaustive, streamed, 1),
            (DenseExecutionMode::Auto, streamed, 1),
        ] {
            let before = streams(&calls);
            let request = composite_request(&vector, K, mode, strategy.clone());
            let receipt = run_query(&coordinator, request).await.dense_execution;
            let receipt = receipt.unwrap();
            let case = format!("{strategy:?} {mode:?}");
            assert_eq!((receipt.shape(), receipt.unary_reason()), ran, "{case}");
            assert_eq!(receipt.policy_qualified, mode == DenseExecutionMode::Auto);
            let want: Vec<usize> = before.iter().map(|n| n + opened).collect();
            assert_eq!(streams(&calls), want, "{case}");
        }
    }
}
