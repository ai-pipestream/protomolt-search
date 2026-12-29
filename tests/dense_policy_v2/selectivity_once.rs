//! An `AUTO` request that is planned for the streamed route and then for the
//! unary one measures its filter once, and counts a drifted policy once.

use std::sync::Arc;

use super::selectivity_bitmaps::{
    court_filtered_auto, local_selective_node, selectivity_band_policy,
};
use super::*;
use common::faulty_node::{serve_faulty, Faults};
use pipestream_search::dense_policy::selectivity_ppm;
use pipestream_search::pb::DenseUnaryReason;

const VEC_ROWS: usize = 13;
const SPAN: usize = 20;
const MEASUREMENTS: [&str; 2] = ["ResolveVectorBitmap", "ResolveFilterBitmap"];

/// Two shards that count the calls they get, behind a coordinator that
/// streams.
pub(super) async fn counted_fleet(seed: u64) -> (ShardFleet, Vec<Faults>) {
    let corpus = unit_vectors(2 * VEC_ROWS, DIM, seed);
    let (mut addrs, mut handles, mut calls) = (Vec::new(), Vec::new(), Vec::new());
    for (shard, slice) in corpus.chunks(VEC_ROWS * DIM).enumerate() {
        // A graph can also score every admitted row, which the plan that
        // no policy point covers needs.
        let mut index = graph_index();
        index.add(slice, DIM).unwrap();
        let node = local_selective_node(shard, SPAN, VEC_ROWS, index, slice);
        let node = Arc::try_unwrap(node).unwrap_or_else(|_| panic!("the node is shared"));
        let counted = Faults::default();
        let (addr, handle) = serve_faulty(node, counted.clone()).await;
        addrs.push(addr);
        handles.push(handle);
        calls.push(counted);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(GENERATION)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let fleet = ShardFleet {
        coordinator,
        addrs,
        handles,
        _dirs: Vec::new(),
    };
    (fleet, calls)
}

fn measured(calls: &[Faults]) -> Vec<[usize; 2]> {
    let per_shard = |shard: &Faults| MEASUREMENTS.map(|rpc| shard.calls(rpc));
    calls.iter().map(per_shard).collect()
}

/// The rows of `court == 'ca9'` among the vectors: 0, 3, 6, 9, 12 on the
/// first shard, 21, 24, 27, 30 on the second.
const CA9_ROWS: u64 = 9;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_planned_for_both_routes_measures_its_filter_once() {
    let (fleet, calls) = counted_fleet(0x4A5E_A001).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let ppm = selectivity_ppm(CA9_ROWS, live.corpus_rows);
    let vector = unit_vectors(1, DIM, 0x4A5E_A002);
    // The policy's points are all unary. The first covers the filter, so the
    // unary plan qualifies; the second does not, so neither plan does.
    for (band, qualified) in [(ppm, true), (ppm + 1, false)] {
        let coordinator =
            fleet
                .coordinator
                .clone()
                .with_dense_execution_policy(selectivity_band_policy(
                    &live,
                    DenseScorePrecision::Fp32,
                    &[(band, 6)],
                ));
        let before = measured(&calls);
        let outcome = run_query(&coordinator, court_filtered_auto(&vector))
            .await
            .dense_execution
            .unwrap();
        assert_eq!(
            outcome.policy_qualified, qualified,
            "{}",
            outcome.fallback_reason
        );
        if qualified {
            assert_eq!(outcome.filter_selectivity_ppm, ppm);
        } else {
            let named = format!("at selectivity {ppm} ppm");
            assert!(
                outcome.fallback_reason.contains(&named),
                "{}",
                outcome.fallback_reason
            );
        }
        let (shape, reason) = if qualified {
            (
                DenseExecutionShape::Unary,
                DenseUnaryReason::UnaryPolicyPoint,
            )
        } else {
            (
                DenseExecutionShape::Streaming,
                DenseUnaryReason::Unspecified,
            )
        };
        assert_eq!(outcome.shape(), shape, "qualified={qualified}");
        assert_eq!(outcome.unary_reason(), reason, "qualified={qualified}");
        let once: Vec<_> = before.iter().map(|shard| shard.map(|n| n + 1)).collect();
        assert_eq!(measured(&calls), once, "qualified={qualified}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drifted_policy_counts_one_drift_per_streamed_request() {
    let (fleet, calls) = counted_fleet(0x4A5E_A003).await;
    let mut drifted = fleet.coordinator.live_dense_identity().await.unwrap();
    let ppm = selectivity_ppm(CA9_ROWS, drifted.corpus_rows);
    drifted.scoring_fingerprint = "another-score-space".into();
    let coordinator =
        fleet
            .coordinator
            .clone()
            .with_dense_execution_policy(selectivity_band_policy(
                &drifted,
                DenseScorePrecision::Fp32,
                &[(ppm, 6)],
            ));
    let vector = unit_vectors(1, DIM, 0x4A5E_A004);
    for request in 1..=2 {
        let outcome = run_query(&coordinator, court_filtered_auto(&vector))
            .await
            .dense_execution
            .unwrap();
        assert!(!outcome.policy_qualified);
        assert!(outcome.fallback_reason.contains("scoring_fingerprint"));
        assert_eq!(outcome.shape(), DenseExecutionShape::Streaming);
        assert_eq!(dense_policy_drifts(&coordinator), request);
    }
    // A policy that no longer describes the corpus needs no selectivity.
    assert_eq!(measured(&calls), [[0, 0], [0, 0]]);
}
