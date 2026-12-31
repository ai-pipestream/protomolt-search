//! A search that turns floor pruning on without naming a mode runs
//! SEEDED_CAP and says so; one that asks for no pruning prunes nothing.

use super::seeded_cap::{coordinator, fleet, query_vector, seeded_request, K};
use super::*;
use common::faulty_node::Faults;
use pipestream_search::coordinator::{CoordinatorServiceImpl, RequestFilters, StreamFanoutResult};
use pipestream_search::pb::{FloorPruneMode, FloorPruneModeChoice, SearchRequest, SearchResponse};

async fn search(coordinator: &CoordinatorServiceImpl, ask: SearchRequest) -> SearchResponse {
    let answer = coordinator.search(Request::new(ask)).await;
    answer.unwrap().into_inner()
}

fn rows(answer: &SearchResponse) -> Vec<(u64, u32)> {
    let hits = answer.hits.iter();
    hits.map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

/// `floor_prune = true` alone, and a greediness or a clamp alone, run the
/// seeded cap: the answer names it, is the one a request naming SEEDED_CAP
/// gets, and is the same on every run, unary or streamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pruning_without_a_mode_runs_the_seeded_cap() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    for stream_hnsw in [false, true] {
        let coordinator = coordinator(&addrs).with_stream_hnsw(stream_hnsw);
        for q in 0..4 {
            let named = seeded_request(&query_vector(q), None);
            let want = search(&coordinator, named.clone()).await;
            let unnamed = SearchRequest {
                floor_prune_mode: FloorPruneMode::Unspecified as i32,
                ..named.clone()
            };
            let greedy = SearchRequest {
                floor_prune: None,
                floor_greediness_ppm: Some(1_000_000),
                ..unnamed.clone()
            };
            let clamped = SearchRequest {
                floor_prune: None,
                floor_clamp_min: Some(1),
                ..unnamed.clone()
            };
            let named_greedy = SearchRequest {
                floor_greediness_ppm: Some(1_000_000),
                ..named.clone()
            };
            let greedy_want = search(&coordinator, named_greedy).await;
            for (ask, want) in [(unnamed, &want), (greedy, &greedy_want), (clamped, &want)] {
                for run in 0..3 {
                    let answer = search(&coordinator, ask.clone()).await;
                    let case = format!("stream {stream_hnsw} q{q} run {run}");
                    assert_eq!(
                        answer.floor_prune_mode(),
                        FloorPruneMode::SeededCap,
                        "{case}"
                    );
                    let choice = answer.floor_prune_mode_choice();
                    assert_eq!(choice, FloorPruneModeChoice::Default, "{case}");
                    assert_eq!(answer.hits.len(), K as usize, "{case}");
                    if ask.floor_clamp_min.is_none() {
                        assert_eq!(rows(&answer), rows(want), "{case}");
                    }
                }
            }
            assert_eq!(want.floor_prune_mode_choice(), FloorPruneModeChoice::Named);
        }
    }
}

/// A request that asks for no pruning names no mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_without_pruning_names_no_mode() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let coordinator = coordinator(&addrs);
    let ask = SearchRequest {
        floor_prune: None,
        floor_prune_mode: FloorPruneMode::Unspecified as i32,
        ..seeded_request(&query_vector(1), None)
    };
    let answer = search(&coordinator, ask).await;
    assert_eq!(answer.floor_prune_mode(), FloorPruneMode::Unspecified);
    assert_eq!(
        answer.floor_prune_mode_choice(),
        FloorPruneModeChoice::Unspecified
    );
    assert_eq!(answer.shards_floor_pruned, 0);
}

/// A streamed fan-out pruned by a greediness alone prunes as one with
/// `floor_prune = true` said: neither widens together, and both return the
/// same rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_spellings_of_pruning_stream_the_same_rows() {
    let faults = Faults::default();
    let (addrs, _handles) = fleet(&faults).await;
    let coordinator = coordinator(&addrs);
    let greedy = RequestFilters {
        floor_k: Some(K),
        floor_greediness_ppm: Some(1_000_000),
        floor_clamp_min: Some(1),
        ..Default::default()
    };
    let said = RequestFilters {
        floor_prune: Some(true),
        ..greedy.clone()
    };
    for q in 0..8 {
        let v = query_vector(q);
        let id = format!("spelled-{q}");
        let a = coordinator
            .fanout_stream_search(&id, &v, K, None, &greedy)
            .await;
        let b = coordinator
            .fanout_stream_search(&id, &v, K, None, &said)
            .await;
        let ids = |r: &StreamFanoutResult| r.hits.iter().map(|h| h.vector_id).collect::<Vec<_>>();
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(ids(&a), ids(&b), "q{q}");
        let widened = |r: &StreamFanoutResult| r.summaries.iter().any(|s| s.widening.is_some());
        assert!(
            !widened(&a) && !widened(&b),
            "q{q}: pruned streams widen alone"
        );
    }
}
