//! A hybrid search with pruning on runs its vector leg LOCAL_ONLY, whatever
//! a plain search does by default: the fusion legs ask for no identities, and
//! a seeded pass needs them.

use super::seeded_cap::identified_coordinator;
use super::widen_together::{ask, shard};
use super::*;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{FusionMode, HybridLegOptions, HybridSearchRequest};

fn hybrid(mode: FusionMode, prune: Option<bool>, greediness: Option<u32>) -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        text: "seeded doc".into(),
        vector: ask(1, 20).vector,
        k: 20,
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k: 64,
            ..Default::default()
        }),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        floor_prune: prune,
        floor_greediness_ppm: greediness,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_with_pruning_runs_without_a_seeded_pass() {
    let mut shards = Vec::new();
    for at in 0..2 {
        shards.push(shard("hybrid_prune", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    for streams in [true, false] {
        let coordinator = identified_coordinator(addrs.clone()).with_stream_search(streams);
        for mode in [
            FusionMode::GlobalRank,
            FusionMode::ScoreBlend,
            FusionMode::TwoLevel,
        ] {
            let plain = coordinator.hybrid_search(Request::new(hybrid(mode, None, None)));
            let plain = plain.await.unwrap().into_inner();
            assert_eq!(plain.hits.len(), 20, "{mode:?}");
            for (prune, greediness) in [(Some(true), None), (None, Some(500_000))] {
                let pruned = hybrid(mode, prune, greediness);
                let answer = coordinator.hybrid_search(Request::new(pruned)).await;
                let at = format!("{mode:?} streams={streams} {prune:?} {greediness:?}");
                let answer = answer.unwrap_or_else(|e| panic!("{at}: {e}")).into_inner();
                assert_eq!(answer.hits.len(), 20, "{at}");
            }
        }
    }
}
