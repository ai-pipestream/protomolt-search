//! A child of a relay is written to, and the filter rules it out.

use super::hybrid::hybrid;
use super::hybrid_shards::placed_over;
use super::ruled_out_down::{below_a_relay_of, SOON};
use super::*;

async fn scores(service: &CoordinatorServiceImpl, mode: FusionMode) -> Vec<(u64, u32)> {
    let search = HybridSearchRequest {
        filter: "color == 'blue'".into(),
        ..hybrid(mode)
    };
    let answer = service.hybrid_search(Request::new(search)).await;
    let answer = answer.unwrap().into_inner();
    let fused = answer.hits.iter();
    let fused = fused.map(|hit| (hit.doc_id, hit.bm25_score.to_bits()));
    let ranked = answer.cascade_hits.iter();
    let ranked = ranked.map(|hit| (hit.doc_id, hit.bm25_score.to_bits()));
    fused.chain(ranked).collect()
}

/// Its rows count in every score. The relay asks it for its version, and a search that
/// went by remembered counts is the last one to do so.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_to_a_ruled_out_child_changes_the_scores_of_the_searches_that_follow() {
    for mode in [
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::Cascade,
    ] {
        let rows = ROWS as u64;
        let (red, blue) = (node(0, None).await, node(rows, None).await);
        let links = [&red, &blue].map(|node| NodeLink::local(node.clone()));
        let service = below_a_relay_of(placed_over(&links), SOON).await;
        let before = scores(&service, mode).await;
        assert!(!before.is_empty(), "{mode:?}");
        assert_eq!(scores(&service, mode).await, before, "{mode:?}");
        delete(&red, (0..rows / 2).collect()).await;
        let fresh = below_a_relay_of(placed_over(&links), SOON).await;
        let after = scores(&fresh, mode).await;
        assert_ne!(after, before, "{mode:?}: the write is in no score");
        scores(&service, mode).await;
        assert_eq!(scores(&service, mode).await, after, "{mode:?}");
    }
}
