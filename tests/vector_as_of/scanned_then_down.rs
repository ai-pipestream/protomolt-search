//! A shard is scanned under remembered statistics, gives the pool no row, and
//! goes away before it has said whether its counts still hold. The rows of the
//! other shards may then not be ranked by the old counts.

use super::hybrid::{ask, cold_over, hybrid, Answer};
use super::hybrid_shards::{one, relayed};
use super::*;

#[derive(Clone, Copy, Debug)]
enum Away {
    /// Every call is refused from the first one of this RPC on.
    Down(&'static str),
    /// The calls that score or tell the version are never answered.
    Silent,
}

/// What a search finds when shard 0 changed since its counts were remembered
/// and is then `away`, beside the answers from before and after the change.
async fn case(relay: bool, mode: FusionMode, away: Away) -> [Result<Answer, Status>; 3] {
    let fleet = fleet().await;
    one(&fleet.nodes[1], "apple", target()).await;
    one(&fleet.nodes[1], "pear", target()).await;
    one(&fleet.nodes[0], "apple pear", target()).await;
    let mut links = fleet.links.clone();
    if relay {
        links[0] = relayed(&links[0]).await;
    }
    let search = HybridSearchRequest {
        text: "apple pear".into(),
        k: 2,
        shard_timeout_ms: Some(1_000),
        ..hybrid(mode)
    };
    let remembering = cold_over(&links, false);
    let before = ask(&remembering, &search).await;
    delete(&fleet.nodes[0], vec![ROWS as u64]).await;
    for seed in 0..30 {
        let vector = unit_vectors(1, DIM, 1000 + seed);
        one(&fleet.nodes[0], "apple", vector).await;
    }
    let now = ask(&cold_over(&links, false), &search).await;
    match away {
        Away::Down(rpc) => fleet.faults[0].go_down_at(rpc, tonic::Code::Unavailable),
        Away::Silent => {
            fleet.faults[0].hang("Bm25Rescore");
            fleet.faults[0].hang("TermStats");
        }
    }
    [before, now, ask(&remembering, &search).await]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_that_was_scanned_is_not_done_without() {
    let away = ["SearchShard", "Bm25Rescore", "TermStats"].map(Away::Down);
    for relay in [false, true] {
        for mode in [FusionMode::Cascade, FusionMode::Decomposed] {
            for away in away.into_iter().chain([Away::Silent]) {
                let case_of = format!("relay {relay}, {mode:?}, {away:?}");
                let [before, now, found] = case(relay, mode, away).await;
                let (before, now) = (before.unwrap(), now.unwrap());
                assert_ne!(before, now, "{case_of}");
                if let Ok(found) = found {
                    assert!(found == before || found == now, "{case_of}: {found:?}");
                }
            }
        }
    }
}
