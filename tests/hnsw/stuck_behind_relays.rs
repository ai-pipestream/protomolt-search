//! A shard that stalls behind relays costs the search its own rows only:
//! each relay ends its children's wait before its parent stops listening,
//! and hands up what the others finished, also when the search shares its
//! cutoff and its parent cannot keep a shard's rows without its summary.

use super::seeded_cap::identified_coordinator;
use super::seeded_changes::relay;
use super::widen_together::{ask, rows_of, shard};
use super::*;
use pipestream_search::pb::{FloorPruneMode, SearchRequest};
use std::time::Duration;

/// The same question asked unpruned, pruned by the default mode, and pruned
/// with hops.
fn kinds(q: u64) -> [(&'static str, SearchRequest); 3] {
    let plain = SearchRequest {
        shard_timeout_ms: Some(700),
        allow_partial_results: Some(true),
        ..ask(q, 10)
    };
    let pruned = SearchRequest {
        floor_prune: Some(true),
        ..plain.clone()
    };
    let hops = SearchRequest {
        floor_prune_mode: FloorPruneMode::BoundedShared as i32,
        max_opportunistic_hops: Some(20),
        ..pruned.clone()
    };
    [("plain", plain), ("pruned", pruned), ("hops", hops)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_shard_behind_relays_costs_only_its_own_rows() {
    let mut shards = Vec::new();
    for at in 0..3 {
        shards.push(shard("stuck", at, None).await);
    }
    let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
    let relayed = vec![relay(addrs[1..].to_vec()).await, addrs[0].clone()];
    let nested = vec![relay(relayed.clone()).await];
    let routes = [("direct", addrs), ("relayed", relayed), ("nested", nested)];
    for stall in ["after rows", "at start"] {
        match stall {
            "after rows" => shards[2].faults.stall_after_rows(),
            _ => shards[2]
                .faults
                .slow_start("StreamSearch", Duration::from_secs(5)),
        }
        // The rows of each kind without a relay, which every route gives.
        let mut direct = Vec::new();
        for (route, leaves) in &routes {
            let coordinator = identified_coordinator(leaves.clone()).with_stream_search(true);
            for (at_kind, (kind, request)) in kinds(3).into_iter().enumerate() {
                let at = format!("{stall}, {route}, {kind}");
                let answer = coordinator.search(Request::new(request)).await;
                let answer = answer.unwrap_or_else(|e| panic!("{at}: {e}")).into_inner();
                let coverage = answer.coverage.unwrap();
                let lost = coverage.shards_missing + coverage.shards_partial;
                assert_eq!(lost, 1, "{at}: {coverage:?}");
                assert_eq!(answer.hits.len(), 10, "{at}");
                let rows = (rows_of(&answer), answer.seeded_cap_dropped);
                if *route == "direct" {
                    direct.push(rows);
                } else {
                    assert_eq!(rows, direct[at_kind], "{at}");
                }
            }
        }
        shards[2].faults.heal();
    }
}
