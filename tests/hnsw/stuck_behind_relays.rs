//! A shard that stalls behind relays costs the search its own rows only:
//! each relay ends its children's wait before its parent stops listening,
//! and hands up what the others finished, also when the search shares its
//! cutoff and its parent cannot keep a shard's rows without its summary.

use super::seeded_cap::identified_coordinator;
use super::seeded_changes::relay;
use super::widen_together::{ask, rows_of, shard, Shard};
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

/// What one answer lost: its rows, how many shards it went on without and
/// how many it kept part of, and whether it dropped its cap.
type Lost = (Vec<(u64, u32)>, (u32, u32), bool);

/// Shard 2 stalls in both calls a search may make of it: the one-reply
/// call of a seed pass, and the stream.
fn stall(shards: &[Shard], how: &str) {
    let faults = &shards[2].faults;
    match how {
        "after rows" => {
            faults.stall_after_rows();
            faults.hang("SearchShard");
        }
        _ => {
            faults.slow_start("StreamSearch", Duration::from_secs(5));
            faults.slow_start("SearchShard", Duration::from_secs(5));
        }
    }
}

async fn asked(coordinator: &CoordinatorServiceImpl, request: SearchRequest, at: &str) -> Lost {
    let answer = coordinator.search(Request::new(request)).await;
    let answer = answer.unwrap_or_else(|e| panic!("{at}: {e}")).into_inner();
    let coverage = answer.coverage.unwrap();
    let shape = (coverage.shards_missing, coverage.shards_partial);
    assert_eq!(shape.0 + shape.1, 1, "{at}: {coverage:?}");
    assert_eq!(answer.hits.len(), 10, "{at}");
    (rows_of(&answer), shape, answer.seeded_cap_dropped)
}

/// Every route loses the stalled shard and no other. Where a relay loses it
/// as the search without a relay does, the rows are the same; a pruned
/// search without a relay drops the rows the stalled shard sent, and a relay
/// that went on without that shard keeps them and says it kept part of one.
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
    for how in ["after rows", "at start"] {
        stall(&shards, how);
        let mut direct = Vec::new();
        for (route, leaves) in &routes {
            let coordinator = identified_coordinator(leaves.clone()).with_stream_search(true);
            for (at_kind, (kind, request)) in kinds(3).into_iter().enumerate() {
                let at = format!("{how}, {route}, {kind}");
                let lost = asked(&coordinator, request, &at).await;
                if *route == "direct" {
                    direct.push(lost);
                    continue;
                }
                let alone = &direct[at_kind];
                if lost.1 == alone.1 {
                    assert_eq!(lost, *alone, "{at}");
                } else {
                    let kept = (kind != "plain", how, alone.1, lost.1);
                    assert_eq!(kept, (true, "after rows", (1, 0), (0, 1)), "{at}");
                }
            }
        }
        shards[2].faults.heal();
    }
}

/// A copy opened after the first one failed is told the time left at its own
/// open, not the time the first one was given: a relay as that copy would
/// otherwise answer after its parent stopped listening.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_opened_late_is_told_the_time_left() {
    use super::seeded_cap::{query_vector, IDENTIFIED};
    use super::seeded_pass::TwoCopies;
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let coordinator = shards.both().with_stream_search(true);
    let late = Duration::from_millis(600);
    let refused = tonic::Code::Unavailable;
    shards
        .primary_faults
        .refuse_late("StreamSearch", late, refused);
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 10,
        vector: query_vector(0),
        shard_timeout_ms: Some(2_000),
        ..Default::default()
    };
    let answer = coordinator.search(Request::new(request)).await.unwrap();
    assert_eq!(answer.into_inner().hits.len(), 10);
    let told: Vec<_> = shards
        .replica_faults
        .starts()
        .iter()
        .map(|it| it.caller_timeout_ms)
        .collect();
    assert_eq!(told.len(), 1, "{told:?}");
    let told = told[0].expect("the replica is told how long it is waited for");
    assert!(
        told <= 2_000 - 500,
        "told {told} ms after waiting 600 of 2,000"
    );
}
