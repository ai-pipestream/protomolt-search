//! `BOUNDED_SHARED`: its untagged rows are the `SEEDED_CAP` answer bit for
//! bit, whatever the timing, on a flat fleet and under relays; the rows it
//! adds are tagged and would have had a place in the top k; and a request
//! that cannot carry the tag is refused.

use super::seeded_cap::{
    apply, coordinator, query_vector, seeded_request, sparse_fleet, timings, K,
};
use super::*;
use common::faulty_node::Faults;
use pipestream_search::harness::start_relay;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    search_shard_request, search_shard_response, FloorPruneMode, QueryStatus, ScoredHit,
    SearchRequest, SearchShardRequest, StartShardSearch, StartStreamSearch,
};
use std::collections::HashSet;
use tonic::Code;

/// Enough to find every row the pruned walks of these small shards missed.
const HOPS: u32 = 1_000;
/// Few enough rows that a pruned walk misses some: at 200 the seed pass and
/// the walks together find nearly all.
pub(super) const FEW: u32 = 20;

/// The seeded request with a gate that opens at once, so its walks prune
/// early and leave rows for the extra work to find.
fn eager(q: &[f32]) -> SearchRequest {
    SearchRequest {
        floor_greediness_ppm: Some(1_000_000),
        floor_clamp_min: Some(1),
        ..seeded_request(q, None)
    }
}

/// [`eager`] for the `q`-th query's best [`FEW`] rows.
pub(super) fn few(q: u64) -> SearchRequest {
    SearchRequest {
        k: FEW,
        ..eager(&query_vector(q))
    }
}

pub(super) fn bounded(request: SearchRequest) -> SearchRequest {
    SearchRequest {
        floor_prune_mode: FloorPruneMode::BoundedShared as i32,
        max_opportunistic_hops: Some(HOPS),
        ..request
    }
}

async fn hits(coordinator: &CoordinatorServiceImpl, request: SearchRequest) -> Vec<ScoredHit> {
    let mode = request.floor_prune_mode;
    let answer = coordinator.search(Request::new(request)).await;
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32);
    assert_eq!(answer.floor_prune_mode, mode);
    answer.hits
}

/// Check one `BOUNDED_SHARED` answer against the `SEEDED_CAP` answer;
/// returns how many rows it adds.
fn check(name: &str, bounded: &[ScoredHit], seeded: &[ScoredHit]) -> usize {
    let kept: Vec<(u64, u32, u32)> = bounded
        .iter()
        .filter(|hit| !hit.opportunistic)
        .map(|hit| (hit.vector_id, hit.score.to_bits(), hit.baseline_rank))
        .collect();
    let want: Vec<(u64, u32, u32)> = (1..)
        .zip(seeded)
        .map(|(rank, hit)| (hit.vector_id, hit.score.to_bits(), rank))
        .collect();
    assert_eq!(kept, want, "{name}: the untagged rows");
    assert!(
        seeded
            .iter()
            .all(|hit| !hit.opportunistic && hit.baseline_rank == 0),
        "{name}: SEEDED_CAP tags and ranks nothing"
    );
    let ids: HashSet<u64> = bounded.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(ids.len(), bounded.len(), "{name}: a row is listed once");
    let sorted = bounded
        .windows(2)
        .all(|pair| pair[0].score >= pair[1].score);
    assert!(sorted, "{name}: one list by score");
    let last = seeded.last().unwrap().score;
    let tagged: Vec<&ScoredHit> = bounded.iter().filter(|hit| hit.opportunistic).collect();
    for hit in &tagged {
        assert!(
            hit.score >= last,
            "{name}: {hit:?} has no place in the top k"
        );
        assert_eq!(hit.baseline_rank, 0, "{name}");
    }
    tagged.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_untagged_rows_are_the_seeded_cap_answer_under_every_timing() {
    let faults = Faults::default();
    let (addrs, _handles) = sparse_fleet(&faults).await;
    for stream in [false, true] {
        let coordinator = coordinator(&addrs).with_stream_search(stream);
        let mut added = 0;
        for q in 0..6 {
            faults.heal();
            let seeded = hits(&coordinator, few(q)).await;
            for (name, timing) in timings() {
                apply(&faults, timing);
                let answer = hits(&coordinator, bounded(few(q))).await;
                added += check(&format!("stream {stream} q{q} {name}"), &answer, &seeded);
            }
        }
        faults.heal();
        assert!(added > 0, "stream {stream}: the extra work found no row");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relays_carry_the_tag_and_the_same_untagged_rows() {
    let faults = Faults::default();
    let (addrs, _handles) = sparse_fleet(&faults).await;
    let (a, _relay_a, _task_a) = start_relay(addrs[..2].to_vec()).await;
    let (b, _relay_b, _task_b) = start_relay(addrs[2..].to_vec()).await;
    let (top, _relay_top, _task_top) = start_relay(vec![a.clone(), b.clone()]).await;
    for stream in [false, true] {
        for (tree, over) in [
            ("one level", vec![a.clone(), b.clone()]),
            ("two", vec![top.clone()]),
        ] {
            let root = coordinator(&over).with_stream_search(stream);
            let mut added = 0;
            for q in 0..6 {
                let seeded = hits(&root, few(q)).await;
                let answer = hits(&root, bounded(few(q))).await;
                added += check(&format!("stream {stream} {tree} q{q}"), &answer, &seeded);
            }
            assert!(
                added > 0,
                "stream {stream} {tree}: no tagged row came through"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_cannot_bound_or_carry_tagged_rows_is_refused() {
    let faults = Faults::default();
    let (addrs, _handles) = sparse_fleet(&faults).await;
    let coordinator = coordinator(&addrs);
    let base = || bounded(eager(&query_vector(2)));
    let mode = |mode: FloorPruneMode| mode as i32;
    let cases: Vec<(&str, SearchRequest)> = vec![
        (
            "no bound",
            SearchRequest {
                max_opportunistic_hops: None,
                ..base()
            },
        ),
        (
            "a bound of zero",
            SearchRequest {
                max_opportunistic_hops: Some(0),
                ..base()
            },
        ),
        (
            "pruning off",
            SearchRequest {
                floor_prune: None,
                floor_greediness_ppm: None,
                floor_clamp_min: None,
                ..base()
            },
        ),
        (
            "parents",
            SearchRequest {
                collapse_parents: true,
                ..base()
            },
        ),
        (
            "rerank candidates",
            SearchRequest {
                include_rerank_candidate: true,
                ..base()
            },
        ),
        (
            "the bound without the mode",
            SearchRequest {
                floor_prune_mode: mode(FloorPruneMode::Unspecified),
                ..base()
            },
        ),
        (
            "the bound with another mode",
            SearchRequest {
                floor_prune_mode: mode(FloorPruneMode::SeededCap),
                ..base()
            },
        ),
    ];
    for (name, request) in cases {
        let answer = coordinator.search(Request::new(request)).await;
        assert_eq!(
            answer.expect_err(name).code(),
            Code::InvalidArgument,
            "{name}"
        );
    }
}

/// What the extra work is for: the rows a pruned walk missed come back, each
/// with its tag, and with them the answer holds the best rows there are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tagged_rows_are_the_ones_the_pruned_walks_missed() {
    let (addrs, _handles) = sparse_fleet(&Faults::default()).await;
    let coordinator = coordinator(&addrs);
    let mut missed = 0;
    for q in 0..16 {
        let exact = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k: FEW,
            vector: query_vector(q),
            enumerate_all: true,
            ..Default::default()
        };
        let exact = coordinator.search(Request::new(exact)).await.unwrap();
        let best = exact.into_inner().hits;
        let answer = hits(&coordinator, bounded(few(q))).await;
        let tag = |row: &ScoredHit| {
            let found = answer.iter().find(|hit| hit.vector_id == row.vector_id);
            found.map(|hit| hit.opportunistic)
        };
        for row in &best {
            let tag = tag(row);
            assert!(tag.is_some(), "q{q}: {row:?} is still missing");
            missed += usize::from(tag == Some(true));
        }
    }
    assert!(missed > 0, "the pruned walks missed nothing");
}

/// A relay answers for its children as one shard: their tagged rows in one
/// list, best first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_hands_on_the_tagged_rows_of_every_child_in_one_order() {
    let (addrs, _handles) = sparse_fleet(&Faults::default()).await;
    // A little under the last row of the answer, as a seed's cap is.
    let answer = hits(&coordinator(&addrs), eager(&query_vector(0))).await;
    let cap = answer.last().unwrap().score.next_down();
    let (relay, _service, _task) = start_relay(addrs).await;
    let mut client = NodeServiceClient::connect(relay).await.unwrap();
    let start = StartShardSearch {
        vector: query_vector(0),
        vector_field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: K,
        floor_prune: Some(true),
        floor_greediness_ppm: Some(1_000_000),
        floor_clamp_min: Some(1),
        prune_floor: Some(cap),
        max_opportunistic_hops: Some(HOPS),
        ..Default::default()
    };
    let start = SearchShardRequest {
        payload: Some(search_shard_request::Payload::Start(start)),
    };
    let answer = client.search_shard(tokio_stream::iter([start])).await;
    let mut answer = answer.unwrap().into_inner();
    let done = loop {
        let reply = answer.message().await.unwrap().expect("a last message");
        if let Some(search_shard_response::Payload::Done(done)) = reply.payload {
            break done;
        }
    };
    let rows = done.opportunistic_hits;
    let children: HashSet<u64> = rows.iter().map(|hit| hit.vector_id / 3_000).collect();
    assert!(children.len() > 1, "one child cannot be out of order");
    assert!(rows.iter().all(|hit| hit.opportunistic));
    let key = |hit: &ScoredHit| (-hit.score, hit.vector_id);
    assert!(rows.is_sorted_by_key(key));
}

/// A node checks the bound itself: whoever calls it may not be a
/// coordinator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_refuses_a_bound_its_scan_cannot_keep() {
    let (addrs, _handles) = sparse_fleet(&Faults::default()).await;
    let mut client = NodeServiceClient::connect(addrs[0].clone()).await.unwrap();
    for (hops, floor_prune, include_rerank_candidate) in [
        (0, Some(true), false),
        (4, None, false),
        (4, Some(true), true),
    ] {
        let unary = StartShardSearch {
            vector: query_vector(0),
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            k: FEW,
            floor_prune,
            max_opportunistic_hops: Some(hops),
            include_rerank_candidate,
            ..Default::default()
        };
        let streamed = StartStreamSearch {
            vector: query_vector(0),
            vector_field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            candidate_depth: Some(FEW),
            floor_prune,
            max_opportunistic_hops: Some(hops),
            include_rerank_candidate,
            ..Default::default()
        };
        let unary = SearchShardRequest {
            payload: Some(search_shard_request::Payload::Start(unary)),
        };
        let streamed = StreamSearchRequest {
            payload: Some(stream_search_request::Payload::Start(streamed)),
        };
        let unary = match client.search_shard(tokio_stream::iter([unary])).await {
            Err(status) => status,
            Ok(answer) => answer.into_inner().message().await.unwrap_err(),
        };
        let streamed = match client.stream_search(tokio_stream::iter([streamed])).await {
            Err(status) => status,
            Ok(answer) => answer.into_inner().message().await.unwrap_err(),
        };
        for status in [unary, streamed] {
            assert_eq!(status.code(), Code::InvalidArgument, "{status}");
            let named = status.message().contains("max_opportunistic_hops");
            assert!(named, "{status}");
        }
    }
}
