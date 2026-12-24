//! `SearchRequest.seed_depth_percent`: how deep the seed pass looks decides
//! what a `SEEDED_CAP` answer finds, up to what `LOCAL_ONLY` finds.

use super::seeded_cap::{coordinator, fleet, query_vector, seeded_request};
use super::seeded_pass::{local_only, search};
use super::*;
use common::faulty_node::Faults;
use pipestream_search::pb::{ScoredHit, SearchRequest};

fn rows(hits: &[ScoredHit]) -> Vec<(u64, u32)> {
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_as_deep_as_k_finds_what_local_only_finds() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let mut short = 0;
    for streamed in [false, true] {
        let coordinator = coordinator(&addrs).with_stream_search(streamed);
        for q in 0..40 {
            let ask = seeded_request(&query_vector(q), None);
            let at = |percent| SearchRequest {
                seed_depth_percent: Some(percent),
                ..ask.clone()
            };
            let local = rows(&search(&coordinator, local_only(&ask)).await.hits);
            let deepest = search(&coordinator, at(u32::MAX)).await;
            assert_eq!(rows(&deepest.hits), local, "streamed {streamed} q{q}");
            let absent = rows(&search(&coordinator, ask.clone()).await.hits);
            let least = rows(&search(&coordinator, at(100)).await.hits);
            assert_eq!(absent, least, "streamed {streamed} q{q}");
            short += u32::from(least != local);
        }
    }
    assert!(short > 0, "no query could tell the depths apart");
}
