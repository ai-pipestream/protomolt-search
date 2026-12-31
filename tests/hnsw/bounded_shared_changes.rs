//! `BOUNDED_SHARED` on a shard whose rows change between the seed pass and
//! the main pass: the untagged rows are what `SEEDED_CAP` would answer with,
//! and a tagged row is one the main pass read, never one that went away or
//! one whose document the answer already holds.

use super::bounded_shared::{bounded, few, FEW};
use super::seeded_cap::query_vector;
use super::seeded_changes::{of_the_changing_shard, Change, Route, Shards, ROUTES};
use super::seeded_pass::{documents, local_only, search};
use pipestream_search::pb::{FloorPruneMode, SearchRequest, SearchResponse};
use std::collections::HashSet;

/// `answer` without its tagged rows, and how many it had.
fn untagged(answer: &SearchResponse) -> (SearchResponse, usize) {
    let mut left = answer.clone();
    left.hits.retain(|hit| !hit.opportunistic);
    let tagged = answer.hits.len() - left.hits.len();
    (left, tagged)
}

/// Whole without its tagged rows, no document twice with them, and every
/// tagged row good enough for the answer. Returns how many are tagged.
fn check(name: &str, answer: &SearchResponse) -> usize {
    let ran = answer.floor_prune_mode();
    assert_eq!(ran, FloorPruneMode::BoundedShared, "{name}");
    let (left, tagged) = untagged(answer);
    assert_eq!(left.hits.len(), FEW as usize, "{name}");
    let all = documents(&answer.hits);
    let distinct: HashSet<&String> = all.iter().map(|(key, _)| key).collect();
    assert_eq!(distinct.len(), all.len(), "{name}: a document twice");
    let last = left.hits.last().unwrap().score;
    assert!(answer.hits.iter().all(|hit| hit.score >= last), "{name}");
    tagged
}

/// The answers before `change`, across it and after it.
async fn across(route: Route, change: Change, q: u64) -> [SearchResponse; 3] {
    let shards = Shards::serve(&format!("tagged_{route:?}_{change:?}")).await;
    let coordinator = shards.coordinator(route).await;
    let ask = bounded(few(q));
    let before = search(&coordinator, ask.clone()).await;
    let best = of_the_changing_shard(&before);
    shards.change_between_passes(route, change, best, query_vector(q));
    let across = search(&coordinator, ask.clone()).await;
    assert!(shards.faults.changed(), "{route:?}: the change never ran");
    let local = SearchRequest {
        max_opportunistic_hops: None,
        ..local_only(&ask)
    };
    [before, across, search(&coordinator, local).await]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_deleted_between_the_passes_does_not_come_back_with_a_tag() {
    let mut tagged = 0;
    for route in ROUTES {
        let name = format!("{route:?}");
        let [before, answer, _] = across(route, Change::Delete, 44).await;
        assert!(answer.seeded_cap_lowered, "{name}");
        assert!(!answer.seeded_cap_dropped, "{name}");
        tagged += check(&name, &answer);
        let left: HashSet<u64> = answer.hits.iter().map(|hit| hit.vector_id).collect();
        for id in of_the_changing_shard(&before) {
            assert!(!left.contains(&(id as u64)), "{name}: {id} was deleted");
        }
    }
    assert!(tagged > 0, "no run found a row past a walk's end");
}

/// The rows were numbered anew, so the cap is dropped: the untagged rows are
/// those of a request with no cap, and the answer keeps saying which rows
/// are tagged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_cap_leaves_the_tag_and_the_answer_without_a_cap() {
    for route in ROUTES {
        let name = format!("{route:?}");
        let [_, answer, local] = across(route, Change::Compact, 44).await;
        assert!(answer.seeded_cap_dropped, "{name}");
        check(&name, &answer);
        let (left, _) = untagged(&answer);
        assert_eq!(documents(&left.hits), documents(&local.hits), "{name}");
    }
}
