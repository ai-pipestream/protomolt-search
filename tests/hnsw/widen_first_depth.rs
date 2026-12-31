//! A seeded cap measured from the shards' first beams, in a fleet where a
//! node, directly or behind a relay, runs a version that predates the first
//! depth: the search is answered with a seed pass instead, and the searches
//! after it take the seed pass at once, without asking that node again.

use super::seeded_cap::identified_coordinator;
use super::*;
use common::faulty_node::OLD_VERSION_REFUSAL;
use pipestream_search::pb::{FloorPruneMode, QueryStatus, StartStreamSearch};

/// A default pruning search: `SEEDED_CAP`.
fn capped(q: u64) -> SearchRequest {
    SearchRequest {
        floor_prune: Some(true),
        floor_prune_mode: FloorPruneMode::SeededCap as i32,
        ..ask(q, K)
    }
}

/// How many of `starts` offered a first depth.
fn offered(starts: &[StartStreamSearch]) -> usize {
    let offers = starts.iter().filter_map(|start| start.widen_together);
    offers.filter(|offer| offer.first_depth.is_some()).count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_node_is_asked_with_a_seed_pass_once_it_refused_a_first_depth() {
    assert!(OLD_VERSION_REFUSAL.contains("not served with floor pruning"));
    for relayed in [false, true] {
        let mut shards = Vec::new();
        for at in 0..3 {
            shards.push(shard(&format!("first_depth_{relayed}"), at, None).await);
        }
        let addrs: Vec<String> = shards.iter().map(|it| it.addr.clone()).collect();
        let fleet = if relayed {
            vec![addrs[0].clone(), relay(addrs[1..].to_vec()).await]
        } else {
            addrs.clone()
        };
        let coordinator = identified_coordinator(fleet).with_stream_seed_pass(false);
        for q in 0..4 {
            let got = search(&coordinator, capped(q)).await;
            assert_eq!(got.status, QueryStatus::Success as i32, "upgraded q{q}");
            assert_eq!(got.hits.len(), K as usize, "upgraded q{q}");
        }
        let upgraded = shards[2].faults.starts();
        assert!(offered(&upgraded) > 0, "relayed={relayed}: {upgraded:?}");
        shards[2].faults.old_version();
        for q in 0..6 {
            let case = format!("relayed={relayed} q{q}");
            let got = search(&coordinator, capped(q)).await;
            assert_eq!(
                got.status,
                QueryStatus::Success as i32,
                "{case}: {:?}",
                got.issues
            );
            assert_eq!(got.hits.len(), K as usize, "{case}");
            assert_eq!(got.floor_prune_mode(), FloorPruneMode::SeededCap, "{case}");
        }
        let later = &shards[2].faults.starts()[upgraded.len()..];
        assert_eq!(offered(&later[..1]), 1, "relayed={relayed}: asked once");
        assert_eq!(offered(later), 1, "relayed={relayed}: never again");
        assert!(
            later.len() > 6,
            "relayed={relayed}: every search reached it"
        );
        drop(shards);
    }
}
