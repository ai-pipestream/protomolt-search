//! A `SEEDED_CAP` request measured from the shards' first beams, with no
//! seed pass: shard 1 pauses its walk, changes or fails while the
//! coordinator sets the bar, and then goes on. A walk goes on over the rows
//! it paused on, so the answer is the one a request that came before the
//! change gets; a shard lost at its pause costs the cap, and the rows are
//! found again without it. Shard 1 keeps deleted rows, so it answers a
//! mask; the requests name an enumerate threshold of one row, so that even a
//! shard this small walks its mask as a large one does, and pauses.

use super::*;
use pipestream_search::pb::SearchRequest;

/// Have `change` happen on shard 1 once its walk pauses and before the
/// coordinator hears of the pause.
fn change_at_pause(shards: &Shards, change: Change, best: Vec<usize>, query: Vec<f32>) {
    let addr = shards.changing.clone();
    let work = async move {
        match change {
            Change::Delete => delete(&addr, best).await,
            Change::Replace => replace(&addr, best[0], query).await,
            Change::Append => append_identified(&addr, &[2 * IDENTIFIED], 1, query).await,
            Change::Compact => {
                let mut client = NodeServiceClient::connect(addr).await.unwrap();
                let compacted = client.compact_shard(CompactShardRequest::default());
                let compacted = compacted.await.unwrap().into_inner();
                assert_eq!(compacted.tombstones_reclaimed as usize, GONE);
            }
            Change::Restart => unreachable!("a restart ends the call it would wait in"),
        }
    };
    shards.faults.change_at_pause(work);
}

/// A `SEEDED_CAP` request for `query` whose shards walk any mask they have.
fn walking_the_mask(query: &[f32]) -> SearchRequest {
    SearchRequest {
        enumerate_max_rows: Some(1),
        ..seeded_request(query, Some(false))
    }
}

/// Shards beside the two of [`Shards`], so that each holds a small enough
/// share of the rows for its first beam to pause short of `K`.
const BESIDE: usize = 14;

/// A node of `IDENTIFIED` rows of its own, documents numbered from `first`.
async fn beside(first: usize) -> String {
    let node = NodeServiceImpl::new(
        Some(fixtures::sparse_graph_index()),
        NodeConfig {
            vector_embedding: pipestream_search::harness::test_embedding(DIM),
            slot_offset: first as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..Default::default()
        },
    );
    let (addr, _) = serve_faulty(node, Faults::default()).await;
    let rows: Vec<usize> = (first..first + IDENTIFIED).collect();
    let vectors = unit_vectors(IDENTIFIED, DIM, 0xF125_7000 + first as u64);
    append_identified(&addr, &rows, 1, vectors).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    addr
}

/// The two shards of [`Shards`] and `BESIDE` more, shard 1 reached as
/// `route` (alone behind a relay when relayed), by a coordinator that asks
/// for first beams.
async fn first_beams(tag: &str, route: Route) -> (Shards, CoordinatorServiceImpl) {
    let shards = Shards::serve(tag).await;
    let changing = match route {
        Route::RelayedStreamed => relay(vec![shards.changing.clone()]).await,
        _ => shards.changing.clone(),
    };
    let mut addrs = vec![shards.first.clone(), changing];
    for at in 0..BESIDE {
        addrs.push(beside((3 + at) * IDENTIFIED).await);
    }
    let coordinator = identified_coordinator(addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_stream_seed_pass(false);
    (shards, coordinator)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_changed_while_a_walk_is_paused_leave_the_answer_as_it_was() {
    let changes = [
        Change::Delete,
        Change::Replace,
        Change::Compact,
        Change::Append,
    ];
    for route in [Route::Streamed, Route::RelayedStreamed] {
        for (at, change) in changes.into_iter().enumerate() {
            let name = format!("{route:?} {change:?}");
            let (shards, coordinator) =
                first_beams(&format!("paused_{route:?}_{change:?}"), route).await;
            let query = query_vector(40 + at as u64);
            let ask = walking_the_mask(&query);
            let before = search(&coordinator, ask.clone()).await;
            check_cap(&name, &before, false);
            let mut best = of_the_changing_shard(&before);
            best.retain(|id| *id < 2 * IDENTIFIED);
            best.truncate(DELETED);
            change_at_pause(&shards, change, best, query);
            let answer = search(&coordinator, ask.clone()).await;
            assert!(shards.faults.changed(), "{name}: no walk paused");
            check_whole(&name, &answer);
            check_cap(&name, &answer, false);
            assert_eq!(documents(&answer.hits), documents(&before.hits), "{name}");
            // The next request sees the change.
            let next = search(&coordinator, ask.clone()).await;
            check_whole(&name, &next);
            let local = search(&coordinator, local_only(&ask)).await;
            let (found, want) = (documents(&next.hits), documents(&local.hits));
            let missed = want.iter().filter(|row| !found.contains(row)).count();
            assert!(missed <= want.len() / 100, "{name}: missed {missed}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_at_its_pause_costs_the_cap_and_no_row() {
    for route in [Route::Streamed, Route::RelayedStreamed] {
        let name = format!("{route:?}");
        let (shards, coordinator) = first_beams(&format!("lost_at_pause_{route:?}"), route).await;
        let ask = walking_the_mask(&query_vector(50));
        let want = search(&coordinator, local_only(&ask)).await;
        shards.faults.pause_then_fail(tonic::Code::Unavailable);
        let answer = search(&coordinator, ask).await;
        assert_eq!(
            answer.status,
            QueryStatus::Success as i32,
            "{name}: {:?}",
            answer.issues
        );
        check_whole(&name, &answer);
        check_cap(&name, &answer, true);
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
    }
}
