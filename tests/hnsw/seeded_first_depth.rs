//! A `SEEDED_CAP` request measured from the shards' first beams, with no
//! seed pass: shard 1 pauses its walk, changes or fails while the
//! coordinator sets the bar, and then goes on. A walk goes on over the rows
//! it paused on, so the answer is the one a request that came before the
//! change gets; a shard lost at its pause costs the cap, and the rows are
//! found again without it. Shard 1 keeps deleted rows, so it answers a
//! mask; the requests name an enumerate threshold of one row, so that even a
//! shard this small walks its mask as a large one does, and pauses.

use super::super::seeded_cap::K;
use super::*;
use pipestream_search::pb::{QueryIssueReason, ScoredHit, SearchRequest, SearchResponse};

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

/// [`beside`] on disk: the flush seals its rows into a graph segment, so
/// its first beam pauses as shard 1's does.
async fn sealed_beside(first: usize, tag: &str) -> (String, TestDir) {
    let dir = tempdir(&format!("{tag}_{first}"));
    let config = NodeConfig {
        slot_offset: first as u64,
        ..config(&dir)
    };
    let (addr, _) = serve_faulty(
        NodeServiceImpl::open(config, None).unwrap(),
        Faults::default(),
    )
    .await;
    configure(&addr).await;
    let rows: Vec<usize> = (first..first + IDENTIFIED).collect();
    let vectors = unit_vectors(IDENTIFIED, DIM, 0xF125_7000 + first as u64);
    append_identified(&addr, &rows, 1, vectors).await;
    let mut client = NodeServiceClient::connect(addr.clone()).await.unwrap();
    client.flush(FlushRequest {}).await.unwrap();
    (addr, dir)
}

/// [`first_beams`] over shards whose first beams all pause: shard 1 is
/// [`Shards`]' own, reached directly, and `BESIDE` sealed ones stand beside
/// it in place of shard 0 and the in-memory ones.
async fn all_pausing(tag: &str) -> (Shards, CoordinatorServiceImpl, Vec<TestDir>) {
    let shards = Shards::serve(tag).await;
    let (mut addrs, mut dirs) = (Vec::new(), Vec::new());
    for at in 0..BESIDE {
        let (addr, dir) = sealed_beside((3 + at) * IDENTIFIED, tag).await;
        addrs.push(addr);
        dirs.push(dir);
    }
    addrs.insert(1, shards.changing.clone());
    let coordinator = identified_coordinator(addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true)
        .with_stream_seed_pass(false);
    (shards, coordinator, dirs)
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

/// The rows of `want` that are not shard 1's, and how many of them `answer`
/// holds.
fn others_found(want: &SearchResponse, answer: &SearchResponse) -> (usize, usize) {
    let of_shard_1 =
        |hit: &&ScoredHit| (IDENTIFIED..2 * IDENTIFIED).contains(&(hit.vector_id as usize));
    let found: Vec<u64> = answer.hits.iter().map(|hit| hit.vector_id).collect();
    let others: Vec<&ScoredHit> = want.hits.iter().filter(|hit| !of_shard_1(hit)).collect();
    let held = others
        .iter()
        .filter(|hit| found.contains(&hit.vector_id))
        .count();
    (held, others.len())
}

/// A request that gives up on a shard after `timeout_ms`, and takes a
/// partial answer.
fn giving_up_after(query: &[f32], timeout_ms: u32) -> SearchRequest {
    SearchRequest {
        shard_timeout_ms: Some(timeout_ms),
        allow_partial_results: Some(true),
        ..walking_the_mask(query)
    }
}

/// Shard 1 says nothing until the shard timeout. The others do not wait
/// for it at their first depth: once half of them paused, the bar goes out
/// from the rows in hand, each goes on under it to the depth asked, and the
/// answer holds their rows as a search without shard 1 finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_shard_costs_the_others_no_depth() {
    let (shards, coordinator, _dirs) = all_pausing("silent_shard").await;
    for q in 60..64 {
        let query = query_vector(q);
        let want = search(&coordinator, local_only(&walking_the_mask(&query))).await;
        shards.faults.hang("StreamSearch");
        let answer = search(&coordinator, giving_up_after(&query, 1_500)).await;
        shards.faults.heal();
        // Shard 1 timed out, and no other: they had gone on under the bar
        // and finished before the shard timeout.
        let issues: Vec<_> = answer
            .issues
            .iter()
            .map(|issue| (issue.reason(), issue.shard))
            .collect();
        let timeout = (QueryIssueReason::ShardTimeout, Some(1));
        assert_eq!(issues, vec![timeout], "q{q}");
        let (held, of) = others_found(&want, &answer);
        assert!(
            held * 100 >= of * 99,
            "q{q}: {held} of the others' {of} rows"
        );
        assert_eq!(answer.widenings_at_once, 0, "q{q}: went on alone");
    }
}

/// Shard 1 pauses and is not heard from again. A search that takes no
/// partial answer fails: the shard's rows stop at its first beam, so it
/// has not answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_silent_after_its_pause_has_timed_out() {
    let (shards, coordinator) = first_beams("silent_after_pause", Route::Streamed).await;
    let ask = SearchRequest {
        shard_timeout_ms: Some(1_500),
        ..walking_the_mask(&query_vector(70))
    };
    shards.faults.pause_then_go_silent();
    let answer = coordinator.search(Request::new(ask)).await;
    shards.faults.heal();
    let error = answer.expect_err("a shard that paused and went silent has not answered");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
}

/// Shard 1 starts twice or ten times as late as the search takes. The
/// others still reach the depth asked, and the search waits for shard 1 no
/// longer than its own work takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_shard_costs_the_others_no_depth() {
    let (shards, coordinator, _dirs) = all_pausing("slow_shard").await;
    let query = query_vector(80);
    let want = search(&coordinator, local_only(&walking_the_mask(&query))).await;
    let started = std::time::Instant::now();
    search(&coordinator, walking_the_mask(&query)).await;
    let alone = started.elapsed();
    for times in [2, 10] {
        shards.faults.slow_start("StreamSearch", alone * times);
        let started = std::time::Instant::now();
        let answer = search(&coordinator, walking_the_mask(&query)).await;
        let took = started.elapsed();
        shards.faults.heal();
        check_whole(&format!("{times}x"), &answer);
        let (held, of) = others_found(&want, &answer);
        assert!(
            held * 100 >= of * 99,
            "{times}x: {held} of the others' {of} rows"
        );
        eprintln!("slow shard {times}x: search {took:?}, alone {alone:?}, others {held} of {of}");
    }
}

/// A shard that goes silent after its pause has sent the rows of its first
/// beam only, a fraction of the depth it was asked for. A request that
/// refuses a partial answer is not served those for the shard's whole
/// answer: it fails, or it is answered in full another way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_request_is_not_served_a_first_beam_for_a_whole_answer() {
    use pipestream_search::coordinator::FanoutLimits;
    for route in [Route::Streamed, Route::RelayedStreamed] {
        let name = format!("{route:?}");
        let (shards, coordinator) = first_beams(&format!("silent_at_pause_{route:?}"), route).await;
        let coordinator = coordinator.with_limits(FanoutLimits {
            shard_timeout: std::time::Duration::from_secs(2),
            ..Default::default()
        });
        // `walking_the_mask` refuses a partial answer.
        let ask = walking_the_mask(&query_vector(51));
        assert_eq!(ask.allow_partial_results, Some(false));
        let want = search(&coordinator, local_only(&ask)).await;
        shards.faults.rows_after_pause();
        let answer = coordinator.search(Request::new(ask)).await;
        shards.faults.heal();
        if let Ok(answer) = answer.map(|answer| answer.into_inner()) {
            assert_eq!(
                answer.status,
                QueryStatus::Success as i32,
                "{name}: served with {:?}",
                answer.issues
            );
            assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
        }
    }
}

/// A list of pages is a Query API search, which prunes under no floor, so
/// a page never pauses a first beam: a wider walk a page skipped is one of
/// a walk to the depth asked, and the list may go on over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_never_pauses_a_first_beam() {
    let (shards, coordinator) = first_beams("page_first_beam", Route::Streamed).await;
    let request = fixtures::dense_request(&query_vector(90), K, DenseExecutionMode::Balanced);
    coordinator.query(Request::new(request)).await.unwrap();
    let starts = shards.faults.starts();
    assert!(!starts.is_empty(), "the page is a streamed search");
    let offers = starts.iter().filter_map(|start| start.widen_together);
    assert!(offers.into_iter().all(|offer| offer.first_depth.is_none()));
}
