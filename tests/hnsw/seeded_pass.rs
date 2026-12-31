//! What the seed pass of a `SEEDED_CAP` request may take from the request
//! and hand to the main pass: its rows only beside the same copy's rows,
//! none of the gate's controls, and its rows' rerank candidates.

use super::seeded_cap::{
    coordinator, fleet, identified_coordinator, identified_node, identity_fleet, query_vector,
    seeded, seeded_request, IDENTIFIED, K,
};
use super::*;
use common::faulty_node::Faults;
use pipestream_search::coordinator::{CoordinatorServiceImpl, FanoutLimits, RequestFilters};
use pipestream_search::pb::{
    FloorPruneMode, QueryIssueReason, QueryStage, QueryStatus, ScoredHit, SearchRequest,
    SearchResponse,
};
use std::time::Duration;
use tonic::Code;

/// Shard 0 with one copy, and shard 1 with two whose rows are numbered in
/// opposite orders.
pub(super) struct TwoCopies {
    pub(super) first: String,
    pub(super) primary: String,
    pub(super) replica: String,
    /// What shard 1's primary does with its calls, and what its replica does.
    pub(super) primary_faults: Faults,
    pub(super) replica_faults: Faults,
}

impl TwoCopies {
    /// The replica holds only its first `held` rows: all of the primary's
    /// documents, or a part when it is behind.
    pub(super) async fn serve(held: usize) -> Self {
        let first: Vec<usize> = (0..IDENTIFIED).collect();
        let second: Vec<usize> = (IDENTIFIED..2 * IDENTIFIED).collect();
        let reversed: Vec<usize> = second.iter().rev().take(held).copied().collect();
        let (primary_faults, replica_faults) = (Faults::default(), Faults::default());
        Self {
            first: identified_node(&first, 0, Faults::default()).await,
            primary: identified_node(&second, IDENTIFIED, primary_faults.clone()).await,
            replica: identified_node(&reversed, IDENTIFIED, replica_faults.clone()).await,
            primary_faults,
            replica_faults,
        }
    }

    /// A coordinator over both copies of shard 1.
    pub(super) fn both(&self) -> CoordinatorServiceImpl {
        identified_coordinator(vec![self.first.clone(), self.primary.clone()])
            .with_replicas(vec![None, Some(self.replica.clone())])
    }

    /// A coordinator that knows shard 1's replica as its only copy.
    pub(super) fn replica_only(&self) -> CoordinatorServiceImpl {
        identified_coordinator(vec![self.first.clone(), self.replica.clone()])
    }

    /// A coordinator that knows shard 1's primary as its only copy.
    pub(super) fn primary_only(&self) -> CoordinatorServiceImpl {
        identified_coordinator(vec![self.first.clone(), self.primary.clone()])
    }
}

/// `coordinator` with its walks on the unary route, where the faults these
/// tests set on `SearchShard` fall.
fn unary(coordinator: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    coordinator.with_stream_hnsw(false)
}

pub(super) async fn search(
    coordinator: &CoordinatorServiceImpl,
    ask: SearchRequest,
) -> SearchResponse {
    let answer = coordinator.search(Request::new(ask)).await;
    answer.unwrap().into_inner()
}

pub(super) fn local_only(ask: &SearchRequest) -> SearchRequest {
    SearchRequest {
        floor_prune_mode: FloorPruneMode::LocalOnly as i32,
        ..ask.clone()
    }
}

/// The answer kept its cap, or says that it was dropped and that the rows
/// were found without it.
pub(super) fn check_cap(name: &str, answer: &SearchResponse, dropped: bool) {
    let ran = if dropped {
        FloorPruneMode::LocalOnly
    } else {
        FloorPruneMode::SeededCap
    };
    let said = (answer.seeded_cap_dropped, answer.floor_prune_mode());
    assert_eq!(said, (dropped, ran), "{name}");
}

/// Every document of the answer, in answer order, with its score's bits.
pub(super) fn documents(hits: &[ScoredHit]) -> Vec<(String, u32)> {
    hits.iter()
        .map(|hit| {
            let key = &hit.identity.as_ref().unwrap().document_key;
            (String::from_utf8(key.clone()).unwrap(), hit.score.to_bits())
        })
        .collect()
}

/// `K` rows, best first, no document twice.
pub(super) fn check_whole(name: &str, answer: &SearchResponse) {
    let documents = documents(&answer.hits);
    let distinct: std::collections::HashSet<&String> =
        documents.iter().map(|(key, _)| key).collect();
    assert_eq!(distinct.len(), documents.len(), "{name}: a document twice");
    assert_eq!(documents.len(), K as usize, "{name}");
    let sorted = answer.hits.windows(2).all(|p| p[0].score >= p[1].score);
    assert!(sorted, "{name}");
}

/// The replica answers the seed pass because the primary is away, and the
/// primary is back for the main pass. The main pass goes on with the copy
/// that answered the seed: the answer is the one the replica gives when it
/// is the shard's only copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_main_pass_asks_the_copy_that_answered_the_seed() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let (both, only) = (unary(shards.both()), unary(shards.replica_only()));
    for q in 0..6 {
        let name = format!("q{q}");
        let ask = seeded_request(&query_vector(q), Some(true));
        let want = search(&only, ask.clone()).await;
        let faults = &shards.primary_faults;
        faults.refuse_next("SearchShard", 1, Code::Unavailable);
        let answer = search(&both, ask).await;
        check_whole(&name, &answer);
        check_cap(&name, &answer, false);
        assert_eq!(answer.status, QueryStatus::Warn as i32, "the failover");
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
    }
}

/// The primary answers the seed pass and is gone for the main pass, which
/// the replica answers under other row ids, holding the same documents or
/// behind by a part of them. The cap and the seed rows were the primary's:
/// both leave, and the answer is the one the replica gives as the shard's
/// only copy with no cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cap_measured_on_a_copy_the_main_pass_lost_is_dropped() {
    for held in [IDENTIFIED, IDENTIFIED / 4] {
        let shards = TwoCopies::serve(held).await;
        let (both, only) = (unary(shards.both()), unary(shards.replica_only()));
        for q in 0..6 {
            let name = format!("{held} rows q{q}");
            let ask = seeded_request(&query_vector(q), Some(true));
            let want = search(&only, local_only(&ask)).await;
            let faults = &shards.primary_faults;
            faults.refuse_after("SearchShard", 1, Code::Unavailable);
            let answer = search(&both, ask).await;
            faults.heal();
            check_whole(&name, &answer);
            check_cap(&name, &answer, true);
            assert_eq!(answer.status, QueryStatus::Warn as i32, "the failover");
            assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
        }
    }
}

/// The answer names the replica that outran shard 1's slow primary in the seed pass.
fn check_by_the_replica(name: &str, answer: &SearchResponse) {
    let named = answer.issues.iter();
    let named: Vec<_> = named
        .map(|it| (it.reason(), it.stage(), it.shard))
        .collect();
    let answered = QueryIssueReason::ReplicaAnswered;
    assert_eq!(
        named,
        [(answered, QueryStage::DenseSeed, Some(1))],
        "{name}"
    );
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{name}");
}

/// A replica that outruns a slow primary in the seed pass is no failure,
/// and the main pass stays with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_main_pass_stays_with_a_hedge_that_won_the_seed() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let both = unary(shards.both()).with_limits(FanoutLimits {
        hedge_delay: Some(Duration::from_millis(5)),
        ..Default::default()
    });
    let only = unary(shards.replica_only());
    let slow = Duration::from_secs(20);
    shards.primary_faults.slow_start("SearchShard", slow);
    for q in 0..3 {
        let name = format!("q{q}");
        let ask = seeded_request(&query_vector(q), Some(false));
        let want = search(&only, ask.clone()).await;
        let answer = search(&both, ask).await;
        check_whole(&name, &answer);
        check_cap(&name, &answer, false);
        check_by_the_replica(&name, &answer);
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
    }
}

/// The replica answers the seed pass and is gone for the main pass, which
/// goes back to the primary: the cap and the seed rows were the replica's
/// and leave, and the answer is the primary's own with no cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cap_measured_on_a_replica_the_main_pass_lost_is_dropped() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let both = unary(shards.both());
    let only = unary(shards.primary_only());
    for q in 0..6 {
        let name = format!("q{q}");
        let ask = seeded_request(&query_vector(q), Some(true));
        let want = search(&only, local_only(&ask)).await;
        let primary = &shards.primary_faults;
        primary.refuse_next("SearchShard", 1, Code::Unavailable);
        let replica = &shards.replica_faults;
        replica.refuse_after("SearchShard", 1, Code::Unavailable);
        let answer = search(&both, ask).await;
        replica.heal();
        check_whole(&name, &answer);
        check_cap(&name, &answer, true);
        assert_eq!(answer.status, QueryStatus::Warn as i32, "the failover");
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
    }
}

/// The same three ways on the streamed route: a stream scans the copy that
/// answered its seed, a hedge that won it or a replica that took over, and
/// when that copy fails, the other's answer has nothing of the seed's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_keeps_to_the_copy_that_answered_its_seed() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let limits = FanoutLimits {
        hedge_delay: Some(Duration::from_millis(5)),
        ..Default::default()
    };
    let hedged = shards
        .both()
        .with_limits(limits)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let both = shards
        .both()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let replica = shards
        .replica_only()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let primary = identified_coordinator(vec![shards.first.clone(), shards.primary.clone()])
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let faults = &shards.primary_faults;
    for q in 0..6 {
        let ask = seeded_request(&query_vector(q), Some(true));
        let want = search(&replica, ask.clone()).await;
        faults.slow_start("SearchShard", Duration::from_secs(20));
        let answer = search(&hedged, ask.clone()).await;
        faults.heal();
        check_whole("hedge", &answer);
        check_cap("hedge", &answer, false);
        check_by_the_replica(&format!("hedge, q{q}"), &answer);
        assert_eq!(documents(&answer.hits), documents(&want.hits), "q{q}");

        faults.refuse_next("SearchShard", 1, Code::Unavailable);
        let answer = search(&both, ask.clone()).await;
        check_whole("failover", &answer);
        check_cap("failover", &answer, false);
        assert_eq!(answer.status, QueryStatus::Warn as i32, "q{q}");
        assert_eq!(documents(&answer.hits), documents(&want.hits), "q{q}");

        let want = search(&primary, local_only(&ask)).await;
        faults.refuse_next("SearchShard", 1, Code::Unavailable);
        let lost = &shards.replica_faults;
        lost.refuse("StreamSearch", Code::Unavailable);
        let answer = search(&both, ask).await;
        lost.heal();
        check_whole("back to the primary", &answer);
        check_cap("back to the primary", &answer, true);
        assert_eq!(documents(&answer.hits), documents(&want.hits), "q{q}");
    }
}

/// A shard with one copy that is gone after the seed backs no cap either:
/// the shards that are left answer in full without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cap_measured_on_a_lost_shard_is_dropped() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let addrs = vec![shards.first.clone(), shards.primary.clone()];
    let fleet = identified_coordinator(addrs).with_stream_hnsw(false);
    let left = identified_coordinator(vec![shards.first.clone()]).with_stream_hnsw(false);
    let ask = seeded_request(&query_vector(2), Some(true));
    let want = search(&left, local_only(&ask)).await;
    let faults = &shards.primary_faults;
    faults.refuse_after("SearchShard", 1, Code::Unavailable);
    let answer = search(&fleet, ask).await;
    check_whole("lost", &answer);
    check_cap("lost", &answer, true);
    assert_eq!(answer.issues.len(), 1, "{:?}", answer.issues);
    assert_eq!(answer.issues[0].stage(), QueryStage::Dense);
    assert_eq!(documents(&answer.hits), documents(&want.hits));
}

/// The pass that runs again has only what is left of the request's time:
/// the replica needs half a second for each answer, so the first of its two
/// fits into nine tenths of a second and the second does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pass_without_the_cap_ends_with_the_requests_time() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let slow = Duration::from_millis(500);
    shards.replica_faults.slow_start("SearchShard", slow);
    let faults = &shards.primary_faults;
    faults.refuse_after("SearchShard", 1, Code::Unavailable);
    let ask = SearchRequest {
        query_timeout_ms: Some(900),
        ..seeded_request(&query_vector(3), Some(true))
    };
    let answer = search(&unary(shards.both()), ask).await;
    check_whole("late", &answer);
    check_cap("late", &answer, true);
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert!(answer.coverage.as_ref().unwrap().timed_out);
    let timed_out = QueryIssueReason::ShardTimeout;
    let late = answer.issues.iter().find(|i| i.reason() == timed_out);
    assert_eq!(late.expect("the timeout is said").shard, Some(1));
    assert_eq!(shards.replica_faults.calls("SearchShard"), 2);
}

/// The same on the streamed route: the primary answers the seed and
/// refuses the stream, and the replica needs half a second before each
/// stream it serves. The streams after the seed share what is left of the
/// request's nine tenths of a second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_pass_without_the_cap_ends_with_the_requests_time() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let slow = Duration::from_millis(500);
    shards.replica_faults.slow_start("StreamSearch", slow);
    shards
        .primary_faults
        .refuse("StreamSearch", Code::Unavailable);
    let ask = SearchRequest {
        query_timeout_ms: Some(900),
        ..seeded_request(&query_vector(3), Some(true))
    };
    let both = shards.both().with_stream_hnsw(true);
    let answer = search(&both, ask).await;
    check_whole("late", &answer);
    check_cap("late", &answer, true);
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert!(answer.coverage.as_ref().unwrap().timed_out);
    let timed_out = QueryIssueReason::ShardTimeout;
    let late = answer.issues.iter().find(|i| i.reason() == timed_out);
    assert_eq!(late.expect("the timeout is said").shard, Some(1));
    assert_eq!(shards.replica_faults.calls("StreamSearch"), 2);
}

/// The gate's own controls tune the main pass; the seed pass, which prunes
/// nothing, must not hand its shards controls they refuse without pruning.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_that_tunes_its_gate_runs_the_seeded_cap() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let tuned = [
        (Some(1_000_000), None),
        (None, Some(1)),
        (Some(1_000_000), Some(1)),
    ];
    for stream in [false, true] {
        let coordinator = coordinator(&addrs)
            .with_stream_search(stream)
            .with_stream_hnsw(true);
        for (greediness, clamp) in tuned {
            let ask = SearchRequest {
                floor_greediness_ppm: greediness,
                floor_clamp_min: clamp,
                ..seeded_request(&query_vector(1), Some(false))
            };
            let name = format!("stream {stream} {greediness:?} {clamp:?}");
            let answer = search(&coordinator, ask).await;
            check_cap(&name, &answer, false);
            assert_eq!(answer.hits.len(), K as usize, "{name}");
            assert!(answer.shards_floor_pruned > 0, "{name}: no walk pruned");
        }
    }
}

/// Each gate control still reaches the walks of the main pass: a gate that
/// opens at once makes them do less work, and a clamp above every shard's
/// rows keeps it shut, so nothing prunes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_main_pass_walks_under_the_requests_gate_controls() {
    let (addrs, _handles) = fleet(&Faults::default()).await;
    let unary = coordinator(&addrs).with_stream_search(false);
    let streamed = coordinator(&addrs)
        .with_stream_search(true)
        .with_stream_hnsw(true);
    // Per route, the work of the main pass's walks and how many pruned.
    let work = async |greediness, clamp| {
        let filters = RequestFilters {
            floor_greediness_ppm: greediness,
            floor_clamp_min: clamp,
            ..seeded()
        };
        let mut total = [(0, 0); 2];
        for q in 0..6 {
            let query = query_vector(q);
            let one = unary.fanout_search("gate", &query, K, false, &filters);
            for stats in one.await.unwrap().shard_stats.iter().flatten() {
                total[0].0 += stats.candidates_collected;
                total[0].1 += stats.floor_pruned;
            }
            let many = streamed.fanout_stream_search("gate", &query, K, None, &filters);
            let many = many.await.unwrap();
            total[1].0 += many.summaries.iter().map(|s| s.blocks_scanned).sum::<u64>();
            total[1].1 += many.shards_floor_pruned;
        }
        total
    };
    let untuned = work(None, None).await;
    let eager = work(Some(1_000_000), None).await;
    let shut = work(None, Some(u32::MAX)).await;
    for (route, name) in ["unary", "stream"].into_iter().enumerate() {
        let told = format!("{name}: untuned {untuned:?} eager {eager:?} shut {shut:?}");
        assert!(untuned[route].1 > 0, "{told}");
        assert!(eager[route].0 < untuned[route].0, "greediness lost, {told}");
        assert_eq!(shut[route].1, 0, "clamp lost, {told}");
    }
}

/// A row of the answer that only the seed pass returned carries the same
/// rerank candidate as one the main pass sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_only_the_seed_found_keep_their_rerank_candidates() {
    let unary = identity_fleet().await;
    for stream in [false, true] {
        let coordinator = unary
            .clone()
            .with_stream_search(stream)
            .with_stream_hnsw(true);
        for q in 20..26 {
            let ask = SearchRequest {
                include_rerank_candidate: true,
                floor_greediness_ppm: Some(1_000_000),
                floor_clamp_min: Some(1),
                ..seeded_request(&query_vector(q), Some(false))
            };
            let answer = search(&coordinator, ask).await;
            for hit in &answer.hits {
                let text = hit.rerank_candidate.as_ref().map(|row| row.text.as_str());
                let want = format!("seeded doc {}", hit.vector_id);
                assert_eq!(text, Some(want.as_str()), "stream {stream} q{q}");
            }
        }
    }
}

/// The primary answers the seed and is gone for the stream, which the
/// replica answers: the run without the cap asks the replica alone, and the
/// answer still says that the primary failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_that_loses_the_copy_of_its_seed_still_tells_of_the_failover() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let both = shards
        .both()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let replica = shards
        .replica_only()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let ask = seeded_request(&query_vector(4), Some(true));
    let want = search(&replica, local_only(&ask)).await;
    shards
        .primary_faults
        .refuse("StreamSearch", Code::Unavailable);
    let answer = search(&both, ask).await;
    check_whole("stream", &answer);
    check_cap("stream", &answer, true);
    assert_eq!(answer.status, QueryStatus::Warn as i32, "the failover");
    let reasons: Vec<_> = answer.issues.iter().map(|i| i.reason()).collect();
    assert_eq!(reasons, [QueryIssueReason::ReplicaFailover]);
    assert_eq!(documents(&answer.hits), documents(&want.hits));
}

/// Both copies fail in the stream under the cap, each after part of its
/// scan. The run without the cap prunes under none of their rows, so the
/// answer names the lost shard and no row pruned by a dropped one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_a_dropped_stream_pruned_with_are_not_told_of() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let both = shards
        .both()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let left = identified_coordinator(vec![shards.first.clone()])
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let ask = seeded_request(&query_vector(5), Some(true));
    let want = search(&left, local_only(&ask)).await;
    shards.primary_faults.fail_after_rows(Code::Unavailable);
    shards.replica_faults.fail_after_rows(Code::Unavailable);
    let answer = search(&both, ask).await;
    check_whole("stream", &answer);
    check_cap("stream", &answer, true);
    let reasons: Vec<_> = answer.issues.iter().map(|i| i.reason()).collect();
    assert!(
        !reasons.contains(&QueryIssueReason::PrunedByDroppedRows),
        "{reasons:?}"
    );
    assert_eq!(documents(&answer.hits), documents(&want.hits));
}

/// A stream that also resolves rerank candidates stays open after its scan.
/// A copy that breaks there costs neither the query nor a row: it runs again
/// with the shard on its other copy, seeded or not, whichever copy broke,
/// and also for a request that refuses a partial answer. Half of the cases
/// break before the candidates are asked for, the others after they are sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_breaks_while_candidates_are_resolved_gives_way_to_the_other() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let both = shards
        .both()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let primary = identified_coordinator(vec![shards.first.clone(), shards.primary.clone()])
        .with_stream_search(true)
        .with_stream_hnsw(true);
    let replica = shards
        .replica_only()
        .with_stream_search(true)
        .with_stream_hnsw(true);
    for (seeded, partial, replica_breaks) in [
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let name = format!("seeded {seeded}, partial {partial}, replica breaks {replica_breaks}");
        let ask = SearchRequest {
            include_rerank_candidate: true,
            ..seeded_request(&query_vector(6), Some(partial))
        };
        let plain = local_only(&ask);
        let (left, broken) = if replica_breaks {
            // The replica is scanned first because it answered the seed.
            let refused = Code::Unavailable;
            shards.primary_faults.refuse("SearchShard", refused);
            (&primary, &shards.replica_faults)
        } else {
            (&replica, &shards.primary_faults)
        };
        if partial {
            broken.scan_then_fail(Code::Unavailable);
        } else {
            broken.rows_then_fail(Code::Unavailable);
        }
        let answer = search(&both, if seeded { ask } else { plain.clone() }).await;
        shards.primary_faults.heal();
        shards.replica_faults.heal();
        let want = search(left, plain).await;
        check_whole(&name, &answer);
        assert_eq!(documents(&answer.hits), documents(&want.hits), "{name}");
        assert!(
            answer.hits.iter().all(|hit| hit.rerank_candidate.is_some()),
            "{name}"
        );
        assert_eq!(answer.seeded_cap_dropped, seeded, "{name}");
        let reasons: Vec<_> = answer.issues.iter().map(|i| i.reason()).collect();
        assert_eq!(reasons, [QueryIssueReason::ReplicaFailover], "{name}");
    }
}

/// With both copies broken the query leaves the shard out, or ends with an error that
/// names it when every shard is wanted, after each copy was asked once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_copies_that_break_while_candidates_are_resolved_cost_the_query_their_shard() {
    let shards = TwoCopies::serve(IDENTIFIED).await;
    let streaming = |coordinator: CoordinatorServiceImpl| {
        let coordinator = coordinator.with_stream_search(true);
        coordinator.with_stream_hnsw(true)
    };
    let both = streaming(shards.both());
    let faults = [&shards.primary_faults, &shards.replica_faults];
    for copy in faults {
        copy.rows_then_fail(Code::Unavailable);
    }
    let asked = || faults.map(|copy| copy.calls("StreamSearch"));
    let ask = |partial| SearchRequest {
        include_rerank_candidate: true,
        allow_partial_results: Some(partial),
        ..local_only(&seeded_request(&query_vector(6), Some(true)))
    };
    let answer = search(&both, ask(true)).await;
    assert_eq!(asked(), [1, 1]);
    let alone = streaming(identified_coordinator(vec![shards.first.clone()]));
    let want = search(&alone, ask(true)).await;
    assert_eq!(documents(&answer.hits), documents(&want.hits));
    assert_eq!(answer.coverage.unwrap().shards_missing, 1);
    let named = answer.issues.iter().all(|issue| issue.shard == Some(1));
    assert!(named, "{:?}", answer.issues);

    let error = both.search(Request::new(ask(false))).await.unwrap_err();
    assert!(error.message().contains("shard 1"), "{error}");
    assert_eq!(asked(), [2, 2]);
}
