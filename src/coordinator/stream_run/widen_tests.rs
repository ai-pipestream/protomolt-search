//! Shards that pause until all of them have finished their first beam: the
//! bar they are told, that it is the same in whatever order they finish,
//! and that the answer a shard gave stands however its wait ends.

use super::*;
use crate::pb::{StreamUnsettled, StreamWidenBar, StreamWidening};

#[path = "widen_alone_tests.rs"]
mod widen_alone_tests;
#[path = "widen_race_tests.rs"]
mod widen_race_tests;

const A: CopyTag = CopyTag::first(0);
const B: CopyTag = CopyTag::first(1);

fn query(filters: &RequestFilters) -> StreamQuery<'_> {
    StreamQuery {
        request_id: "widen",
        vector: &[1.0],
        k: 2,
        initial_floor: None,
        filters,
        collect: Collect::Rows,
    }
}

fn scan(emitted: u64, best: &[f32], paused: u32) -> StreamSearchSummary {
    StreamSearchSummary {
        status: QueryStatus::Success as i32,
        emitted,
        scoring_fingerprint: "test-space".into(),
        best_scores: best.to_vec(),
        widening: Some(StreamWidening {
            paused,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn settled(emitted: u64, best: &[f32], paused: u32) -> StreamSearchResponse {
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(scan(
            emitted, best, paused,
        ))),
    }
}

fn unsettled(emitted: u64, best: &[f32]) -> StreamSearchResponse {
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Unsettled(
            StreamUnsettled {
                scan: Some(scan(emitted, best, 1)),
            },
        )),
    }
}

/// The bars `requests` holds by now.
fn bars(requests: &mut mpsc::Receiver<StreamSearchRequest>) -> Vec<StreamWidenBar> {
    let mut bars = Vec::new();
    while let Ok(request) = requests.try_recv() {
        if let Some(stream_search_request::Payload::WidenBar(bar)) = request.payload {
            bars.push(bar);
        }
    }
    bars
}

/// Read what waits on the merged lane, as the collection loop would.
async fn take(run: &mut StreamRun<'_>, coordinator: &CoordinatorServiceImpl) -> Result<(), Status> {
    let until = tokio::time::Instant::now() + SHARD_TIMEOUT;
    while let Some(delivery) = run.fanout.queued_delivery() {
        run.inbound(coordinator, delivery)?;
        run.widen(coordinator, until).await?;
    }
    Ok(())
}

async fn send(shards: &Shards, from: CopyTag, messages: Vec<StreamSearchResponse>) {
    for message in messages {
        shards
            .replies
            .send((from, Ok(Some(message))))
            .await
            .unwrap();
    }
}

fn ids(result: &StreamRunResult) -> Vec<u64> {
    result.hits.iter().map(|hit| hit.vector_id).collect()
}

fn skipped(result: &StreamRunResult) -> u32 {
    crate::coordinator::results::widenings_skipped(&result.summaries)
}

/// The request says of each of `shards` that it skipped a wider walk, and
/// so is no success, though no shard is lost.
fn says_skipped(coordinator: &CoordinatorServiceImpl, shards: &[u32]) {
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.status, QueryStatus::Warn);
    let skipped = crate::pb::QueryIssueReason::WideningSkipped as i32;
    let told: Vec<(i32, Option<u32>, i32)> = (outcome.issues.iter())
        .map(|issue| (issue.reason, issue.shard, issue.stage))
        .collect();
    let dense = QueryStage::Dense as i32;
    let want: Vec<_> = (shards.iter())
        .map(|shard| (skipped, Some(*shard), dense))
        .collect();
    assert_eq!(told, want);
    assert!(!outcome
        .issues
        .iter()
        .any(crate::query_status::is_shard_loss));
    assert_eq!(outcome.coverage.shards_missing, 0);
    assert_eq!(outcome.coverage.shards_partial, 0);
}

/// Shard A found 0.9 and 0.5, shard B 0.8 and 0.4. The bar of two rows is
/// the fourth.
fn from_a() -> Vec<StreamSearchResponse> {
    vec![one_row(1, 0.9, b"a"), unsettled(1, &[0.9, 0.5])]
}

fn from_b() -> Vec<StreamSearchResponse> {
    vec![one_row(11, 0.8, b"b"), unsettled(1, &[0.8, 0.4])]
}

#[tokio::test(start_paused = true)]
async fn paused_shards_are_told_one_bar_once_all_have_come_that_far() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    for b_first in [false, true] {
        let (mut run, mut shards) = two_shard_run(query(&filters));
        let mut order = vec![(A, from_a()), (B, from_b())];
        if b_first {
            order.reverse();
        }
        for (shard, messages) in order {
            for requests in &mut shards.requests {
                assert_eq!(bars(requests), [], "told before the last");
            }
            send(&shards, shard, messages).await;
            take(&mut run, &coordinator).await.unwrap();
        }
        for requests in &mut shards.requests {
            assert_eq!(bars(requests), [StreamWidenBar { score: Some(0.4) }]);
        }
        // A finds a better row past the bar, B finds nothing.
        send(
            &shards,
            A,
            vec![one_row(2, 0.85, b"a2"), settled(2, &[0.9, 0.5], 1)],
        )
        .await;
        send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
        run.collect(&coordinator).await.unwrap();
        let result = run.finish(&coordinator).await.unwrap();
        assert_eq!(ids(&result), [1, 2]);
        assert_eq!(skipped(&result), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_settled_counts_for_the_bar_and_is_not_told_it() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let (mut run, mut shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    send(
        &shards,
        B,
        vec![one_row(11, 0.8, b"b"), settled(1, &[0.8], 0)],
    )
    .await;
    take(&mut run, &coordinator).await.unwrap();
    // Three rows between them, and the bar is the fourth.
    assert_eq!(
        bars(&mut shards.requests[0]),
        [StreamWidenBar { score: None }]
    );
    assert_eq!(bars(&mut shards.requests[1]), []);
}

#[tokio::test(start_paused = true)]
async fn the_answer_of_a_paused_shard_that_fails_stands_and_is_reported() {
    let filters = RequestFilters::default();
    for (told, closes) in [(false, false), (false, true), (true, false), (true, true)] {
        // A query that takes no partial answer: this one is not partial.
        let coordinator = scoped(false);
        let (mut run, mut shards) = two_shard_run(query(&filters));
        send(&shards, A, from_a()).await;
        if told {
            send(&shards, B, from_b()).await;
        }
        take(&mut run, &coordinator).await.unwrap();
        assert_eq!(bars(&mut shards.requests[0]).len(), usize::from(told));
        let end = if closes {
            Ok(None)
        } else {
            Err(Status::unavailable("shard A went away"))
        };
        shards.replies.send((A, end)).await.unwrap();
        // What it had queued counts no more.
        send(&shards, A, vec![one_row(3, 0.95, b"late")]).await;
        if !told {
            send(&shards, B, from_b()).await;
        }
        take(&mut run, &coordinator).await.unwrap();
        let bar = bars(&mut shards.requests[1]);
        assert_eq!(bar, [StreamWidenBar { score: Some(0.4) }], "told once");
        send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
        run.collect(&coordinator).await.unwrap();
        let result = run.finish(&coordinator).await.unwrap();
        assert_eq!(ids(&result), [1, 11]);
        assert_eq!(skipped(&result), 1);
        says_skipped(&coordinator, &[0]);
        let outcome = coordinator.request_outcome().unwrap();
        assert_eq!(outcome.coverage.shards_complete, 2);
    }
}

/// A paused shard whose stream fails gave an answer that stands, so its
/// failure ended nothing: a search that takes no partial answer does not
/// count the shard among those that failed it, though its health is marked.
#[tokio::test(start_paused = true)]
async fn a_paused_shard_that_fails_does_not_fail_a_whole_answer() {
    let filters = RequestFilters::default();
    let coordinator = scoped(false);
    let (mut run, mut shards) = two_shard_run(query(&filters));
    in_the_request(&mut run, &coordinator);
    send(&shards, A, from_a()).await;
    send(&shards, B, from_b()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(bars(&mut shards.requests[0]).len(), 1);
    let gone = Status::unavailable("shard A went away");
    shards.replies.send((A, Err(gone))).await.unwrap();
    send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1, 11]);
    assert_eq!(
        coordinator.children_that_failed_a_whole_answer(),
        [0usize; 0]
    );
    says_skipped(&coordinator, &[0]);
}

/// A shard told the bar that stops while it goes on sends an `Abandoned`
/// summary: its answer up to the pause stands, with the late rows it sent,
/// and it is counted as a widening skipped.
#[tokio::test(start_paused = true)]
async fn a_shard_that_stops_while_it_goes_on_keeps_its_answer_to_the_pause() {
    let filters = RequestFilters::default();
    let coordinator = scoped(false);
    let (mut run, mut shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    send(&shards, B, from_b()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(bars(&mut shards.requests[0]).len(), 1);
    let stopped = StreamSearchSummary {
        status: QueryStatus::Warn as i32,
        end_reason: crate::pb::StreamEndReason::Abandoned as i32,
        ..scan(2, &[0.9, 0.5], 1)
    };
    let stopped = StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(stopped)),
    };
    send(&shards, A, vec![one_row(2, 0.85, b"a2"), stopped]).await;
    send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1, 2]);
    assert_eq!(skipped(&result), 1);
    says_skipped(&coordinator, &[0]);
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.coverage.shards_complete, 2);
}

#[tokio::test(start_paused = true)]
async fn paused_shards_stand_when_time_runs_out() {
    let filters = RequestFilters::default();
    // B never finishes its scan: it is lost, and A keeps its answer.
    let coordinator = scoped(true);
    let (mut run, shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1]);
    assert_eq!(skipped(&result), 1);
    let outcome = coordinator.request_outcome().unwrap();
    assert_eq!(outcome.coverage.shards_complete, 1);
    assert_eq!(outcome.coverage.shards_missing, 1);

    // Both were told and neither ends: nothing is lost.
    let coordinator = scoped(false);
    let (mut run, shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    send(&shards, B, from_b()).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!(ids(&result), [1, 11]);
    assert_eq!(skipped(&result), 2);
    says_skipped(&coordinator, &[0, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_shard_whose_own_wait_ended_first_is_taken_at_its_word() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let (mut run, mut shards) = two_shard_run(query(&filters));
    send(&shards, A, from_a()).await;
    let mut gave_up = scan(1, &[0.9, 0.5], 1);
    gave_up.widening.as_mut().unwrap().skipped_wait_ended = 1;
    let gave_up = StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Summary(gave_up)),
    };
    send(&shards, A, vec![gave_up]).await;
    send(&shards, B, from_b()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(
        bars(&mut shards.requests[1]),
        [StreamWidenBar { score: Some(0.4) }],
        "the scores it reported still count"
    );
    send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!((ids(&result), skipped(&result)), (vec![1, 11], 1));
    says_skipped(&coordinator, &[0]);
}

#[tokio::test(start_paused = true)]
async fn a_shard_that_breaks_the_protocol_fails_the_query() {
    let filters = RequestFilters::default();
    let not_asked = RequestFilters {
        floor_prune: Some(true),
        ..Default::default()
    };
    let abandoned = StreamUnsettled {
        scan: Some(StreamSearchSummary {
            status: QueryStatus::Warn as i32,
            ..scan(1, &[], 1)
        }),
    };
    let abandoned = StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Unsettled(abandoned)),
    };
    for (filters, messages, says) in [
        (&not_asked, from_a(), "unasked or twice"),
        (&filters, [from_a(), from_a()].concat(), "unasked or twice"),
        (
            &filters,
            vec![unsettled(0, &[]), unsettled(0, &[])],
            "unasked or twice",
        ),
        (&filters, vec![abandoned], "stopped before completing"),
    ] {
        let coordinator = scoped(true);
        let (mut run, shards) = two_shard_run(query(filters));
        send(&shards, A, messages).await;
        let error = take(&mut run, &coordinator).await.unwrap_err();
        assert!(error.message().contains(says), "{error}");
    }
}

/// A shard that was told the bar and gives up on its wider walk has still
/// given the answer of its first beam.
#[tokio::test(start_paused = true)]
async fn the_answer_of_a_shard_that_abandons_its_wider_walk_stands() {
    let filters = RequestFilters::default();
    for partial in [false, true] {
        let coordinator = scoped(partial);
        let (mut run, shards) = two_shard_run(query(&filters));
        send(&shards, A, from_a()).await;
        send(&shards, B, from_b()).await;
        take(&mut run, &coordinator).await.unwrap();
        let gave_up = StreamSearchSummary {
            status: QueryStatus::Warn as i32,
            end_reason: crate::pb::StreamEndReason::Abandoned as i32,
            ..scan(1, &[0.9, 0.5], 1)
        };
        let gave_up = StreamSearchResponse {
            payload: Some(stream_search_response::Payload::Summary(gave_up)),
        };
        send(&shards, A, vec![gave_up]).await;
        send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
        run.collect(&coordinator).await.unwrap();
        let result = run.finish(&coordinator).await.unwrap();
        assert_eq!((ids(&result), skipped(&result)), (vec![1, 11], 1));
        says_skipped(&coordinator, &[0]);
    }
}

#[test]
fn a_query_whose_scores_depend_on_timing_or_whose_rows_wait_does_not_widen_together() {
    let plain = RequestFilters::default();
    assert!(query(&plain).widens_together(2));
    assert!(!query(&plain).widens_together(1));
    let parents = StreamQuery {
        collect: Collect::Parents,
        ..query(&plain)
    };
    assert!(!parents.widens_together(2));
    let set: [fn(&mut RequestFilters); 6] = [
        |f| f.widen_alone = true,
        |f| f.include_rerank_candidate = true,
        |f| f.floor_prune = Some(true),
        |f| f.share_first_lambda = Some(1.0),
        |f| f.max_opportunistic_hops = Some(1),
        |f| f.exact_fp32_scan = true,
    ];
    for (which, set) in set.iter().enumerate() {
        let mut filters = RequestFilters::default();
        set(&mut filters);
        assert!(!query(&filters).widens_together(2), "{which}");
    }
}
