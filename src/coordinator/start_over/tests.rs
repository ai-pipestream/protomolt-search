use std::sync::Mutex;

use tonic::Code;

use super::*;
use crate::pb::QueryIssueReason::{ReplicaFailover, ShardTimeout, ShardUnavailable, StartedOver};
use crate::pb::{Bm25SearchResponse, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage};
use crate::query_status::{both_failed, lacks_a_child_status};

/// What one run of the search does: loses shards, or fails.
pub(super) type Run = fn(&CoordinatorServiceImpl) -> Result<(), Status>;

/// Three shards, the first two with a replica.
pub(super) fn fleet() -> CoordinatorServiceImpl {
    let at = |names: &[&str]| -> Vec<String> { names.iter().map(|it| it.to_string()).collect() };
    let replicas = at(&["http://a2", "http://b2"]).into_iter().map(Some);
    CoordinatorServiceImpl::new(at(&["http://a", "http://b", "http://c"]))
        .with_replicas(replicas.chain([None]).collect())
}

pub(super) fn partial() -> RequestAsks {
    RequestAsks {
        allow_partial_results: Some(true),
        ..Default::default()
    }
}

pub(super) fn strict() -> RequestAsks {
    RequestAsks {
        allow_partial_results: Some(false),
        ..Default::default()
    }
}

/// Serve a search whose runs do as `runs` say, in turn; one past them never ends.
/// Returns its answer and the request each run was given.
pub(super) async fn serve(
    service: &CoordinatorServiceImpl,
    asks: RequestAsks,
    runs: &[Run],
) -> (
    Result<Bm25SearchResponse, Status>,
    Vec<CoordinatorServiceImpl>,
) {
    let seen = Mutex::new(Vec::new());
    let body = |run: CoordinatorServiceImpl| {
        let mut seen = seen.lock().unwrap();
        let does = runs.get(seen.len()).copied();
        seen.push(run.clone());
        async move {
            match does {
                Some(does) => does(&run)?,
                None => std::future::pending().await,
            }
            run.every_shard_answered(None);
            let mut answer = Bm25SearchResponse::default();
            answer.set_outcome(run.disclosed_outcome()?);
            Ok(answer)
        }
    };
    let answer = service.serve_search(asks, None, body).await;
    (answer, seen.into_inner().unwrap())
}

/// The run goes on without `shard`, or fails when it may not.
fn lose(run: &CoordinatorServiceImpl, shard: usize, error: Status) -> Result<(), Status> {
    match run.lose_shard(shard, QueryStage::Lexical, &error, Duration::ZERO) {
        true => Ok(()),
        false => Err(error),
    }
}

fn lose_first(run: &CoordinatorServiceImpl) -> Result<(), Status> {
    lose(run, 0, Status::unavailable("gone"))
}

fn lose_last(run: &CoordinatorServiceImpl) -> Result<(), Status> {
    lose(run, 2, Status::unavailable("gone too"))
}

/// The first shard is a relay that scans without one of its three children.
fn scan_without_a_child(run: &CoordinatorServiceImpl) -> Result<(), Status> {
    let (coverage, lost) = without_a_child();
    run.first_read_told(0, Some(coverage), vec![lost])?;
    run.shard_answered(ShardReport {
        shard: 0,
        stage: QueryStage::Dense,
        rows: 1,
        elapsed: Duration::ZERO,
        by_replica: false,
    });
    Ok(())
}

/// What the relay at shard 0 tells when one of its three children is gone.
fn without_a_child() -> (QueryCoverage, QueryIssue) {
    let coverage = QueryCoverage {
        shards_planned: 3,
        shards_complete: 2,
        shards_missing: 1,
        ..Default::default()
    };
    let lost = QueryIssue {
        reason: ShardUnavailable as i32,
        shard: Some(1),
        ..Default::default()
    };
    (coverage, lost)
}

pub(super) fn whole(_: &CoordinatorServiceImpl) -> Result<(), Status> {
    Ok(())
}

pub(super) fn reasons(answer: &Bm25SearchResponse) -> Vec<(Option<u32>, QueryIssueReason)> {
    let told = answer.issues.iter();
    told.map(|issue| (issue.shard, issue.reason())).collect()
}

#[tokio::test]
async fn the_second_run_reads_the_other_copy_alone_in_what_is_left_of_the_time() {
    for asks in [partial(), strict()] {
        let (answer, runs) = serve(&fleet(), asks, &[lose_first, whole]).await;
        let answer = answer.unwrap();
        assert_eq!(answer.shards_complete(), 3);
        let told = [(Some(0), ReplicaFailover), (Some(0), StartedOver)];
        let mut found = reasons(&answer);
        found.sort_by_key(|(_, reason)| *reason as i32);
        assert_eq!(found, told);
        let [first, second] = &runs[..] else {
            panic!("{} runs", runs.len());
        };
        assert_eq!(second.node_addrs, ["http://a2", "http://b", "http://c"]);
        // The copy that failed does not come back as the replica of the other.
        assert_eq!(second.replica_addrs, [None, Some("http://b2".into()), None]);
        let deadlines = |run: &CoordinatorServiceImpl| {
            let scope = run.entered().unwrap();
            (scope.query_deadline(), scope.budget())
        };
        assert_eq!(deadlines(first), deadlines(second));
    }
}

/// The versions of a cursor are those of the copies its page was read from.
#[tokio::test]
async fn a_next_page_does_not_start_over() {
    let page = RequestAsks {
        has_cursor: true,
        ..partial()
    };
    let (answer, runs) = serve(&fleet(), page, &[lose_first, whole]).await;
    assert_eq!(answer.unwrap_err().message(), "gone");
    assert_eq!(runs.len(), 1);
}

#[tokio::test]
async fn a_refused_search_a_moved_version_and_a_shard_lost_on_both_copies_end_it() {
    let refused: [(Run, Code); 4] = [
        (
            |run| lose(run, 0, Status::invalid_argument("no")),
            Code::InvalidArgument,
        ),
        (
            |run| lose(run, 0, Status::permission_denied("no")),
            Code::PermissionDenied,
        ),
        (
            |run| {
                lose(
                    run,
                    0,
                    crate::stats_identity::stale_stats_epoch_status("moved"),
                )
            },
            Code::FailedPrecondition,
        ),
        (
            |run| {
                let gone = Status::unavailable("gone");
                lose(run, 0, both_failed(0, &gone, &gone))
            },
            Code::Unavailable,
        ),
    ];
    for (run, code) in refused {
        let (answer, runs) = serve(&fleet(), strict(), &[run, whole]).await;
        assert_eq!((answer.unwrap_err().code(), runs.len()), (code, 1));
    }
}

#[tokio::test]
async fn a_stream_that_has_shown_rows_does_not_start_over() {
    let shows = |run: &CoordinatorServiceImpl| {
        let progress = run.query_progress.as_ref().unwrap();
        progress.sender.send_replace(Some(QueryProgress {
            phase: crate::pb::QueryStreamPhase::Unspecified,
            hits: vec![(1, 1.0)],
            scoring_fingerprint: String::new(),
        }));
        lose_first(run)
    };
    for (first, count) in [(lose_first as Run, 2), (shows, 1)] {
        let (sender, _held) = tokio::sync::watch::channel(None);
        let service = fleet().with_query_progress(sender);
        let (answer, runs) = serve(&service, strict(), &[first, whole]).await;
        assert_eq!(runs.len(), count);
        assert_eq!(answer.is_ok(), count == 2);
    }
}

#[tokio::test]
async fn of_two_partial_answers_the_caller_gets_the_one_that_lacks_less() {
    let worse: Run = |run| {
        lose_last(run)?;
        lose(run, 1, Status::deadline_exceeded("slow"))
    };
    let (answer, runs) = serve(&fleet(), partial(), &[lose_first, worse]).await;
    let answer = answer.unwrap();
    assert_eq!((runs.len(), answer.shards_complete()), (2, 2));
    let told = [(Some(0), ShardUnavailable), (Some(0), StartedOver)];
    assert_eq!(reasons(&answer), told, "the first run's, and the word");

    // An answer in hand is not given up for one that has no more shards.
    let (answer, runs) = serve(&fleet(), partial(), &[lose_first, lose_last]).await;
    assert_eq!((runs.len(), reasons(&answer.unwrap())), (2, told.to_vec()));
}

/// Whoever sees a part of the data learns that the search started over, and
/// nothing of the nodes, whichever run's answer they get.
#[tokio::test]
async fn a_caller_under_a_grant_is_not_told_which_copy_failed() {
    let mut service = fleet();
    service.document_visibility = Some(Default::default());
    let fails: Run = |_| Err(Status::unavailable("http://a2 is gone"));
    for second in [whole as Run, fails] {
        let (answer, runs) = serve(&service, partial(), &[lose_first, second]).await;
        let answer = answer.unwrap();
        assert_eq!(runs.len(), 2);
        assert!(reasons(&answer).contains(&(Some(0), StartedOver)));
        for issue in &answer.issues {
            assert_eq!((&issue.target[..], &issue.detail[..]), ("", ""));
        }
    }
}

/// The answer in hand reaches the caller before the search runs out of time.
#[tokio::test]
async fn a_second_run_that_does_not_end_leaves_time_for_the_first_answer() {
    let limit = Duration::from_millis(1_000);
    let asks = RequestAsks {
        query_timeout_ms: Some(1_000),
        ..partial()
    };
    let asked = Instant::now();
    let (answer, runs) = serve(&fleet(), asks, &[lose_first]).await;
    assert!(asked.elapsed() < limit, "{:?}", asked.elapsed());
    assert_eq!((runs.len(), answer.unwrap().shards_complete()), (2, 2));
}

#[tokio::test]
async fn a_shard_lost_without_another_copy_stays_out_of_the_second_run() {
    let both: Run = |run| {
        lose(run, 2, Status::deadline_exceeded("slow"))?;
        lose_first(run)
    };
    let second: Run = |run| {
        assert!(run.shard_lost(2) && !run.shard_lost(0));
        // A run that is dropped and begins again still tells of it.
        run.forget_dropped_run();
        Ok(())
    };
    let (answer, runs) = serve(&fleet(), partial(), &[both, second]).await;
    let answer = answer.unwrap();
    assert_eq!((runs.len(), answer.shards_complete()), (2, 2));
    let told = reasons(&answer);
    assert!(told.contains(&(Some(2), ShardTimeout)), "{told:?}");
    assert!(told.contains(&(Some(0), StartedOver)), "{told:?}");
    assert!(answer.coverage.unwrap().timed_out);
}

/// A shard whose replica was read is read again at its primary.
#[tokio::test]
async fn the_other_copy_is_the_one_the_run_did_not_read() {
    let on_replica: Run = |run| {
        let mut on_replica = run.clone();
        on_replica.node_addrs[0] = "http://a2".into();
        lose_first(&on_replica)
    };
    let (answer, runs) = serve(&fleet(), strict(), &[on_replica, whole]).await;
    assert_eq!(reasons(&answer.unwrap()), [(Some(0), StartedOver)]);
    assert_eq!(runs[1].node_addrs[0], "http://a");
}

/// The first shard's replica answers from the start, and a shard with one copy
/// ends the search: the same copies would only be read again.
#[tokio::test]
async fn a_second_run_that_would_read_the_same_copies_is_not_tried() {
    let ends: Run = |run| {
        run.shard_failed_over(0, QueryStage::Admission, &Status::unavailable("gone"));
        lose_last(run)
    };
    for (asks, ok) in [(strict(), false), (partial(), true)] {
        let (answer, runs) = serve(&fleet(), asks, &[ends, whole]).await;
        assert_eq!((answer.is_ok(), runs.len()), (ok, 1));
    }
}

/// A shard whose answer the search does without fails beside one that ends it, in
/// either order. It has no other copy, and that is no reason to give up.
#[tokio::test]
async fn a_shard_the_search_does_without_keeps_no_second_run_away() {
    async fn call(run: &CoordinatorServiceImpl, error: Status) {
        let until = Instant::now() + Duration::from_secs(60);
        let call = run.shard_call(2, until).dispensable();
        let answer: Result<(), _> = call.answer("a check", async { Err(error) }).await;
        assert!(answer.is_err());
    }
    for (code, runs) in [(Code::Unavailable, 2), (Code::Internal, 1)] {
        for before in [true, false] {
            let count = std::sync::atomic::AtomicUsize::new(0);
            let body = |run: CoordinatorServiceImpl| {
                let first = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                async move {
                    if first && before {
                        call(&run, Status::new(code, "not needed")).await;
                    }
                    let ended = if first { lose_first(&run) } else { Ok(()) };
                    if first && !before {
                        call(&run, Status::new(code, "not needed")).await;
                    }
                    ended.map(|()| Bm25SearchResponse::default())
                }
            };
            let answer = fleet().serve_search(strict(), None, body).await;
            assert_eq!(answer.is_ok(), runs == 2, "{code:?}, before {before}");
            assert_eq!(count.into_inner(), runs, "{code:?}, before {before}");
        }
    }
}

/// Two shards have failed, and a run ends with the first that does: each run goes on to
/// the other copy of one more, and stays with it.
#[tokio::test]
async fn a_search_without_an_answer_goes_on_while_a_shard_has_another_copy() {
    let lose_second: Run = |run| lose(run, 1, Status::unavailable("gone too"));
    let orders = [
        ([lose_first as Run, lose_second], [0, 1]),
        ([lose_second, lose_first], [1, 0]),
    ];
    for ([one, two], order) in orders {
        let (answer, runs) = serve(&fleet(), strict(), &[one, two, whole]).await;
        assert_eq!(runs.len(), 3);
        let copies = ["http://a2", "http://b2"];
        assert_eq!(runs[1].node_addrs[order[0]], copies[order[0]]);
        assert_eq!(runs[2].node_addrs[..2], copies);
        let mut told = reasons(&answer.unwrap());
        told.retain(|(_, reason)| *reason == StartedOver);
        told.sort_by_key(|(shard, _)| *shard);
        assert_eq!(told, [(Some(0), StartedOver), (Some(1), StartedOver)]);
        // Both copies of one failed.
        let (answer, runs) = serve(&fleet(), strict(), &[one, one, whole]).await;
        assert_eq!((answer.is_err(), runs.len()), (true, 2));
    }
}

/// However many runs there were, the error names the first failure and the last, and each
/// once.
#[tokio::test]
async fn a_search_that_no_run_answered_names_the_first_failure_and_the_last() {
    let lose_second: Run = |run| lose(run, 1, Status::resource_exhausted("too busy"));
    let (answer, runs) = serve(&fleet(), strict(), &[lose_first, lose_second, lose_last]).await;
    let error = answer.unwrap_err();
    assert_eq!((runs.len(), error.code()), (3, Code::Unavailable));
    let told =
        "gone; the search started over 2 times, the last time on the shard's other copy: gone too";
    assert_eq!(error.message(), told);
    let (answer, _) = serve(&fleet(), strict(), &[lose_first, lose_last]).await;
    let told = "gone; the search started over on the shard's other copy: gone too";
    assert_eq!(answer.unwrap_err().message(), told);
}

/// A copy that is too busy starts one more run. The next copy that fails starts none, or
/// a fleet that is too busy would get a run from each search for each of its shards.
#[tokio::test]
async fn a_copy_that_is_too_busy_starts_one_more_run() {
    let busy: Run = |run| lose(run, 0, Status::resource_exhausted("busy"));
    let busy_too: Run = |run| lose(run, 1, Status::resource_exhausted("busy too"));
    let gone_too: Run = |run| lose(run, 1, Status::unavailable("gone too"));
    for next in [busy_too, gone_too] {
        let (answer, runs) = serve(&fleet(), strict(), &[busy, next, whole]).await;
        assert_eq!((answer.is_err(), runs.len()), (true, 2));
    }
    let (answer, runs) = serve(&fleet(), strict(), &[busy, whole]).await;
    assert_eq!((answer.is_ok(), runs.len()), (true, 2));
    // The first run failed for another reason, so the second may start one.
    let (answer, runs) = serve(&fleet(), strict(), &[lose_first, busy_too, whole]).await;
    assert_eq!((answer.is_ok(), runs.len()), (true, 3));
}

/// Two shards end the search, and only one has another copy. The second run gives
/// a partial answer, to whoever takes one.
#[tokio::test]
async fn one_shard_with_another_copy_is_enough_for_a_partial_answer() {
    let both: Run = |run| {
        run.shard_failed(2, &Status::unavailable("gone too"));
        run.shard_failed(0, &Status::unavailable("gone"));
        Err(Status::unavailable("gone"))
    };
    for (asks, count) in [(strict(), 1), (partial(), 2)] {
        let (answer, runs) = serve(&fleet(), asks, &[both, lose_last]).await;
        assert_eq!(runs.len(), count);
        assert_eq!(
            answer.ok().map(|it| it.shards_complete()),
            (count == 2).then_some(2)
        );
    }
}

/// The search went on without a shard and was then refused: that another copy of
/// the shard is well does not take the refusal back.
#[tokio::test]
async fn a_search_refused_after_it_lost_a_shard_stays_refused() {
    let forbidden: Run = |run| {
        lose_first(run)?;
        Err(Status::permission_denied("no"))
    };
    let moved: Run = |run| {
        lose_first(run)?;
        Err(crate::stats_identity::stale_stats_epoch_status("moved"))
    };
    for (refused, code) in [
        (forbidden, Code::PermissionDenied),
        (moved, Code::FailedPrecondition),
    ] {
        let (answer, runs) = serve(&fleet(), partial(), &[refused, whole]).await;
        assert_eq!((answer.unwrap_err().code(), runs.len()), (code, 1));
    }
}

/// Two relays over the same shards: one lost some, and the other refuses because it is in
/// another state. The part that the first one has is asked for, wherever the refusal came.
#[tokio::test]
async fn a_copy_that_refuses_leaves_the_search_to_the_part_of_the_other() {
    fn short() -> Status {
        lacks_a_child_status(Status::unavailable("a child is gone"), 2)
    }
    fn refusal() -> Status {
        Status::failed_precondition("it lacks rows")
    }
    let lacks: Run = |run| lose(run, 0, short());
    let refuses: Run = |run| lose(run, 0, refusal());
    let both: Run = |run| lose(run, 0, both_failed(0, &short(), &refusal()));
    // The scan beside a read has a part already, which goes when the read ends the run.
    let scanned: Run = |run| {
        scan_without_a_child(run)?;
        lose(run, 0, refusal())
    };
    for (runs, read, shards) in [
        (
            &[lacks, refuses, whole][..],
            &["http://a", "http://a2", "http://a"][..],
            3,
        ),
        (&[both, whole], &["http://a", "http://a"], 3),
        (
            &[scanned, refuses, whole],
            &["http://a", "http://a2", "http://a"],
            // The scan told how many shards the relay stands for.
            5,
        ),
    ] {
        let (answer, seen) = serve(&fleet(), partial(), runs).await;
        let at: Vec<_> = seen.iter().map(|run| &run.node_addrs[0][..]).collect();
        assert_eq!(at, read);
        assert_eq!(answer.unwrap().shards_complete(), shards);
        assert!(seen.last().unwrap().may_list_partly(0));
    }
    // A search that wants every shard has no use for a part, and a request that is
    // refused as such is refused.
    let (answer, seen) = serve(&fleet(), strict(), &[both, whole]).await;
    assert_eq!(
        (answer.unwrap_err().code(), seen.len()),
        (Code::FailedPrecondition, 1)
    );
    // Rows that come back are a state of the copy as well. A version that has moved on is
    // not, and says that the search has to be asked again.
    let forbids: Run = |run| lose(run, 0, Status::permission_denied("no"));
    let moved: Run = |run| {
        let moved = crate::stats_identity::stale_stats_epoch_status("moved");
        lose(run, 0, moved)
    };
    let coming_back: Run = |run| {
        let told = crate::pb::RowsComingBack { rows: 1, shards: 1 };
        lose(run, 0, told.refusal(0, "http://a2"))
    };
    // They end the run where it can't go on without the shard, once its rows are merged.
    let ended_by_rows: Run = |run| {
        let told = crate::pb::RowsComingBack { rows: 1, shards: 1 };
        let refusal = told.refusal(0, "http://a2");
        run.shard_failed(0, &refusal);
        Err(refusal)
    };
    let seconds = [
        (forbids, 2),
        (moved, 2),
        (coming_back, 3),
        (ended_by_rows, 3),
    ];
    for (second, runs) in seconds {
        let (_, seen) = serve(&fleet(), partial(), &[lacks, second, whole]).await;
        assert_eq!(seen.len(), runs);
    }
}

/// A route needs every row, and each copy of a relay gives a part. Each is asked once.
#[tokio::test]
async fn a_route_that_needs_every_row_asks_each_copy_of_a_relay_once() {
    let fails: Run = |run| {
        let silent = Status::deadline_exceeded("a child is silent");
        let silent = lacks_a_child_status(silent, 3);
        run.shard_failed(0, &silent);
        Err(silent)
    };
    let ends: Run = |run| {
        lose(run, 0, lacks_a_child_status(Status::unavailable("gone"), 2))?;
        run.require_every_shard("a count")
    };
    let part: Run = |run| {
        let coverage = without_a_child();
        run.first_read_told(0, Some(coverage.0), vec![coverage.1])?;
        run.require_every_shard("a count")
    };
    for first in [fails, ends, part] {
        let (answer, runs) = serve(&fleet(), partial(), &[first, part, part, part]).await;
        let read = runs.iter().map(|run| &run.node_addrs[0][..]);
        assert_eq!(read.collect::<Vec<_>>(), ["http://a", "http://a2"]);
        assert!(answer.is_err());
    }
}

/// The second run keeps the counts of the shards it reads where the first did, and
/// what it learns of the other copy stays out of later searches.
#[tokio::test]
async fn the_second_run_remembers_no_counts_of_the_copy_that_failed() {
    let version = |epoch| {
        StatsClaim::just_read(&crate::pb::TermStatsResponse {
            stats_epoch: epoch,
            stats_incarnation: vec![1; 32],
            ..Default::default()
        })
        .unwrap()
    };
    let service = fleet();
    for shard in 0..3 {
        service.stats_cache.note_version(shard, version(4));
    }
    let (_, runs) = serve(&service, strict(), &[lose_first, whole]).await;
    let known = |of: &CoordinatorServiceImpl| [0, 1, 2].map(|it| of.stats_cache.last_version(it));
    let four = Some(version(4));
    assert_eq!(known(&runs[1]), [None, four, four]);
    runs[1].stats_cache.note_version(0, version(9));
    assert_eq!(known(&service), [four; 3]);
}

/// The run asked the replica first, as one does that a pass before it had read there. Its
/// failure is the replica's, so the primary is the copy that is left.
#[tokio::test]
async fn a_failure_of_the_replica_leaves_the_primary() {
    let by_replica: Run = |run| {
        let gone = Status::unavailable("gone");
        let keeping = crate::coordinator::request_entry::KeptRows {
            held: Vec::new(),
            rows: 0,
            elapsed: Duration::ZERO,
            by_replica: true,
        };
        let goes_on = run.lose_shard_keeping(0, QueryStage::Dense, &gone, keeping);
        goes_on.then_some(()).ok_or(gone)
    };
    let both: Run = |run| {
        let gone = Status::unavailable("gone");
        run.entered()?.copy_failed(0, "http://a", &gone);
        run.entered()?.copy_failed(0, "http://a2", &gone);
        lose(run, 0, gone)
    };
    for asks in [strict(), partial()] {
        let (answer, runs) = serve(&fleet(), asks, &[by_replica, whole]).await;
        assert!(answer.is_ok());
        assert_eq!(runs[1].node_addrs[0], "http://a");
        let (_, runs) = serve(&fleet(), asks, &[both, whole]).await;
        assert_eq!(runs.len(), 1, "no copy is left");
    }
}
