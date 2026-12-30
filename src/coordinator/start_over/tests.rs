use std::sync::Mutex;

use tonic::Code;

use super::*;
use crate::pb::QueryIssueReason::{ReplicaFailover, ShardTimeout, ShardUnavailable, StartedOver};
use crate::pb::{Bm25SearchResponse, QueryIssueReason, QueryStage};
use crate::query_status::both_failed;

/// What one run of the search does: loses shards, or fails.
type Run = fn(&CoordinatorServiceImpl) -> Result<(), Status>;

/// Three shards, the first two with a replica.
fn fleet() -> CoordinatorServiceImpl {
    let at = |names: &[&str]| -> Vec<String> { names.iter().map(|it| it.to_string()).collect() };
    let replicas = at(&["http://a2", "http://b2"]).into_iter().map(Some);
    CoordinatorServiceImpl::new(at(&["http://a", "http://b", "http://c"]))
        .with_replicas(replicas.chain([None]).collect())
}

fn partial() -> RequestAsks {
    RequestAsks {
        allow_partial_results: Some(true),
        ..Default::default()
    }
}

fn strict() -> RequestAsks {
    RequestAsks {
        allow_partial_results: Some(false),
        ..Default::default()
    }
}

/// Serve a search whose runs do as `runs` say, in turn; one past them never ends.
/// Returns its answer and the request each run was given.
async fn serve(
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

fn whole(_: &CoordinatorServiceImpl) -> Result<(), Status> {
    Ok(())
}

fn reasons(answer: &Bm25SearchResponse) -> Vec<(Option<u32>, QueryIssueReason)> {
    let told = answer.issues.iter();
    told.map(|issue| (issue.shard, issue.reason())).collect()
}

#[tokio::test]
async fn the_second_run_reads_the_other_copy_alone_in_what_is_left_of_the_time() {
    for asks in [partial(), strict()] {
        let (answer, runs) = serve(&fleet(), asks, &[lose_first, whole]).await;
        let answer = answer.unwrap();
        assert_eq!(answer.shards_short(), 0);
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
    assert_eq!((runs.len(), answer.shards_short()), (2, 1));
    let told = [(Some(0), ShardUnavailable), (Some(0), StartedOver)];
    assert_eq!(reasons(&answer), told, "the first run's, and the word");

    // Lacking as much, the second's is as good, and the copy is known to answer.
    let (answer, _) = serve(&fleet(), partial(), &[lose_first, lose_last]).await;
    let answer = answer.unwrap();
    assert_eq!(answer.shards_short(), 1);
    assert!(reasons(&answer).contains(&(Some(2), ShardUnavailable)));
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
    assert_eq!((runs.len(), answer.unwrap().shards_short()), (2, 1));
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
    assert_eq!((runs.len(), answer.shards_short()), (2, 1));
    let told = reasons(&answer);
    assert!(told.contains(&(Some(2), ShardTimeout)), "{told:?}");
    assert!(told.contains(&(Some(0), StartedOver)), "{told:?}");
    assert!(answer.coverage.unwrap().timed_out);
}

/// A shard whose replica was read is read again at its primary.
#[tokio::test]
async fn the_other_copy_is_the_one_the_run_did_not_read() {
    let on_replica: Run = |run| {
        let copies = ["http://a2", "http://b", "http://c"].map(String::from);
        run.entered()?.reads_copies(&copies);
        lose_first(run)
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
