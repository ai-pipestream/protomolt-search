//! A reranker that cannot answer, and a shortlisted row it has no text
//! for: the Stage-1 answer stands under a warning when the request accepts
//! that, and the query fails otherwise.

use crate::common::in_process_node::timed_out;
use crate::reranker_text::{query, ranking, Fixture, DOCS, QUERY_TEXT};
use pipestream_search::pb::{
    QueryCoverage, QueryIssue, QueryIssueReason, QueryRequest, QueryResponse, QueryStage,
    QueryStatus,
};
use std::time::Duration;
use tonic::{Code, Status};

fn rerank_issue(reason: QueryIssueReason, detail: &str) -> QueryIssue {
    QueryIssue {
        reason: reason as i32,
        stage: QueryStage::Rerank as i32,
        shard: None,
        target: String::new(),
        detail: detail.into(),
        rows_retained: 0,
    }
}

/// Both shards answered in full; only the stage after them did not.
fn both_shards(timed_out: bool) -> Option<QueryCoverage> {
    Some(QueryCoverage {
        shards_planned: 2,
        shards_complete: 2,
        shards_partial: 0,
        shards_missing: 0,
        timed_out,
    })
}

fn allowing(mut request: QueryRequest, allow: Option<bool>) -> QueryRequest {
    request.allow_partial_results = allow;
    request
}

/// A WARN answer that is `stage1` row for row and bit for bit, with the
/// one issue of the rerank stage.
fn assert_stage1_stands(
    label: &str,
    answer: &QueryResponse,
    stage1: &QueryResponse,
    reason: QueryIssueReason,
) {
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{label}");
    assert_eq!(answer.executed, stage1.executed, "{label}");
    assert_eq!(ranking(answer), ranking(stage1), "{label}");
    for hit in &answer.hits {
        assert!(
            hit.signals.iter().all(|s| s.id != "turbo_rerank"),
            "{label}: no row carries a rerank score"
        );
    }
    let timed_out = reason == QueryIssueReason::StageTimeout;
    assert_eq!(answer.coverage, both_shards(timed_out), "{label}");
    assert_eq!(answer.issues.len(), 1, "{label}: {:?}", answer.issues);
    let mut issue = answer.issues[0].clone();
    assert!(
        !issue.detail.is_empty(),
        "{label}: the reranker's own error"
    );
    issue.detail.clear();
    assert_eq!(issue, rerank_issue(reason, ""), "{label}");
    assert!(answer.next_cursor.is_empty(), "{label}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reranker_that_refuses_leaves_the_stage1_answer_under_a_warning() {
    let fixture = Fixture::start(0).await;
    let ask = || fixture.dense("r", QUERY_TEXT);
    let stage1 = query(&fixture.plain, ask()).await.unwrap();
    assert_eq!(stage1.status, QueryStatus::Success as i32);
    let strict = fixture.reranking();
    let lenient = strict.clone().with_allow_partial_results(true);
    let reranked = query(&lenient, ask()).await.unwrap();
    assert_eq!(reranked.status, QueryStatus::Success as i32);
    assert!(reranked.issues.is_empty());
    assert_ne!(
        ranking(&reranked),
        ranking(&stage1),
        "the reranker moves this answer when it runs"
    );

    for (refusal, reason) in [
        (
            Status::unavailable("the reranker is down"),
            QueryIssueReason::StageUnavailable,
        ),
        (
            Status::deadline_exceeded("the reranker ran out of time"),
            QueryIssueReason::StageTimeout,
        ),
    ] {
        let label = refusal.message().to_string();
        fixture.reranker.refuse_with(refusal.clone());
        let unsaid = query(&lenient, ask()).await.unwrap();
        assert_stage1_stands(&label, &unsaid, &stage1, reason);
        let asked = query(&strict, allowing(ask(), Some(true))).await.unwrap();
        assert_stage1_stands(&label, &asked, &stage1, reason);
        for (coordinator, allow) in [(&lenient, Some(false)), (&strict, None)] {
            let error = query(coordinator, allowing(ask(), allow))
                .await
                .expect_err("no fallback was accepted");
            assert_eq!(error.code(), refusal.code(), "{label}: {error}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reranker_error_that_is_not_about_availability_fails_the_query() {
    let fixture = Fixture::start(0).await;
    let lenient = fixture.reranking().with_allow_partial_results(true);
    // The reranker's client reports data loss as an internal error.
    for (refusal, reported) in [
        (
            Status::permission_denied("the reranker refuses this caller"),
            Code::PermissionDenied,
        ),
        (
            Status::invalid_argument("the reranker refuses this request"),
            Code::InvalidArgument,
        ),
        (
            Status::data_loss("the reranker lost its model"),
            Code::Internal,
        ),
    ] {
        fixture.reranker.refuse_with(refusal);
        let request = allowing(fixture.dense("r", QUERY_TEXT), Some(true));
        let error = query(&lenient, request)
            .await
            .expect_err("an answer may not stand on this error");
        assert_eq!(error.code(), reported, "{error}");
    }
}

#[tokio::test]
async fn a_reranker_that_does_not_answer_within_the_timeout_leaves_the_stage1_answer() {
    let fixture = Fixture::start(0).await;
    // Only the held reranker runs out this timeout, a quarter of the time
    // the query has.
    let stage_timeout = Duration::from_secs(30);
    let ask = |allow| QueryRequest {
        shard_timeout_ms: Some(stage_timeout.as_millis() as u32),
        ..allowing(fixture.dense("r", QUERY_TEXT), allow)
    };
    let stage1 = query(&fixture.plain, ask(None)).await.unwrap();
    let reranking = fixture.reranking();
    fixture.reranker.hold();
    let held = |call: usize| {
        fixture
            .reranker
            .until("the call", move |c| c.arrived >= call)
    };
    let answer = timed_out(stage_timeout, held(1), query(&reranking, ask(Some(true)))).await;
    let answer = answer.unwrap();
    assert_stage1_stands("held", &answer, &stage1, QueryIssueReason::StageTimeout);
    let error = timed_out(stage_timeout, held(2), query(&reranking, ask(Some(false))))
        .await
        .expect_err("no fallback was accepted");
    assert_eq!(error.code(), Code::DeadlineExceeded, "{error}");
    fixture.reranker.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shortlisted_row_without_text_is_reported_whatever_the_request_accepts() {
    let fixture = Fixture::start(1).await;
    let reranking = fixture.reranking();
    for allow in [None, Some(true), Some(false)] {
        let request = allowing(fixture.dense_near(DOCS.len(), "r", QUERY_TEXT), allow);
        let answer = query(&reranking, request).await.unwrap();
        assert_eq!(answer.status, QueryStatus::Warn as i32, "{allow:?}");
        assert_eq!(answer.executed, "search:turbo_rerank", "{allow:?}");
        assert_eq!(answer.hits.len(), DOCS.len() + 1, "{allow:?}");
        assert_eq!(answer.coverage, both_shards(false), "{allow:?}");
        assert_eq!(
            answer.issues,
            vec![rerank_issue(
                QueryIssueReason::MissingCandidate,
                "1 rows had no input for the stage"
            )],
            "{allow:?}"
        );
    }
}
