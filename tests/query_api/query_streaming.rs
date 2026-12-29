//! Public QueryStream exactness, completion certificates, shard errors, and cancellation.

use super::*;
use common::in_process_node::timed_out;
use common::mock::start_mock_analysis_delayed;
use pipestream_search::harness::mock_analysis::AnalysisDelayProbe;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_query_stream_is_exact_certified_and_retry_stable() {
    let (coordinator, qvec, _handles) = start_fleet().await;

    for (name, request, provisional_phase) in [
        (
            "lexical",
            QueryRequest {
                request_id: "stream-lexical".into(),
                k: 5,
                selection: Some(lexical_leaf("lex", "zebra")),
                ..Default::default()
            },
            QueryStreamPhase::Lexical,
        ),
        (
            "dense",
            QueryRequest {
                request_id: "stream-dense".into(),
                k: 5,
                selection: Some(dense_leaf("vec", &qvec)),
                ..Default::default()
            },
            QueryStreamPhase::Dense,
        ),
    ] {
        assert_stream_matches_unary(&coordinator, name, request, provisional_phase).await;
    }
}

/// A `QueryStream` of `request` ends with the unary `Query` answer, after
/// gapless revisions, and a retry ends with the same content.
async fn assert_stream_matches_unary(
    coordinator: &CoordinatorServiceImpl,
    name: &str,
    request: QueryRequest,
    provisional_phase: QueryStreamPhase,
) {
    let unary = query(coordinator, request.clone()).await.unwrap();
    let events = streamed_query(coordinator, Some(request.clone())).await;
    let (revisions, completion) = stream_parts(&events);
    assert_eq!(
        completion.status,
        pipestream_search::pb::QueryStatus::Success as i32,
        "{name}: terminal failure: {completion:?}"
    );
    assert_eq!(completion.error_code, 0);
    assert!(completion.error_message.is_empty());
    let streamed = completion.response.as_ref().unwrap();
    assert_eq!(
        encoded_answer(streamed),
        encoded_answer(&unary),
        "{name}: streamed terminal response differs from unary Query"
    );
    if let Some(dense) = &streamed.dense_execution {
        assert_eq!(
            dense.shape(),
            pipestream_search::pb::DenseExecutionShape::Streaming,
            "{name}"
        );
    }
    assert_eq!(
        completion.final_revision,
        revisions.last().unwrap().revision
    );
    assert!(!completion.scoring_fingerprints.is_empty());
    assert!(completion
        .scoring_fingerprints
        .iter()
        .all(|fingerprint| !fingerprint.is_empty()));
    let final_revision = assert_revisions(name, &revisions, &unary, provisional_phase);

    // Timing may conflate intermediate replacement snapshots, but the
    // authoritative content and score-space identities are retry-stable.
    let retry = streamed_query(coordinator, Some(request)).await;
    let (retry_revisions, retry_completion) = stream_parts(&retry);
    assert_eq!(
        retry_completion.status,
        pipestream_search::pb::QueryStatus::Success as i32
    );
    assert_eq!(
        retry_revisions.last().unwrap().content_fingerprint,
        final_revision.content_fingerprint,
        "{name}: FINAL content fingerprint changed on retry"
    );
    assert_eq!(
        retry_completion.scoring_fingerprints, completion.scoring_fingerprints,
        "{name}: score-space identities changed on retry"
    );
}

/// The revisions open ACCEPTED, publish a provisional one, number and rank
/// without gaps, and end FINAL with the unary order; returns the final one.
fn assert_revisions<'a>(
    name: &str,
    revisions: &[&'a QueryStreamRevision],
    unary: &QueryResponse,
    provisional_phase: QueryStreamPhase,
) -> &'a QueryStreamRevision {
    assert_eq!(
        QueryStreamPhase::try_from(revisions[0].phase).unwrap(),
        QueryStreamPhase::Accepted
    );
    assert!(
        revisions.iter().any(|revision| {
            QueryStreamPhase::try_from(revision.phase).unwrap() == provisional_phase
        }),
        "{name}: collector never published a provisional revision"
    );
    let final_revision = *revisions.last().unwrap();
    assert_eq!(
        QueryStreamPhase::try_from(final_revision.phase).unwrap(),
        QueryStreamPhase::Final
    );
    let final_rows: Vec<(u64, u32, u32)> = final_revision
        .hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits(), hit.rank))
        .collect();
    let expected_rows: Vec<(u64, u32, u32)> = unary
        .hits
        .iter()
        .map(|hit| (hit.doc_id, hit.score.to_bits(), hit.rank))
        .collect();
    assert_eq!(final_rows, expected_rows, "{name}: FINAL order");
    let mut fingerprints = std::collections::HashSet::new();
    for (position, revision) in revisions.iter().enumerate() {
        assert_eq!(revision.revision, position as u64 + 1, "{name}: gap");
        assert!(
            fingerprints.insert(revision.content_fingerprint.as_str()),
            "{name}: duplicate replacement snapshot"
        );
        for (rank, hit) in revision.hits.iter().enumerate() {
            assert_eq!(hit.rank, rank as u32 + 1, "{name}: rank column");
        }
    }
    final_revision
}

/// The rows of one leg are no preview of a fused answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fused_query_never_shows_its_vector_leg_as_a_preview() {
    let (coordinator, qvec, _handles) = start_fleet().await;
    let leaves = vec![dense_leaf("vec", &qvec), lexical_leaf("lex", "zebra")];
    let rrf = selection_score_strategy::Strategy::Rrf(RrfScore::default());
    let request = QueryRequest {
        k: 5,
        selection: Some(composite(SelectionOperator::Or, leaves, Some(rrf))),
        ..Default::default()
    };
    let events = streamed_query(&coordinator, Some(request)).await;
    let (revisions, completion) = stream_parts(&events);
    let answer = completion.response.as_ref().expect("an answer");
    assert_eq!(
        answer.dense_execution.as_ref().unwrap().shape(),
        pipestream_search::pb::DenseExecutionShape::Streaming
    );
    for revision in revisions {
        assert_ne!(revision.phase(), QueryStreamPhase::Dense);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_query_stream_errors_are_terminal_not_partial_success() {
    let (coordinator, _qvec, _handles) = start_fleet().await;
    let events = streamed_query(&coordinator, None).await;
    let (revisions, completion) = stream_parts(&events);
    assert_eq!(revisions.len(), 1);
    assert_eq!(
        completion.status,
        pipestream_search::pb::QueryStatus::Failed as i32
    );
    assert!(completion.response.is_none());
    assert_eq!(completion.final_revision, 1);
    assert_eq!(completion.error_code, tonic::Code::InvalidArgument as u32);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_query_stream_missing_shard_cannot_certify_completion() {
    let ((_, qvec, _handles), mut addrs) = start_fleet_with_addrs().await;
    addrs.push("http://127.0.0.1:1".into());
    let coordinator = CoordinatorServiceImpl::new(addrs);
    let events = streamed_query(
        &coordinator,
        Some(QueryRequest {
            request_id: "stream-missing-shard".into(),
            k: 5,
            selection: Some(dense_leaf("vec", &qvec)),
            query_timeout_ms: Some(1_000),
            ..Default::default()
        }),
    )
    .await;
    let (_, completion) = stream_parts(&events);
    assert_eq!(
        completion.status,
        pipestream_search::pb::QueryStatus::Failed as i32
    );
    assert!(completion.response.is_none());
    assert_ne!(completion.error_code, 0);
    assert!(!completion.error_message.is_empty());
}

/// How long the analysis below takes when nobody cancels it: longer than any
/// query here is let run, and the one bound on the wait for a cancellation.
const SLOW_ANALYSIS: Duration = Duration::from_secs(60);

/// Every analysis call but the last is over, and so is that one: cancelled,
/// or completed once its [`SLOW_ANALYSIS`] has passed.
async fn analysis_calls_ended(probe: &AnalysisDelayProbe, calls: u64) {
    while probe.cancelled() + probe.completed() < calls {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn analysis_calls_started(probe: &AnalysisDelayProbe, calls: u64) {
    while probe.started() < calls {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn public_query_stream_deadline_and_client_drop_cancel_analysis() {
    let ((_, _qvec, _handles), addrs) = start_fleet_with_addrs().await;
    let (analysis, _slow_handle, probe) = start_mock_analysis_delayed(SLOW_ANALYSIS).await;
    let coordinator =
        CoordinatorServiceImpl::new(addrs).with_bm25(Some(analysis), Default::default());
    let request = |query_timeout_ms| QueryRequest {
        k: 5,
        selection: Some(lexical_leaf("lex", "zebra")),
        query_timeout_ms,
        ..Default::default()
    };

    let events = timed_out(
        Duration::from_secs(30),
        analysis_calls_started(&probe, 1),
        streamed_query(&coordinator, Some(request(Some(30_000)))),
    )
    .await;
    let (_, completion) = stream_parts(&events);
    assert_eq!(
        completion.status,
        pipestream_search::pb::QueryStatus::Failed as i32
    );
    assert!(completion.response.is_none());
    assert_eq!(completion.error_code, tonic::Code::DeadlineExceeded as u32);
    analysis_calls_ended(&probe, 1).await;
    assert_eq!(probe.started(), 1, "deadline must start one analysis call");
    assert_eq!(probe.cancelled(), 1, "deadline must drop analysis");

    let stream = coordinator.query_stream(Request::new(QueryStreamRequest {
        collection: String::new(),
        query: Some(request(None)),
    }));
    let mut stream = stream.await.unwrap().into_inner();
    let accepted = stream.next().await.unwrap().unwrap();
    assert!(matches!(
        accepted.payload,
        Some(query_stream_response::Payload::Revision(_))
    ));
    tokio::select! {
        () = analysis_calls_started(&probe, 2) => {}
        early = stream.next() => panic!("cancel test never reached analysis: {early:?}"),
    }
    drop(stream);
    analysis_calls_ended(&probe, 2).await;
    assert_eq!(probe.started(), 2);
    assert_eq!(probe.cancelled(), 2, "dropped client must cancel execution");
}
