use super::*;

#[test]
fn only_the_listed_shard_codes_may_leave_a_partial_answer() {
    let degradable = [
        (Code::Unavailable, QueryIssueReason::ShardUnavailable),
        (Code::DeadlineExceeded, QueryIssueReason::ShardTimeout),
        (Code::ResourceExhausted, QueryIssueReason::ResourceExhausted),
    ];
    for (code, reason) in degradable {
        let status = Status::new(code, "shard");
        assert_eq!(shard_reason(&status), reason);
        assert!(may_degrade(reason), "{code:?}");
    }
    let fatal = [
        (Code::Cancelled, QueryIssueReason::Cancelled),
        (Code::InvalidArgument, QueryIssueReason::InvalidRequest),
        (Code::OutOfRange, QueryIssueReason::InvalidRequest),
        (Code::Unimplemented, QueryIssueReason::InvalidRequest),
        (Code::NotFound, QueryIssueReason::InvalidRequest),
        (Code::AlreadyExists, QueryIssueReason::InvalidRequest),
        (Code::PermissionDenied, QueryIssueReason::Unauthorized),
        (Code::Unauthenticated, QueryIssueReason::Unauthorized),
        (Code::Unknown, QueryIssueReason::IntegrityError),
        (Code::Internal, QueryIssueReason::IntegrityError),
        (Code::DataLoss, QueryIssueReason::IntegrityError),
        (Code::FailedPrecondition, QueryIssueReason::IntegrityError),
        (Code::Aborted, QueryIssueReason::IntegrityError),
    ];
    for (code, reason) in fatal {
        let status = Status::new(code, "shard");
        assert_eq!(shard_reason(&status), reason);
        assert!(!may_degrade(reason), "{code:?}");
    }
}

#[test]
fn a_call_that_broke_in_transit_counts_as_a_shard_that_is_away() {
    let reset = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset by peer");
    let broken = Status::from_error(Box::new(reset));
    assert_eq!(broken.code(), Code::Unknown, "what tonic makes of it");
    assert!(broke_in_transit(&broken));
    assert_eq!(shard_code(&broken), Code::Unavailable);
    assert_eq!(shard_reason(&broken), QueryIssueReason::ShardUnavailable);
    assert_eq!(stage_reason(&broken), QueryIssueReason::StageUnavailable);
    let away = Status::unavailable("away");
    assert_eq!(both_failed(1, &broken, &away).code(), Code::Unavailable);
    let told = passed_on(Status::from_error(Box::new(std::io::Error::other("reset"))));
    assert_eq!(told.code(), Code::Unavailable);
    assert!(!broke_in_transit(&told), "the transport error stays behind");
    for sent in [
        Status::unknown("the shard's own word"),
        Status::internal("the shard's own word"),
        Status::cancelled("the shard's own word"),
    ] {
        assert!(!broke_in_transit(&sent), "{sent}");
        assert_eq!(shard_code(&sent), sent.code());
        assert_eq!(passed_on(sent.clone()).code(), sent.code());
        assert!(!may_degrade(shard_reason(&sent)), "{sent}");
    }
}

#[test]
fn only_a_shard_or_its_transport_going_away_leaves_a_whole_answer_standing() {
    let reset = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset by peer");
    // A reset flood guard's GOAWAY reaches tonic as RESOURCE_EXHAUSTED with
    // the transport's error behind it.
    let mut calm = Status::resource_exhausted("h2 protocol error: too many resets");
    calm.set_source(std::sync::Arc::new(std::io::Error::other(
        "ENHANCE_YOUR_CALM",
    )));
    for away in [
        Status::unavailable("away"),
        Status::deadline_exceeded("late"),
        Status::from_error(Box::new(reset)),
        calm,
    ] {
        assert!(went_away(&away), "{away}");
    }
    for broken in [
        Status::failed_precondition("a read receipt after the certificate"),
        Status::internal("a message after the certificate"),
        Status::resource_exhausted("a message over the size limit"),
        Status::out_of_range("a message over the size limit"),
        Status::unknown("the shard's own word"),
    ] {
        assert!(!went_away(&broken), "{broken}");
    }
}

#[test]
fn a_replica_may_answer_for_every_primary_failure_but_a_refusal() {
    let own = [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Cancelled,
        Code::Unknown,
        Code::Internal,
        Code::DataLoss,
        Code::Aborted,
    ];
    for code in own {
        assert!(replica_may_answer(&Status::new(code, "shard")), "{code:?}");
    }
    let refused = [
        Code::InvalidArgument,
        Code::OutOfRange,
        Code::Unimplemented,
        Code::NotFound,
        Code::AlreadyExists,
        Code::PermissionDenied,
        Code::Unauthenticated,
        Code::FailedPrecondition,
    ];
    for code in refused {
        assert!(!replica_may_answer(&Status::new(code, "shard")), "{code:?}");
    }
}

#[test]
fn a_stage_names_its_own_timeout_and_absence() {
    assert_eq!(
        stage_reason(&Status::deadline_exceeded("rerank")),
        QueryIssueReason::StageTimeout
    );
    assert_eq!(
        stage_reason(&Status::unavailable("rerank")),
        QueryIssueReason::StageUnavailable
    );
    assert_eq!(
        stage_reason(&Status::data_loss("rerank")),
        QueryIssueReason::IntegrityError
    );
}

#[test]
fn redaction_keeps_the_reason_stage_and_shard_of_an_issue() {
    let mut issue = QueryIssue {
        reason: QueryIssueReason::ShardTimeout as i32,
        stage: QueryStage::Dense as i32,
        shard: Some(3),
        target: "http://10.0.0.7:7000".into(),
        detail: "SECRET provider text".into(),
        rows_retained: 41,
    };
    redact_issue(&mut issue);
    assert_eq!(
        issue,
        QueryIssue {
            reason: QueryIssueReason::ShardTimeout as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(3),
            ..Default::default()
        }
    );
}

/// A summary without a score space passes only as a relay's partial answer
/// in which no leaf shard finished its scan.
#[test]
fn a_summary_names_its_score_space_unless_no_shard_under_it_finished() {
    let coverage = |complete: u32| crate::pb::QueryCoverage {
        shards_planned: 2,
        shards_complete: complete,
        shards_partial: 1,
        shards_missing: 1 - complete,
        timed_out: true,
    };
    let nameless = crate::pb::StreamSearchSummary {
        status: QueryStatus::Warn as i32,
        coverage: Some(coverage(0)),
        issues: vec![QueryIssue::default()],
        ..Default::default()
    };
    assert_eq!(nameless.score_space("shard 1").unwrap(), None);
    let named = crate::pb::StreamSearchSummary {
        scoring_fingerprint: "space".into(),
        ..nameless.clone()
    };
    assert_eq!(named.score_space("shard 1").unwrap(), Some("space"));

    let node = crate::pb::StreamSearchSummary {
        status: QueryStatus::Success as i32,
        ..Default::default()
    };
    let whole = crate::pb::StreamSearchSummary {
        status: QueryStatus::Success as i32,
        ..nameless.clone()
    };
    let one_finished = crate::pb::StreamSearchSummary {
        coverage: Some(coverage(1)),
        ..nameless.clone()
    };
    let no_coverage = crate::pb::StreamSearchSummary {
        coverage: None,
        ..nameless.clone()
    };
    let no_cause = crate::pb::StreamSearchSummary {
        issues: Vec::new(),
        ..nameless
    };
    for (case, summary) in [
        ("a node's full scan", node),
        ("a certified relay", whole),
        ("one shard finished", one_finished),
        ("no coverage", no_coverage),
        ("no cause", no_cause),
    ] {
        let refusal = summary.score_space("shard 1").unwrap_err();
        assert_eq!(refusal.code(), Code::FailedPrecondition, "{case}");
        assert_eq!(
            refusal.message(),
            "shard 1 completed without a vector scoring fingerprint",
            "{case}"
        );
    }
}

/// Summaries are held to the first score space one of them names; one that
/// names none changes nothing.
#[test]
fn summaries_that_name_two_score_spaces_are_refused() {
    let named = |space: &str| crate::pb::StreamSearchSummary {
        status: QueryStatus::Success as i32,
        scoring_fingerprint: space.into(),
        ..Default::default()
    };
    let nameless = crate::pb::StreamSearchSummary {
        status: QueryStatus::Warn as i32,
        coverage: Some(crate::pb::QueryCoverage {
            shards_planned: 1,
            ..Default::default()
        }),
        issues: vec![QueryIssue::default()],
        ..Default::default()
    };
    let mut joined = None;
    nameless.join_score_space("shard 0", &mut joined).unwrap();
    assert_eq!(joined, None);
    named("first")
        .join_score_space("shard 1", &mut joined)
        .unwrap();
    named("first")
        .join_score_space("shard 2", &mut joined)
        .unwrap();
    nameless.join_score_space("shard 3", &mut joined).unwrap();
    let refusal = named("second")
        .join_score_space("shard 4", &mut joined)
        .unwrap_err();
    assert_eq!(refusal.code(), Code::FailedPrecondition);
    assert_eq!(
        refusal.message(),
        "shard 4 vector scoring fingerprint second differs from first"
    );
    assert_eq!(joined.as_deref(), Some("first"));
}

/// A shard whose wider walk was skipped answered with its whole first walk:
/// the issue that says so names no shard the answer goes on without.
#[test]
fn a_skipped_wider_walk_is_no_lost_shard() {
    let issue = |reason: QueryIssueReason| QueryIssue {
        reason: reason as i32,
        shard: Some(1),
        ..Default::default()
    };
    assert!(is_shard_loss(&issue(QueryIssueReason::ShardTimeout)));
    assert!(!is_shard_loss(&issue(QueryIssueReason::WideningSkipped)));
}
