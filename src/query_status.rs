//! The status vocabulary of a query: how a failed shard call maps to an
//! issue reason, which reasons may leave a partial answer standing, and the
//! helpers every producer of a status uses.

use tonic::{Code, Status};

use crate::pb::{
    QueryCoverage, QueryIssue, QueryIssueReason, QueryStage, QueryStatus, ShardQueryStats,
};

/// The longest safety timeout a request may ask for, and the longest wait a
/// node accepts for one exchange of a stream.
pub const MAX_TIMEOUT_MS: u32 = 3_600_000;

/// What a request's scope found: the status of its answer and why.
pub struct QueryOutcome {
    pub status: QueryStatus,
    pub coverage: QueryCoverage,
    pub issues: Vec<QueryIssue>,
    pub shard_stats: Vec<ShardQueryStats>,
}

impl QueryOutcome {
    /// Withhold what the outcome says about the fleet behind the answer.
    /// The status, the shard counts and each issue's reason, stage and
    /// shard index stay.
    pub fn withhold_execution_details(&mut self) {
        self.issues.iter_mut().for_each(redact_issue);
        self.shard_stats.clear();
    }
}

macro_rules! carries_outcome {
    ($($response:ty),* $(,)?) => {$(
        impl $response {
            /// State how complete this answer is.
            pub(crate) fn set_outcome(&mut self, outcome: QueryOutcome) {
                self.status = outcome.status as i32;
                self.coverage = Some(outcome.coverage);
                self.issues = outcome.issues;
                self.shard_stats = outcome.shard_stats;
            }
        }
    )*};
}

carries_outcome!(
    crate::pb::SearchResponse,
    crate::pb::Bm25SearchResponse,
    crate::pb::HybridSearchResponse,
    crate::pb::QueryResponse,
);

/// Whether a call broke on its way to or from the shard. tonic builds such
/// a status on this side and keeps the transport error as its source: a
/// reset stream, a connection that closed, a timer of the channel. A status
/// the shard sent has no source.
pub fn broke_in_transit(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unknown | Code::Internal | Code::Cancelled
    ) && std::error::Error::source(status).is_some()
}

/// The code a failed shard call counts under: its own, or UNAVAILABLE for
/// a call that broke in transit, whose shard said nothing.
pub fn shard_code(status: &Status) -> Code {
    if broke_in_transit(status) {
        Code::Unavailable
    } else {
        status.code()
    }
}

/// The reason a failed shard call is reported under.
pub fn shard_reason(status: &Status) -> QueryIssueReason {
    match shard_code(status) {
        Code::Unavailable => QueryIssueReason::ShardUnavailable,
        Code::DeadlineExceeded => QueryIssueReason::ShardTimeout,
        Code::ResourceExhausted => QueryIssueReason::ResourceExhausted,
        Code::Cancelled => QueryIssueReason::Cancelled,
        Code::InvalidArgument
        | Code::OutOfRange
        | Code::Unimplemented
        | Code::NotFound
        | Code::AlreadyExists => QueryIssueReason::InvalidRequest,
        Code::PermissionDenied | Code::Unauthenticated => QueryIssueReason::Unauthorized,
        Code::Ok
        | Code::Unknown
        | Code::Internal
        | Code::DataLoss
        | Code::FailedPrecondition
        | Code::Aborted => QueryIssueReason::IntegrityError,
    }
}

/// The reason a failed optional stage is reported under: the shard reasons,
/// with a timeout and an unreachable stage named as the stage's.
pub fn stage_reason(status: &Status) -> QueryIssueReason {
    match shard_reason(status) {
        QueryIssueReason::ShardTimeout => QueryIssueReason::StageTimeout,
        QueryIssueReason::ShardUnavailable => QueryIssueReason::StageUnavailable,
        other => other,
    }
}

/// Whether a replica may answer for a primary that failed with `error`.
/// A primary that refused the request leaves its replica nothing to add:
/// the request is malformed, not allowed, or asks for a state the shard is
/// not in, and a copy that said otherwise would hide that. Every other
/// failure is the copy's own, and the other copy holds the same rows.
pub fn replica_may_answer(error: &Status) -> bool {
    let refused = matches!(
        shard_reason(error),
        QueryIssueReason::InvalidRequest | QueryIssueReason::Unauthorized
    );
    !refused && error.code() != Code::FailedPrecondition
}

/// Whether an answer may stand without the shard or stage a reason names.
/// Every other reason fails the query whatever the request allows.
pub fn may_degrade(reason: QueryIssueReason) -> bool {
    matches!(
        reason,
        QueryIssueReason::ShardTimeout
            | QueryIssueReason::ShardUnavailable
            | QueryIssueReason::ReplicaFailover
            | QueryIssueReason::StageTimeout
            | QueryIssueReason::StageUnavailable
            | QueryIssueReason::MissingCandidate
            | QueryIssueReason::ResourceExhausted
    )
}

/// The issue a failed query reports on a stream's terminal message.
pub fn failure_issue(status: &Status) -> QueryIssue {
    QueryIssue {
        reason: shard_reason(status) as i32,
        stage: QueryStage::Unspecified as i32,
        shard: None,
        target: String::new(),
        detail: String::new(),
        rows_retained: 0,
    }
}

/// One shard that answered in full, as a node reports itself.
pub fn one_complete_shard() -> QueryCoverage {
    QueryCoverage {
        shards_planned: 1,
        shards_complete: 1,
        shards_partial: 0,
        shards_missing: 0,
        timed_out: false,
    }
}

/// The certificate of a scan: SUCCESS when it ran to its own end, WARN when
/// it was stopped and its rows are only what it had emitted.
pub fn scan_status(certified: bool) -> QueryStatus {
    if certified {
        QueryStatus::Success
    } else {
        QueryStatus::Warn
    }
}

/// Withhold what an issue says about the fleet behind the answer. The
/// reason, the stage and the shard index stay.
pub fn redact_issue(issue: &mut QueryIssue) {
    let QueryIssue {
        reason: _,
        stage: _,
        shard: _,
        target,
        detail,
        rows_retained,
    } = issue;
    target.clear();
    detail.clear();
    *rows_retained = 0;
}

impl crate::pb::StreamSearchSummary {
    /// Whether the shard certified its whole scan.
    pub fn certified(&self) -> bool {
        self.status == QueryStatus::Success as i32
    }
}

impl crate::pb::Bm25StreamCompletion {
    /// Whether the shard certified its whole scan.
    pub fn certified(&self) -> bool {
        self.status == QueryStatus::Success as i32
    }
}

impl crate::pb::QueryStreamCompletion {
    /// Whether the completion carries a usable response, complete or partial.
    pub fn answered(&self) -> bool {
        self.status == QueryStatus::Success as i32 || self.status == QueryStatus::Warn as i32
    }
}

/// Accept what a shard said about its own answer: complete, or partial
/// with its causes when the caller accepts a partial answer.
pub fn complete_or_refused(
    shard: usize,
    status: i32,
    issues: &[QueryIssue],
    allow_partial: bool,
) -> Result<(), Status> {
    let complete = status == QueryStatus::Success as i32 && issues.is_empty();
    let partial = status == QueryStatus::Warn as i32 && !issues.is_empty() && allow_partial;
    if complete || partial {
        return Ok(());
    }
    Err(Status::internal(format!(
        "shard {shard} reported status {status} with {} issues to a caller that {}",
        issues.len(),
        if allow_partial {
            "accepts a partial answer only with its causes"
        } else {
            "refuses a partial answer"
        }
    )))
}

/// The failure of a stage that needs a row whose shard stopped answering.
pub fn kept_row_needs(stage: &str, id: u64) -> Status {
    Status::unavailable(format!(
        "{stage} needs row {id}, kept from a shard that stopped answering; the query cannot be \
         completed without that shard"
    ))
}

/// The error of a shard whose primary and replica both failed. A failure
/// that must fail the query keeps its code, so pairing it with an absent
/// peer cannot turn it into one an answer may go on without. Of two
/// failures an answer may go on without, a timeout is the shard's: a copy
/// of it was still being waited for when the shard timeout ran out. Two
/// copies that were both too busy leave the shard too busy.
pub fn both_failed(shard: u32, primary: &Status, replica: &Status) -> Status {
    let pair = [primary, replica];
    let fatal = pair
        .into_iter()
        .find(|status| !may_degrade(shard_reason(status)));
    let timed_out = pair
        .into_iter()
        .any(|status| status.code() == Code::DeadlineExceeded);
    let busy = Code::ResourceExhausted;
    let code = match fatal {
        Some(fatal) => shard_code(fatal),
        None if timed_out => Code::DeadlineExceeded,
        None if primary.code() == busy && replica.code() == busy => busy,
        None => Code::Unavailable,
    };
    Status::new(
        code,
        format!("shard {shard}: primary failed ({primary}); replica failed ({replica})"),
    )
}

/// Whether `issue` names a shard the answer goes on without. A shard whose
/// replica answered for it is not one.
pub fn is_shard_loss(issue: &QueryIssue) -> bool {
    issue.shard.is_some() && issue.reason != QueryIssueReason::ReplicaFailover as i32
}

/// The code a query fails under for the shards `lost` names: the code of
/// their own failures when they all failed the same way, and otherwise
/// that they are unavailable.
fn loss_code<'a>(mut lost: impl Iterator<Item = &'a QueryIssue>) -> Code {
    let Some(first) = lost.next() else {
        return Code::Unavailable;
    };
    if lost.any(|issue| issue.reason != first.reason) {
        return Code::Unavailable;
    }
    match QueryIssueReason::try_from(first.reason) {
        Ok(QueryIssueReason::ShardTimeout) => Code::DeadlineExceeded,
        Ok(QueryIssueReason::ResourceExhausted) => Code::ResourceExhausted,
        _ => Code::Unavailable,
    }
}

/// The failure of a route that needs every shard, in a request that already
/// goes on without the shard `issue` names.
pub fn lost_shard_failure(route: &str, issue: &QueryIssue) -> Status {
    let shard = issue.shard.unwrap_or_default();
    let message = format!(
        "{route} needs every shard, and shard {shard} stopped answering earlier in this request: \
         {}",
        issue.detail
    );
    Status::new(loss_code(std::iter::once(issue)), message)
}

/// The failure of a request none of whose `planned` shards answered, with
/// the last cause.
pub fn no_shard_answered(planned: usize, issues: &[QueryIssue]) -> Status {
    let lost = || issues.iter().filter(|issue| is_shard_loss(issue));
    let cause = lost()
        .next_back()
        .map_or_else(String::new, |issue| format!(": {}", issue.detail));
    let message = format!("none of the {planned} shards the query asked answered{cause}");
    Status::new(loss_code(lost()), message)
}

#[cfg(test)]
mod tests {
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
        for sent in [
            Status::unknown("the shard's own word"),
            Status::internal("the shard's own word"),
            Status::cancelled("the shard's own word"),
        ] {
            assert!(!broke_in_transit(&sent), "{sent}");
            assert_eq!(shard_code(&sent), sent.code());
            assert!(!may_degrade(shard_reason(&sent)), "{sent}");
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
}
