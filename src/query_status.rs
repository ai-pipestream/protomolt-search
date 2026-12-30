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

/// An answer that states how complete it is.
pub(crate) trait StatesOutcome {
    fn issues(&mut self) -> &mut Vec<QueryIssue>;

    /// How many shards the answer lacks, wholly or in part.
    fn shards_short(&self) -> u32;
}

impl<T: StatesOutcome> StatesOutcome for tonic::Response<T> {
    fn issues(&mut self) -> &mut Vec<QueryIssue> {
        self.get_mut().issues()
    }

    fn shards_short(&self) -> u32 {
        self.get_ref().shards_short()
    }
}

/// An answer beside something the caller learns of its search.
impl<T: StatesOutcome, B> StatesOutcome for (T, B) {
    fn issues(&mut self) -> &mut Vec<QueryIssue> {
        self.0.issues()
    }

    fn shards_short(&self) -> u32 {
        self.0.shards_short()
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

        impl StatesOutcome for $response {
            fn issues(&mut self) -> &mut Vec<QueryIssue> {
                &mut self.issues
            }

            fn shards_short(&self) -> u32 {
                let short = |coverage: &QueryCoverage| {
                    coverage.shards_missing.saturating_add(coverage.shards_partial)
                };
                self.coverage.as_ref().map_or(0, short)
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
/// reset stream, a connection that closed, a timer of the channel, or a peer
/// that hung up for its load, under RESOURCE_EXHAUSTED. A status the shard
/// sent has no source.
pub fn broke_in_transit(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unknown | Code::Internal | Code::Cancelled | Code::ResourceExhausted
    ) && std::error::Error::source(status).is_some_and(|source| !source.is::<BothCopies>())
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

/// A failed shard call as whoever asked is told of it: under the code it
/// counts under. The transport error that tells a call that broke in
/// transit from a status the shard sent does not travel with the status,
/// so the code has to say it.
pub fn passed_on(status: Status) -> Status {
    if !broke_in_transit(&status) {
        return status;
    }
    Status::with_metadata(
        Code::Unavailable,
        status.message(),
        status.metadata().clone(),
    )
}

/// The reason a failed shard call is reported under.
pub fn shard_reason(status: &Status) -> QueryIssueReason {
    if crate::backend_rows::is_out_of_date(status) {
        return QueryIssueReason::BackendOutOfDate;
    }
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

/// Whether a failure that ends a shard's stream says only that the shard,
/// or the way to it, went away: `UNAVAILABLE`, `DEADLINE_EXCEEDED`, or any
/// error the transport raised in place of a status the shard sent. After
/// the shard's whole answer such a failure leaves that answer whole; any
/// other is the shard breaking the protocol of its stream.
pub fn went_away(status: &Status) -> bool {
    std::error::Error::source(status).is_some()
        || matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded)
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
/// not in, and a copy that said otherwise would hide that. A copy of a shard
/// that is bringing back rows lacks them as well. Every other
/// failure is the copy's own, and the other copy holds the same rows, but for the
/// newest ones that it has not caught up on.
pub fn replica_may_answer(error: &Status) -> bool {
    let refused = matches!(
        shard_reason(error),
        QueryIssueReason::InvalidRequest | QueryIssueReason::Unauthorized
    );
    !refused
        && error.code() != Code::FailedPrecondition
        && !crate::rows_coming_back::is_refusal(error)
}

/// Whether an answer may stand without the shard or stage a reason names.
/// Every other reason fails the query whatever the request allows.
pub fn may_degrade(reason: QueryIssueReason) -> bool {
    matches!(
        reason,
        QueryIssueReason::ShardTimeout
            | QueryIssueReason::ShardUnavailable
            | QueryIssueReason::ReplicaFailover
            | QueryIssueReason::ReplicaAnswered
            | QueryIssueReason::StageTimeout
            | QueryIssueReason::StageUnavailable
            | QueryIssueReason::MissingCandidate
            | QueryIssueReason::ResourceExhausted
            | QueryIssueReason::PrunedByDroppedRows
            | QueryIssueReason::RowsComingBack
            | QueryIssueReason::BackendOutOfDate
            | QueryIssueReason::StartedOver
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

impl crate::pb::StreamWidening {
    /// The shards that would have gone on and could not be told to.
    pub fn skipped(&self) -> u32 {
        self.skipped_wait_ended.saturating_add(self.skipped_failed)
    }

    /// Count in what became of another shard, or of another relay's.
    pub fn add(&mut self, other: &Self) {
        let sum = |into: &mut u32, from: u32| *into = into.saturating_add(from);
        sum(&mut self.paused, other.paused);
        sum(&mut self.went_on, other.went_on);
        sum(&mut self.skipped_wait_ended, other.skipped_wait_ended);
        sum(&mut self.skipped_failed, other.skipped_failed);
        sum(&mut self.at_once, other.at_once);
    }
}

impl crate::pb::ShardScanStats {
    /// Whether the scan had no part to count because the shard holds no row
    /// with a vector. One that found rows all the same is not believed.
    pub fn states_no_vectors(&self) -> bool {
        self.without_vectors
            && (self.parts_total, self.fp32_rows_scored) == (0, 0)
            && self.candidates_collected == 0
    }
}

impl crate::pb::StreamSearchSummary {
    /// As [`crate::pb::ShardScanStats::states_no_vectors`], for a stream.
    pub fn states_no_vectors(&self) -> bool {
        self.without_vectors
            && (self.parts_total, self.fp32_rows_scored) == (0, 0)
            && self.emitted == 0
    }

    /// Whether the shard certified its whole scan.
    pub fn certified(&self) -> bool {
        self.status == QueryStatus::Success as i32
    }

    /// Whether this is a relay's partial answer in which no leaf shard
    /// finished its scan: it has rows, and no certificate to pass on.
    pub fn no_scan_finished(&self) -> bool {
        !self.certified()
            && !self.issues.is_empty()
            && self
                .coverage
                .is_some_and(|coverage| coverage.shards_complete == 0)
    }

    /// The score space the scans under this summary ran in. `None` for a
    /// relay's partial answer in which no leaf shard finished: what names a
    /// score space is a finished scan's certificate, and the relay has none
    /// to pass on. Any other summary without one is refused, told of as
    /// `shard`.
    pub fn score_space(&self, shard: impl std::fmt::Display) -> Result<Option<&str>, Status> {
        if !self.scoring_fingerprint.is_empty() {
            return Ok(Some(&self.scoring_fingerprint));
        }
        if self.no_scan_finished() {
            return Ok(None);
        }
        Err(Status::failed_precondition(format!(
            "{shard} completed without a vector scoring fingerprint"
        )))
    }

    /// Hold this summary to the score space of the ones before it: the first
    /// that names one sets `joined`, and one that names another is refused,
    /// since its scores compare with none of theirs.
    pub(crate) fn join_score_space(
        &self,
        shard: impl std::fmt::Display,
        joined: &mut Option<String>,
    ) -> Result<(), Status> {
        let Some(space) = self.score_space(&shard)? else {
            return Ok(());
        };
        match joined {
            Some(expected) if expected != space => Err(Status::failed_precondition(format!(
                "{shard} vector scoring fingerprint {space} differs from {expected}"
            ))),
            Some(_) => Ok(()),
            None => {
                *joined = Some(space.to_owned());
                Ok(())
            }
        }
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
    let mut both = Status::new(
        code,
        format!("shard {shard}: primary failed ({primary}); replica failed ({replica})"),
    );
    both.set_source(std::sync::Arc::new(BothCopies));
    both
}

/// The source of an error that stands for both copies of a shard.
#[derive(Debug)]
struct BothCopies;

impl std::fmt::Display for BothCopies {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("both copies of the shard failed")
    }
}

impl std::error::Error for BothCopies {}

/// Whether `error` came from [`both_failed`], so no copy is left to ask.
pub(crate) fn is_of_both_copies(error: &Status) -> bool {
    std::error::Error::source(error).is_some_and(|source| source.is::<BothCopies>())
}

/// Whether `issue` names a shard the answer goes on without. A shard whose
/// replica answered for it is not one, nor is one whose failure started the
/// search over, nor one that answers without rows it is still bringing back.
pub fn is_shard_loss(issue: &QueryIssue) -> bool {
    issue.shard.is_some()
        && !is_by_replica(issue)
        && issue.reason != QueryIssueReason::StartedOver as i32
        && !lacks_rows(issue)
}

/// Whether `issue` names a shard whose replica answered for it.
pub fn is_by_replica(issue: &QueryIssue) -> bool {
    use QueryIssueReason::{ReplicaAnswered, ReplicaFailover};
    [ReplicaAnswered, ReplicaFailover].contains(&issue.reason())
}

/// Whether `issue` names a shard that is still bringing back rows.
pub fn lacks_rows(issue: &QueryIssue) -> bool {
    issue.reason == QueryIssueReason::RowsComingBack as i32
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
/// goes on without the shard `issue` names, or without some of its rows.
pub fn lost_shard_failure(route: &str, issue: &QueryIssue) -> Status {
    let shard = issue.shard.unwrap_or_default();
    let found = if lacks_rows(issue) {
        "does not hold all its rows"
    } else {
        "stopped answering earlier in this request"
    };
    let message = format!(
        "{route} needs every shard, and shard {shard} {found}: {}",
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
mod tests;
