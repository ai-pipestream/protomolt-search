//! How a public request enters its scope, and how its fan-outs read that
//! scope: the timeout they run under and the shards they leave out.

use std::future::Future;

use super::request_policy::{RequestAsks, RequestPolicy};
use super::request_scope::{awaited_until, KeptRow, RequestScope, ShardAnswer, ShardLoss};
use super::*;
use crate::pb::QueryStage;
use crate::query_status::QueryOutcome;

macro_rules! asks_of {
    ($($request:ty => $cursor:expr),* $(,)?) => {$(
        impl From<&$request> for RequestAsks {
            fn from(request: &$request) -> Self {
                let has_cursor: fn(&$request) -> bool = $cursor;
                Self {
                    allow_partial_results: request.allow_partial_results,
                    shard_timeout_ms: request.shard_timeout_ms,
                    query_timeout_ms: request.query_timeout_ms,
                    without_query_timeout: false,
                    include_shard_stats: request.include_shard_stats,
                    has_cursor: has_cursor(request),
                }
            }
        }
    )*};
}

asks_of! {
    SearchRequest => |_| false,
    Bm25SearchRequest => |_| false,
    HybridSearchRequest => |_| false,
    crate::pb::QueryRequest => |request| !request.cursor.is_empty(),
}

/// What the workers of one fan-out share with the request they serve: the
/// clock their waits run on and the rule for going on without a shard.
#[derive(Clone)]
pub(in crate::coordinator) struct FanoutTerms {
    scope: Option<Arc<RequestScope>>,
    shard_timeout: Duration,
}

impl FanoutTerms {
    /// When a wait on a shard that starts now must end.
    pub(in crate::coordinator) fn deadline(&self) -> tokio::time::Instant {
        match &self.scope {
            Some(scope) => scope.fanout_deadline(),
            None => tokio::time::Instant::now() + self.shard_timeout,
        }
    }

    /// How long a wait on a shard that starts now may last, in milliseconds, as
    /// a relay is told of it.
    pub(in crate::coordinator) fn wait_ms(&self) -> u32 {
        ms_until(self.deadline())
    }

    /// Whether the request may go on without the shard that returned
    /// `error`.
    pub(in crate::coordinator) fn may_lose(&self, error: &Status) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|scope| scope.may_lose(error))
    }

    /// Whether the request accepts an answer with a shard left out.
    pub(in crate::coordinator) fn allows_partial(&self) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|scope| scope.allows_partial())
    }

    /// The outcome of `call` to the copy of `shard` at `address` until `deadline`, or what
    /// `late` says after it.
    pub(in crate::coordinator) async fn awaited<T>(
        &self,
        (shard, address): (usize, &str),
        deadline: tokio::time::Instant,
        call: impl Future<Output = Result<T, Status>>,
        late: impl Fn() -> Status + Clone + Send + 'static,
    ) -> Result<T, Status> {
        let scope = self.scope.as_ref();
        let awaited = scope.map(|it| it.awaits((shard, address), deadline, late.clone()));
        awaited_until((deadline, awaited), call, late).await
    }

    /// Settle a shard's failure at the read barrier: the barrier opens
    /// without a shard the request goes on without, and closes for every
    /// shard otherwise.
    pub(in crate::coordinator) fn settle(
        &self,
        admission: &crate::vector_read::VectorReadBarrier,
        shard: usize,
        error: &Status,
    ) {
        if self.may_lose(error) {
            admission.excuse(shard);
        } else {
            admission.fail(error.clone());
        }
    }
}

/// How long a wait that starts now and ends at `deadline` lasts, in milliseconds, as a
/// relay is told of it.
pub(in crate::coordinator) fn ms_until(deadline: tokio::time::Instant) -> u32 {
    as_timeout_ms(deadline.saturating_duration_since(tokio::time::Instant::now()))
}

/// `wait` as a request states a time limit: one that is over is stated as the
/// shortest there is.
fn as_timeout_ms(wait: Duration) -> u32 {
    let max = u128::from(crate::query_status::MAX_TIMEOUT_MS);
    wait.as_millis().clamp(1, max) as u32
}

impl CoordinatorServiceImpl {
    /// The terms a fan-out of this request hands its workers.
    pub(in crate::coordinator) fn fanout_terms(&self) -> FanoutTerms {
        FanoutTerms {
            scope: self.request_scope.clone(),
            shard_timeout: self.limits.shard_timeout,
        }
    }

    /// The policy a request with these asks runs under on this coordinator.
    pub(super) fn request_policy(
        &self,
        asks: RequestAsks,
        grpc_budget: Option<Duration>,
    ) -> Result<RequestPolicy, Status> {
        RequestPolicy::resolve(asks, self.limits, self.allow_partial_results, grpc_budget)
    }

    fn new_scope(&self, policy: RequestPolicy) -> RequestScope {
        let (primaries, ledger) = (self.node_addrs.clone(), Arc::clone(&self.health));
        RequestScope::new(policy, primaries, ledger).beside(&self.replica_addrs)
    }

    /// The clone a public request runs on, carrying its scope. `None` when
    /// this clone already serves a request: a route called from inside a
    /// request reports to that request's scope.
    pub(super) fn enter_request(
        &self,
        asks: RequestAsks,
        grpc_budget: Option<Duration>,
    ) -> Result<Option<Self>, Status> {
        if self.request_scope.is_some() {
            return Ok(None);
        }
        let policy = self.request_policy(asks, grpc_budget)?;
        let mut scoped = self.clone();
        scoped.request_scope = Some(Arc::new(self.new_scope(policy)));
        Ok(Some(scoped))
    }

    /// The clone a relay serves one call of its parent on. The relay's own
    /// shard timeout bounds each child; the parent says whether the relay
    /// may answer without one, and perhaps how long it waits itself.
    pub(crate) fn relaying(&self, allow_partial: bool, parent_waits: Option<Duration>) -> Self {
        let shard_timeout = self.limits.shard_timeout;
        let policy = RequestPolicy::relayed(allow_partial, shard_timeout, parent_waits);
        let mut scoped = self.clone();
        scoped.request_scope = Some(Arc::new(self.new_scope(policy)));
        scoped
    }

    pub(super) fn entered(&self) -> Result<&Arc<RequestScope>, Status> {
        self.request_scope
            .as_ref()
            .ok_or_else(|| Status::internal("a request ran outside its scope"))
    }

    /// Run one public request on the clone that carries its scope, under
    /// the request's own deadline. A route called from inside another
    /// request runs on that request's scope and deadline. A shard call
    /// that broke in transit fails the request as `UNAVAILABLE`.
    pub(super) async fn serve_request<T, Fut>(
        &self,
        asks: RequestAsks,
        grpc_budget: Option<Duration>,
        body: impl FnOnce(Self) -> Fut,
    ) -> Result<T, Status>
    where
        Fut: Future<Output = Result<T, Status>>,
    {
        // The body runs boxed, as in the metrics seam: a request's future
        // is tens of kilobytes, and an unoptimized build copies one held by
        // value through this frame's stack.
        let Some(entered) = self.enter_request(asks, grpc_budget)? else {
            return Box::pin(body(self.clone())).await;
        };
        let until = entered.entered()?.query_deadline();
        let work = Box::pin(body(entered.clone()));
        entered.answer_by(until, work).await
    }

    /// What the shards of this request did. A request no shard answered
    /// fails.
    pub(crate) fn request_outcome(&self) -> Result<QueryOutcome, Status> {
        let scope = self.entered()?;
        scope.require_an_answer()?;
        Ok(scope.outcome())
    }

    /// Fail a request whose every asked shard was left out. Outside a
    /// request nothing is left out.
    pub(crate) fn require_an_answer(&self) -> Result<(), Status> {
        match &self.request_scope {
            Some(scope) => scope.require_an_answer(),
            None => Ok(()),
        }
    }

    /// Run `search` until every shard whose rows its answer took from the
    /// clustered vector backend confirms them. A shard that does not is left
    /// out of the next run, so losses run it again at most once per shard.
    pub(super) async fn run_confirmed<T, Fut>(
        &self,
        search: impl Fn(Self) -> Fut,
    ) -> Result<T, Status>
    where
        Fut: Future<Output = Result<T, Status>>,
    {
        #[cfg(feature = "net")]
        loop {
            let answer = self.knowing_every_column(&search).await?;
            if self.backend_rows_confirmed().await? {
                return Ok(answer);
            }
        }
        #[cfg(not(feature = "net"))]
        self.knowing_every_column(search).await
    }

    /// The outcome as this request's response states it: a caller under a
    /// document grant or field permissions learns the status, the shard
    /// counts and each issue's reason, stage and shard, and nothing of the
    /// fleet behind them.
    pub(super) fn disclosed_outcome(&self) -> Result<QueryOutcome, Status> {
        let mut outcome = self.request_outcome()?;
        if self.document_visibility.is_some() || self.field_permissions.is_some() {
            outcome.withhold_execution_details();
        }
        Ok(outcome)
    }

    /// Record that an optional stage failed with `error` and the stage
    /// before it stands. Returns false when the query must fail with the
    /// error instead.
    pub(crate) fn stage_fell_back(&self, stage: QueryStage, error: &Status) -> bool {
        self.request_scope.as_ref().is_some_and(|scope| {
            let reason = crate::query_status::stage_reason(error);
            scope.stage_fell_back(reason, stage, error.message().to_string())
        })
    }

    /// Record that a stage had no input for `rows` rows and left them as
    /// the stage before it ranked them.
    pub(crate) fn stage_missed_rows(&self, stage: QueryStage, rows: usize) {
        if let Some(scope) = &self.request_scope {
            let detail = format!("{rows} rows had no input for the stage");
            scope.stage_fell_back(crate::pb::QueryIssueReason::MissingCandidate, stage, detail);
        }
    }

    /// When a stage that calls outside the fleet must give up, in Unix
    /// microseconds: when a fan-out that starts now would. 0, no limit,
    /// outside a request.
    pub(crate) fn stage_deadline_us(&self) -> u64 {
        let Some(scope) = &self.request_scope else {
            return 0;
        };
        let left = scope
            .fanout_deadline()
            .saturating_duration_since(tokio::time::Instant::now());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        ((now + left).as_micros().min(u128::from(u64::MAX)) as u64).max(1)
    }

    /// [`Self::fanout_timeout`] in milliseconds: the identity exchange's own
    /// time limit, and what a relay is told of its caller's patience.
    pub(crate) fn fanout_timeout_ms(&self) -> u32 {
        as_timeout_ms(self.fanout_timeout())
    }

    /// How long a fan-out that starts now may wait for a shard.
    pub(in crate::coordinator) fn fanout_timeout(&self) -> Duration {
        match &self.request_scope {
            Some(scope) => scope
                .fanout_deadline()
                .saturating_duration_since(tokio::time::Instant::now()),
            None => self.limits.shard_timeout,
        }
    }

    /// When a fan-out that starts now must stop waiting for its shards.
    pub(crate) fn fanout_deadline(&self) -> tokio::time::Instant {
        match &self.request_scope {
            Some(scope) => scope.fanout_deadline(),
            None => tokio::time::Instant::now() + self.limits.shard_timeout,
        }
    }

    /// When a fan-out of this request that starts now must stop waiting.
    /// None outside a request: a call that serves no query keeps its own
    /// wait.
    pub(in crate::coordinator) fn request_deadline(&self) -> Option<tokio::time::Instant> {
        self.request_scope
            .as_ref()
            .map(|scope| scope.fanout_deadline())
    }

    /// Note each copy that answered this request without a shard below it.
    pub(in crate::coordinator) fn gave_parts(&self) {
        if let Some(scope) = &self.request_scope {
            scope.gave_parts(&self.node_addrs);
        }
    }

    /// Hold this request to answers every asked shard stands behind, from
    /// here on, for `route`, which counts rows or returns an exact set.
    /// Fails when the request already goes on without a shard. Outside a
    /// request nothing is left out.
    pub(crate) fn require_every_shard(&self, route: &str) -> Result<(), Status> {
        match &self.request_scope {
            Some(scope) => {
                // One that answered without a shard below it ends the request here, and
                // another run has to ask its other copy.
                self.gave_parts();
                scope.require_every_shard(route)
            }
            None => Ok(()),
        }
    }

    /// Whether this request already goes on without the shard. A fan-out
    /// leaves such a shard out; a stage that cannot do without it fails
    /// when it asks for the shard's link.
    pub(crate) fn shard_lost(&self, shard: usize) -> bool {
        self.request_scope
            .as_ref()
            .is_some_and(|scope| scope.is_lost(shard))
    }

    /// Whether every shard this request asked answered in full. Outside a
    /// request nothing is left out.
    pub(crate) fn answer_is_whole(&self) -> bool {
        self.request_scope
            .as_ref()
            .is_none_or(|scope| scope.whole())
    }

    /// Whether this request goes on without any shard.
    pub(in crate::coordinator) fn any_shard_lost(&self) -> bool {
        self.request_scope
            .as_ref()
            .is_some_and(|scope| scope.any_lost())
    }

    /// Whether `shard` said, in this request, that it is still bringing back
    /// rows.
    pub(in crate::coordinator) fn shard_lacks_rows(&self, shard: usize) -> bool {
        self.request_scope
            .as_ref()
            .is_some_and(|scope| scope.lacks_rows(shard))
    }

    /// Whether any shard said so.
    #[cfg(feature = "net")]
    pub(in crate::coordinator) fn any_shard_lacks_rows(&self) -> bool {
        (0..self.node_addrs.len()).any(|shard| self.shard_lacks_rows(shard))
    }

    /// Leave a failed shard out of the request when the request allows it:
    /// only inside a request that accepts a partial answer, and only for an
    /// error that says the shard is slow, away or overloaded. Returns
    /// whether the shard was left out; the caller fails the query with
    /// `error` when it was not, and the shard's health is marked as for a
    /// shard that was left out.
    pub(crate) fn lose_shard(
        &self,
        shard: usize,
        stage: QueryStage,
        error: &Status,
        elapsed: Duration,
    ) -> bool {
        let keeping = KeptRows {
            held: Vec::new(),
            rows: 0,
            elapsed,
            by_replica: false,
        };
        self.lose_shard_keeping(shard, stage, error, keeping)
    }

    /// [`Self::lose_shard`] for a shard whose scan did not finish although
    /// rows of it stay in the answer.
    pub(crate) fn lose_shard_keeping(
        &self,
        shard: usize,
        stage: QueryStage,
        error: &Status,
        keeping: KeptRows,
    ) -> bool {
        let Some(scope) = &self.request_scope else {
            return false;
        };
        let asked = self.copy_address(shard, keeping.by_replica);
        if !scope.may_lose(error) {
            scope.failed(shard, asked, error);
            return false;
        }
        scope.copy_failed(shard, asked, error);
        scope.lose(ShardLoss {
            shard,
            stage,
            target: &self.node_addrs[shard],
            error,
            rows: keeping.rows,
            retained: keeping.held,
            elapsed: keeping.elapsed,
        });
        true
    }

    /// Refuse a stage that needs a shard this request went on without for
    /// a row the answer keeps from it.
    pub(crate) fn refuse_kept_rows(&self, ids: &[u64], stage: &str) -> Result<(), Status> {
        match &self.request_scope {
            Some(scope) => scope.refuse_retained(ids, stage),
            None => Ok(()),
        }
    }

    /// Take out of `ids` the rows kept from shards this request went on
    /// without, with the identity each arrived with.
    pub(crate) fn kept_identities(
        &self,
        ids: &mut Vec<u64>,
    ) -> Result<HashMap<u64, Option<crate::pb::DocumentIdentity>>, Status> {
        match &self.request_scope {
            Some(scope) => scope.kept_identities(ids),
            None => Ok(HashMap::new()),
        }
    }

    /// The shards whose primary the request waited for in vain, and whose replica it has
    /// to ask first now: waiting once more would leave no time for the other.
    pub(in crate::coordinator) fn replicas_first(&self) -> Vec<u32> {
        let Some(scope) = &self.request_scope else {
            return Vec::new();
        };
        let late = |shard: &usize| {
            let has_replica = self.replica_addrs.get(*shard).is_some_and(Option::is_some);
            has_replica && scope.waited_for(*shard, &self.node_addrs[*shard])
        };
        let shards = (0..self.node_addrs.len()).filter(late);
        shards.map(|shard| shard as u32).collect()
    }

    /// `shard` gave an answer that may stand, though it can go on to more.
    pub(crate) fn shard_gave_an_answer(&self, shard: usize) {
        if let Some(scope) = &self.request_scope {
            scope.gave_an_answer(shard);
        }
    }

    /// Where `shard` is asked, or its replica when the request reads both.
    pub(in crate::coordinator) fn copy_address(&self, shard: usize, by_replica: bool) -> &str {
        let replica = self.replica_addrs.get(shard).and_then(Option::as_deref);
        let replica = replica.filter(|_| by_replica);
        replica.unwrap_or(&self.node_addrs[shard])
    }

    /// Report a shard that answered a stage, as `ShardAnswer` takes it.
    pub(crate) fn shard_answered(&self, report: ShardReport) {
        let Some(scope) = &self.request_scope else {
            return;
        };
        scope.answered(ShardAnswer {
            shard: report.shard,
            stage: report.stage,
            target: self.copy_address(report.shard, report.by_replica),
            rows: report.rows,
            elapsed: report.elapsed,
        });
    }

    /// Report, beside the loss of a shard, that rows the answer dropped from
    /// its primary had already raised a floor that pruned other shards.
    pub(in crate::coordinator) fn shard_pruned_by_dropped_rows(
        &self,
        shard: usize,
        stage: QueryStage,
    ) {
        if let Some(scope) = &self.request_scope {
            scope.pruned_by_dropped_rows(shard, stage);
        }
    }

    /// Report that a shard returned a full reply of a beam narrower than
    /// the answer, whose lowest row still made the answer.
    pub(in crate::coordinator) fn shard_beam_full(
        &self,
        shard: usize,
        stage: QueryStage,
        beam: u32,
        rows: usize,
    ) {
        if let Some(scope) = &self.request_scope {
            scope.beam_full(shard, stage, beam, rows);
        }
    }

    /// Report that a shard's replica answered because its primary failed.
    pub(in crate::coordinator) fn shard_failed_over(
        &self,
        shard: usize,
        stage: QueryStage,
        primary_error: &Status,
    ) {
        if let Some(scope) = &self.request_scope {
            scope.failover(shard, stage, primary_error);
        }
    }

    /// Report that a shard's replica answered before its primary.
    pub(in crate::coordinator) fn shard_by_replica(&self, shard: usize, stage: QueryStage) {
        if let Some(scope) = &self.request_scope {
            scope.by_replica(shard, stage);
        }
    }

    /// Report that nothing of a seed pass and of the vector pass under its cap
    /// is in the answer.
    pub(in crate::coordinator) fn seeded_passes_dropped(&self) {
        if let Some(scope) = &self.request_scope {
            scope.replicas_dropped(&[QueryStage::DenseSeed, QueryStage::Dense]);
        }
    }

    /// Take over what a shard said about its own answer: a node says it is
    /// complete, a relay may say which of its children it went on without.
    /// Outside a request nothing but a complete answer is accepted.
    pub(crate) fn shard_reported(
        &self,
        shard: usize,
        status: i32,
        coverage: Option<crate::pb::QueryCoverage>,
        issues: Vec<crate::pb::QueryIssue>,
    ) -> Result<(), Status> {
        match &self.request_scope {
            Some(scope) => scope.below(shard, status, coverage, issues),
            None => crate::query_status::complete_or_refused(shard, status, &issues, false),
        }
    }
}

/// The rows an answer keeps from a shard the request goes on without.
pub(crate) struct KeptRows {
    /// The rows this request holds. A relay holds none: it forwards rows
    /// to its parent as they arrive.
    pub(crate) held: Vec<KeptRow>,
    /// How many rows the answer keeps.
    pub(crate) rows: u64,
    /// How long the shard had been given.
    pub(crate) elapsed: Duration,
    /// Whether the copy that failed last is the shard's replica.
    pub(crate) by_replica: bool,
}

/// One shard's answer to one stage, as a fan-out reports it.
pub(crate) struct ShardReport {
    pub(crate) shard: usize,
    pub(crate) stage: QueryStage,
    pub(crate) by_replica: bool,
    pub(crate) rows: u64,
    pub(crate) elapsed: Duration,
}

#[cfg(test)]
#[path = "request_entry_tests.rs"]
mod tests;
