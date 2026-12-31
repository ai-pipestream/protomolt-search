//! One unary call to every shard a request still asks.

use std::future::Future;
use std::time::Duration;

use tokio::task::JoinHandle;

use super::request_scope::{awaited_until, AwaitedCall};
use super::*;
use crate::pb::QueryStage;
use crate::query_status::{both_failed, may_degrade, shard_reason};

/// One shard, and the request in whose health record it is marked when a
/// call to it fails.
pub(in crate::coordinator) struct ShardMark {
    shard: usize,
    /// The copy that is asked.
    address: String,
    /// The request goes on without the answer when the shard is away.
    dispensable: bool,
    scope: Option<Arc<super::request_scope::RequestScope>>,
    /// The version the request holds the shard to, and where it may have been
    /// remembered from.
    held: Option<(Arc<crate::stats_cache::StatsCache>, StatsClaim)>,
}

impl ShardMark {
    /// The copy is asked, for an answer that the request can't do without.
    fn awaits(
        &self,
        until: tokio::time::Instant,
        late: impl Fn() -> Status + Send + 'static,
    ) -> Option<AwaitedCall> {
        let scope = self.scope.as_ref().filter(|_| !self.dispensable)?;
        Some(scope.awaits((self.shard, &self.address), until, late))
    }

    /// Pass `answer` on, marking the shard when it is a failure. A version that
    /// the shard refuses as out of date is not remembered for the next request.
    pub(in crate::coordinator) fn noted<T>(&self, answer: Result<T, Status>) -> Result<T, Status> {
        if let (Err(error), Some(scope)) = (&answer, &self.scope) {
            match self.dispensable && may_degrade(shard_reason(error)) {
                true => scope.did_without(self.shard, &self.address, error),
                false => scope.failed(self.shard, &self.address, error),
            }
        }
        if let (Err(error), Some((cache, claim))) = (&answer, &self.held) {
            if is_stale_stats(error) {
                cache.outdated(self.shard, *claim);
            }
        }
        answer
    }
}

/// The error of a shard that ends a fan-out, and what came of the others.
pub(crate) struct Refused<T> {
    pub(crate) error: Status,
    pub(crate) answers: Vec<(usize, T)>,
    /// The calls not looked at yet. Each ends by the deadline of the fan-out.
    pub(crate) waiting: Vec<JoinHandle<(Duration, Result<T, Status>)>>,
}

impl<T> From<Status> for Refused<T> {
    fn from(error: Status) -> Self {
        Self {
            error,
            answers: Vec::new(),
            waiting: Vec::new(),
        }
    }
}

/// What one copy of a shard failed with while its other copy is awaited,
/// kept where the shard's clock reads it. The two copies have that one
/// clock. A copy still silent when it runs out has timed out as a copy of
/// its own, and its timeout is weighed beside the failure noted here,
/// where a timeout of the pair as a whole would have replaced it.
#[derive(Default)]
pub(in crate::coordinator) struct FailedCopy {
    failed: std::sync::Mutex<Option<Failed>>,
    /// When the clock runs out, if it does.
    until: Option<tokio::time::Instant>,
}

/// The copy that failed, with its error, of the two that are asked.
enum Failed {
    Neither,
    Primary(Status),
    Replica(Status),
}

impl FailedCopy {
    /// For two copies whose clock runs out at `until`.
    pub(in crate::coordinator) fn until(until: Option<tokio::time::Instant>) -> Self {
        Self {
            until,
            ..Default::default()
        }
    }

    /// What `said_ms`, the time a call has by itself, is for the copy asked last: that
    /// one has what the other left. A relay that knows it can still say what it lacks.
    pub(in crate::coordinator) fn time_left_ms(&self, said_ms: Option<u32>) -> Option<u32> {
        said_ms
            .into_iter()
            .chain(self.until.map(super::request_entry::ms_until))
            .min()
    }

    /// The primary failed with `error`, and the replica is awaited.
    pub(in crate::coordinator) fn primary(&self, error: &Status) {
        self.note(Failed::Primary(error.clone()));
    }

    /// The replica failed with `error`, and the primary is awaited.
    pub(in crate::coordinator) fn replica(&self, error: &Status) {
        self.note(Failed::Replica(error.clone()));
    }

    /// Both copies are asked and neither has said anything: when the clock runs out,
    /// both have timed out.
    pub(in crate::coordinator) fn both_awaited(&self) {
        self.note(Failed::Neither);
    }

    fn note(&self, failed: Failed) {
        *self.failed.lock().expect("failed copy poisoned") = Some(failed);
    }

    /// What one copy failed with while the other is awaited.
    pub(in crate::coordinator) fn error(&self) -> Option<Status> {
        let failed = self.failed.lock().expect("failed copy poisoned");
        match failed.as_ref()? {
            Failed::Neither => None,
            Failed::Primary(error) | Failed::Replica(error) => Some(error.clone()),
        }
    }

    /// The shard's error once its clock has run out: `late`, the timeout of
    /// the copy still awaited, beside what the other copy failed with.
    pub(in crate::coordinator) fn timed_out(&self, shard: u32, late: Status) -> Status {
        let failed = self.failed.lock().expect("failed copy poisoned");
        match failed.as_ref() {
            None => late,
            Some(Failed::Neither) => both_failed(shard, &late, &late),
            Some(Failed::Primary(primary)) => both_failed(shard, primary, &late),
            Some(Failed::Replica(replica)) => both_failed(shard, &late, replica),
        }
    }
}

/// One unary call to one shard: until when its answer is awaited, and the
/// mark of a shard that is slow or away.
pub(in crate::coordinator) struct ShardCall {
    mark: ShardMark,
    deadline: tokio::time::Instant,
    /// What has run out at the deadline, for the error of a silent shard.
    limit: &'static str,
    /// The request leaves the shard alone, so the call is not made.
    left_alone: bool,
}

impl ShardCall {
    /// This call, for a caller that goes on without the answer of a shard that is
    /// away: its failure ends no search.
    pub(in crate::coordinator) fn dispensable(mut self) -> Self {
        self.mark.dispensable = true;
        self
    }

    /// Wait for the shard's answer until the call's deadline. `what` names
    /// the call in the error a shard that does not answer in time is
    /// reported with. A shard that times out or is away is marked in the
    /// health record, whatever the request then does about the failure.
    pub(in crate::coordinator) async fn answer<T>(
        &self,
        what: &str,
        call: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<T, Status> {
        if self.left_alone {
            return Err(Status::unavailable(format!(
                "{what}: the shard did not say in time at which version it stands"
            )));
        }
        let said_nothing = format!("{what} exceeded {}", self.limit);
        let late = move || Status::deadline_exceeded(&said_nothing);
        let awaited = self.mark.awaits(self.deadline, late.clone());
        let answer = awaited_until((self.deadline, awaited), call, late).await;
        self.mark.noted(answer.map(Response::into_inner))
    }

    /// What `run` ends with, the stream of the call, or `late` when its time is over. The
    /// round that it is a part of marks the shard.
    pub(in crate::coordinator) async fn ran<T>(
        self,
        run: impl Future<Output = Result<T, Status>>,
        late: String,
    ) -> Result<T, Status> {
        let late = move || Status::deadline_exceeded(&late);
        let awaited = self.mark.awaits(self.deadline, late.clone());
        awaited_until((self.deadline, awaited), run, late).await
    }
}

impl CoordinatorServiceImpl {
    /// A unary call to `shard` that waits until `deadline`.
    pub(in crate::coordinator) fn shard_call(
        &self,
        shard: usize,
        deadline: tokio::time::Instant,
    ) -> ShardCall {
        ShardCall {
            mark: self.shard_mark(shard),
            deadline,
            limit: match &self.request_scope {
                Some(scope) if scope.ends_the_budget(deadline) => {
                    "the time the request had for its shards"
                }
                _ => "the shard timeout",
            },
            left_alone: false,
        }
    }

    /// As [`Self::shard_call`], for a call whose answer this request does
    /// without when the shard is away: see [`Self::wanted_answer`].
    pub(in crate::coordinator) fn shard_call_if_heard(
        &self,
        shard: usize,
        deadline: tokio::time::Instant,
    ) -> ShardCall {
        let mut call = self.shard_call(shard, self.deadline_of(shard, deadline));
        call.left_alone = self.leaves_alone(shard);
        call.mark.dispensable = self.rules_out(shard);
        call
    }

    /// The health mark of `shard`, for a call that runs on a clock of its
    /// own.
    pub(in crate::coordinator) fn shard_mark(&self, shard: usize) -> ShardMark {
        let claims = self.query_read_versions.as_ref();
        let held = claims.and_then(|claims| claims.get(shard));
        ShardMark {
            shard,
            address: self.node_addrs[shard].clone(),
            dispensable: false,
            scope: self.request_scope.clone(),
            held: held.map(|claim| (Arc::clone(&self.stats_cache), *claim)),
        }
    }

    /// Count every shard `mask` does not rule out as standing behind the
    /// request's answer in full. For a route that fails unless each shard
    /// it asks answers, once its fan-out is through, and for the clustered
    /// backend, whose one index holds the rows of every shard.
    pub(in crate::coordinator) fn every_shard_answered(
        &self,
        mask: Option<&crate::placement::ShardMask>,
    ) {
        if let Some(scope) = &self.request_scope {
            scope.every_shard_answered(mask.map(|mask| mask.skipped.as_slice()));
        }
    }

    /// As [`Self::every_shard_answered`], for a relay: every child that `mask` does
    /// not rule out and that was not lost to it answered.
    pub(crate) fn children_answered(&self, mask: Option<&crate::placement::ShardMask>) {
        self.every_shard_answered(mask);
    }

    /// The issues recorded so far, for a relay to say which children failed it.
    pub(crate) fn lost_children(&self) -> Vec<crate::pb::QueryIssue> {
        let scope = self.request_scope.as_ref();
        scope.map_or_else(Vec::new, |scope| scope.outcome().issues)
    }

    /// The children whose failure ended a call that a relay's parent wanted a whole
    /// answer to.
    pub(crate) fn children_that_failed_a_whole_answer(&self) -> Vec<usize> {
        let scope = self.request_scope.as_ref();
        scope.map_or_else(Vec::new, |scope| scope.failed_a_whole_answer())
    }

    /// Hold this request to the shards it still asks, from here on. A stage
    /// that reads from the shards once the answer's rows are merged calls
    /// this first: a shard that then fails cannot be left out of an answer
    /// that already holds its rows, so its error fails the query.
    pub(crate) fn hold_shards(&self) {
        if let Some(scope) = &self.request_scope {
            scope.hold_shards();
        }
    }

    /// Mark the health of a shard whose failure fails this request, where
    /// the request was not asked whether it may go on without the shard.
    pub(in crate::coordinator) fn shard_failed(&self, shard: usize, error: &Status) {
        if let Some(scope) = &self.request_scope {
            scope.failed(shard, &self.node_addrs[shard], error);
        }
    }

    /// Forget what a dropped run recorded about its own rows, before the
    /// route runs again under the same request.
    pub(crate) fn forget_dropped_run(&self) {
        if let Some(scope) = &self.request_scope {
            scope.forget_dropped_run();
        }
    }

    /// Until when an answer is awaited that only tells how a shard is.
    pub(crate) fn version_check_deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + self.limits.version_check_timeout
    }

    /// Make one call to each of `shards` the request still asks and return
    /// the answers in shard order. Every call is bounded by the shard
    /// timeout. A shard that fails is left out when the request goes on
    /// without it, and fails the query otherwise. `what` names the call in
    /// the error of a shard that does not answer in time.
    pub(in crate::coordinator) async fn ask_shards<T, Fut>(
        &self,
        stage: QueryStage,
        what: &'static str,
        shards: impl IntoIterator<Item = usize>,
        call: impl Fn(usize, crate::link::NodeLink) -> Fut,
    ) -> Result<Vec<(usize, T)>, Status>
    where
        T: Send + 'static,
        Fut: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let answers = self.ask_shards_naming(stage, what, shards, call, |_, error| error);
        answers.await.map_err(|refused| refused.error)
    }

    /// As [`Self::ask_shards`], with each shard's error as `named` gives it: a
    /// relay's parent has to be told which child failed, and what the relay has left.
    pub(crate) async fn ask_shards_naming<T, Fut>(
        &self,
        stage: QueryStage,
        what: &'static str,
        shards: impl IntoIterator<Item = usize>,
        call: impl Fn(usize, crate::link::NodeLink) -> Fut,
        named: impl Fn(usize, Status) -> Status,
    ) -> Result<Vec<(usize, T)>, Refused<T>>
    where
        T: Send + 'static,
        Fut: Future<Output = Result<Response<T>, Status>> + Send + 'static,
    {
        let deadline = self.fanout_deadline();
        let mut tasks = Vec::new();
        for shard in shards {
            if self.shard_lost(shard) {
                continue;
            }
            let asked = self.shard_call(shard, deadline);
            let call = call(shard, self.node_client(&self.node_addrs[shard])?);
            let task = tokio::spawn(async move {
                let started = std::time::Instant::now();
                let answer = asked.answer(what, call).await;
                (started.elapsed(), answer)
            });
            tasks.push((shard, task));
        }
        let mut answers = Vec::with_capacity(tasks.len());
        let mut tasks = tasks.into_iter();
        while let Some((shard, task)) = tasks.next() {
            let (elapsed, answer) = task
                .await
                .map_err(|error| Status::internal(format!("{what} task failed: {error}")))?;
            match answer.map_err(|error| named(shard, error)) {
                Ok(answer) => answers.push((shard, answer)),
                Err(error) if self.lose_shard(shard, stage, &error, elapsed) => {}
                Err(error) => {
                    return Err(Refused {
                        error,
                        answers,
                        waiting: tasks.map(|(_, task)| task).collect(),
                    })
                }
            }
        }
        Ok(answers)
    }
}
