//! One unary call to every shard a request still asks.

use std::future::Future;

use super::*;
use crate::pb::QueryStage;

/// One shard, and the request in whose health record it is marked when a
/// call to it fails.
pub(in crate::coordinator) struct ShardMark {
    shard: usize,
    scope: Option<Arc<super::request_scope::RequestScope>>,
}

impl ShardMark {
    /// Pass `answer` on, marking the shard when it is a failure.
    pub(in crate::coordinator) fn noted<T>(&self, answer: Result<T, Status>) -> Result<T, Status> {
        if let (Err(error), Some(scope)) = (&answer, &self.scope) {
            scope.failed(self.shard, error);
        }
        answer
    }
}

/// One unary call to one shard: until when its answer is awaited, and the
/// mark of a shard that is slow or away.
pub(in crate::coordinator) struct ShardCall {
    mark: ShardMark,
    deadline: tokio::time::Instant,
}

impl ShardCall {
    /// Until when the shard's answer is awaited.
    pub(in crate::coordinator) fn deadline(&self) -> tokio::time::Instant {
        self.deadline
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
        let answer = match tokio::time::timeout_at(self.deadline, call).await {
            Ok(answer) => answer.map(Response::into_inner),
            Err(_) => Err(Status::deadline_exceeded(format!(
                "{what} exceeded the shard timeout"
            ))),
        };
        self.mark.noted(answer)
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
        }
    }

    /// The health mark of `shard`, for a call that runs on a clock of its
    /// own.
    pub(in crate::coordinator) fn shard_mark(&self, shard: usize) -> ShardMark {
        ShardMark {
            shard,
            scope: self.request_scope.clone(),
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
            scope.failed(shard, error);
        }
    }

    /// Forget what a dropped run recorded about its own rows, before the
    /// route runs again under the same request.
    pub(crate) fn forget_dropped_run(&self) {
        if let Some(scope) = &self.request_scope {
            scope.forget_dropped_run();
        }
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
        for (shard, task) in tasks {
            let (elapsed, answer) = task
                .await
                .map_err(|error| Status::internal(format!("{what} task failed: {error}")))?;
            match answer {
                Ok(answer) => answers.push((shard, answer)),
                Err(error) if self.lose_shard(shard, stage, &error, elapsed) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(answers)
    }
}
