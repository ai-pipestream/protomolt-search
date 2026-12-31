//! A search that starts over when a copy of a shard fails under it and
//! the shard has another.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use super::request_policy::RequestAsks;
use super::request_scope::other_copies::OtherCopy;
use super::*;
use crate::query_status::{redact_issue, replica_may_answer, StatesOutcome};

impl CoordinatorServiceImpl {
    /// As [`Self::serve_request`], for a search whose calls read one copy of
    /// each shard throughout. When a copy fails and the shard has another, the
    /// whole search runs a second time with that one, in what is left of the
    /// request's time. The first run's rows are dropped, never mixed in. As long as it has
    /// no answer, it goes on with each run that finds another shard's copy dead. A copy
    /// that is too busy starts one more run and no others: each asks every shard again.
    ///
    /// A relay that lost a node below it says how many shards it has left. When its
    /// other copy, asked for all of them, lost one too, the search runs once more and
    /// takes the part of the one that has more. A run that a relay refused has ended
    /// before its scan.
    ///
    /// The answer tells of it. When the last run fails too, the caller gets what
    /// the ones before had: their partial answer, or the first one's error, which
    /// names the last one's too.
    pub(super) async fn serve_search<T, Fut>(
        &self,
        asks: RequestAsks,
        grpc_budget: Option<Duration>,
        body: impl Fn(Self) -> Fut,
    ) -> Result<T, Status>
    where
        T: StatesOutcome,
        Fut: Future<Output = Result<T, Status>>,
    {
        let Some(entered) = self.enter_request(asks, grpc_budget)? else {
            return Box::pin(body(self.clone())).await;
        };
        let until = entered.entered()?.query_deadline();
        let work = Box::pin(body(entered.clone()));
        let mut answer = entered.answer_by(until, work).await;
        // A page is read at the versions its cursor names, and those are of
        // the copies the page before it was read from.
        if asks.has_cursor {
            return answer;
        }
        let mut ended_by = answer.as_ref().err().cloned();
        let mut replicas = entered.replica_addrs.clone();
        let mut run = entered;
        let (mut runs, mut too_busy) = (1, false);
        while let Some((others, next)) = run.with_other_copies(ended_by.as_ref(), &replicas)? {
            // A partial answer in hand has to reach the caller in time.
            let left = until.saturating_duration_since(Instant::now());
            let until = match &answer {
                Ok(_) => until - left / 10,
                Err(_) => until,
            };
            let busy = |error: &Status| error.code() == tonic::Code::ResourceExhausted;
            too_busy |= ended_by.as_ref().is_some_and(busy);
            runs += 1;
            let work = Box::pin(body(next.clone()));
            let ended = next.answer_by(until, work).await;
            ended_by = ended.as_ref().err().cloned();
            // Every shard was heard: the request itself is at fault.
            let refused = |error: &Status| error.code() == tonic::Code::InvalidArgument;
            if ended_by.as_ref().is_some_and(refused) && !next.entered()?.any_lost() {
                return ended;
            }
            answer = self.better_of(answer, ended, &others);
            // A search without an answer goes on as long as each run moves another shard
            // to its other copy: a run ends with the first shard that fails it, and says
            // nothing of the next one.
            let goes_on = answer.is_err() && !too_busy;
            let again = |shard| match others.iter().find(|it| it.shard == shard) {
                Some(moved) => moved.beside_a_part,
                None => goes_on,
            };
            for (shard, replica) in replicas.iter_mut().enumerate() {
                replica.take_if(|_| !again(shard));
            }
            run = next;
        }
        match (answer, ended_by) {
            (Err(first), Some(last)) if runs > 1 => Err(no_run_answered(first, &last, runs)),
            (answer, _) => answer,
        }
    }

    /// This request on the other copies of the shards that failed it, and those
    /// copies. None when no copy failed, when no other is left, or when `error`,
    /// which ended the run, has nothing to do with it. `replicas` has the other copy of
    /// each shard that may be read in another run.
    fn with_other_copies(
        &self,
        error: Option<&Status>,
        replicas: &[Option<String>],
    ) -> Result<Option<(Vec<OtherCopy>, Self)>, Status> {
        let scope = self.entered()?;
        // A run that went on without a shard has a partial answer, or refused a
        // column that perhaps only that shard knows.
        let went_on = match error {
            None => true,
            Some(error) => error.code() == tonic::Code::InvalidArgument,
        };
        let copy_failed = |error| replica_may_answer(error) && !is_stale_stats(error);
        let may_help = went_on || error.is_some_and(copy_failed) || scope.refused_beside_a_part();
        // Rows that a client was shown are not taken back without a word: such
        // a stream ends as its first run did.
        let shown = self
            .query_progress
            .as_ref()
            .is_some_and(|it| it.has_shown());
        if !may_help || shown || Instant::now() >= scope.query_deadline() {
            return Ok(None);
        }
        let Some(others) = scope.to_read_instead(replicas, !went_on) else {
            return Ok(None);
        };
        let mut second = self.clone();
        // The primary's counts would be refused by its replica, and all counts be
        // read anew then, also those of a shard that is away and not needed.
        let moved = others.iter().map(|other| other.shard);
        second.stats_cache = Arc::new(self.stats_cache.without(moved));
        for other in &others {
            second.node_addrs[other.shard] = other.address.clone();
            second.replica_addrs[other.shard] = None;
        }
        second.request_scope = Some(Arc::new(scope.started_over(&others)));
        Ok(Some((others, second)))
    }

    /// The answer of a search that ran twice: the first run's, unless the second
    /// has more shards. An answer in hand is not given up for one as short. What
    /// each lacks says less: a relay that was never heard from counts as one shard
    /// there.
    fn better_of<T: StatesOutcome>(
        &self,
        first: Result<T, Status>,
        second: Result<T, Status>,
        others: &[OtherCopy],
    ) -> Result<T, Status> {
        match (first, second) {
            (Err(first), Err(_)) => Err(first),
            (Ok(mut first), second) => match second {
                Ok(second) if second.shards_complete() > first.shards_complete() => Ok(second),
                _ => {
                    let mut told: Vec<_> = others.iter().map(OtherCopy::issue).collect();
                    if self.document_visibility.is_some() || self.field_permissions.is_some() {
                        told.iter_mut().for_each(redact_issue);
                    }
                    first.issues().extend(told);
                    Ok(first)
                }
            },
            (Err(_), second) => second,
        }
    }

    /// `work`, which runs on this request's scope, or the request's timeout at
    /// `until`.
    pub(super) async fn answer_by<T>(
        &self,
        until: Instant,
        work: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let scope = self.entered()?;
        let _results = scope.until_answered();
        match tokio::time::timeout_at(until, work).await {
            Ok(answer) => answer.map_err(crate::query_status::passed_on),
            Err(_) => Err(Status::deadline_exceeded(format!(
                "the query exceeded its {}ms timeout",
                scope.budget().as_millis()
            ))),
        }
    }
}

/// The `first` run's error, which says too that the search started over, and how the
/// `last` of the `runs` ended.
fn no_run_answered(first: Status, last: &Status, runs: usize) -> Status {
    let again = match runs {
        2 => "on the shard's other copy".to_string(),
        _ => format!("{} times on other copies, the last time", runs - 1),
    };
    let message = format!(
        "{}; the search started over {again}: {}",
        first.message(),
        last.message()
    );
    let details = bytes::Bytes::copy_from_slice(first.details());
    Status::with_details_and_metadata(first.code(), message, details, first.metadata().clone())
}

#[cfg(test)]
mod tests;
