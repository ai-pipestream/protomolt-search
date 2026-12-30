//! A search that starts over, once, when a copy of a shard fails under it and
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
    /// request's time. The first run's rows are dropped, never mixed in.
    ///
    /// The answer tells of it. When the second run fails too, the caller gets
    /// what the first one had: its partial answer, or its error.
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
        let first = entered.answer_by(until, work).await;
        // A page is read at the versions its cursor names, and those are of
        // the copies the page before it was read from.
        if asks.has_cursor {
            return first;
        }
        let Some((others, second)) = entered.with_other_copies(first.as_ref().err())? else {
            return first;
        };
        // A partial answer in hand has to reach the caller in time.
        let left = until.saturating_duration_since(Instant::now());
        let until = match &first {
            Ok(_) => until - left / 10,
            Err(_) => until,
        };
        let work = Box::pin(body(second.clone()));
        let answer = second.answer_by(until, work).await;
        match answer {
            // Every shard was heard: the request itself is at fault.
            Err(refused)
                if refused.code() == tonic::Code::InvalidArgument
                    && !second.entered()?.any_lost() =>
            {
                Err(refused)
            }
            answer => self.better_of(first, answer, &others),
        }
    }

    /// This request on the other copies of the shards that failed it, and those
    /// copies. None when no copy failed, when no other is left, or when `error`,
    /// which ended the first run, has nothing to do with it.
    fn with_other_copies(
        &self,
        error: Option<&Status>,
    ) -> Result<Option<(Vec<OtherCopy>, Self)>, Status> {
        let scope = self.entered()?;
        // A run that went on without a shard has a partial answer, or refused a
        // column that perhaps only that shard knows.
        let went_on = match error {
            None => true,
            Some(error) => error.code() == tonic::Code::InvalidArgument,
        };
        let copy_failed = |error| replica_may_answer(error) && !is_stale_stats(error);
        let may_help = went_on || error.is_some_and(copy_failed);
        // Rows that a client was shown are not taken back without a word: such
        // a stream ends as its first run did.
        let shown = self
            .query_progress
            .as_ref()
            .is_some_and(|it| it.has_shown());
        if !may_help || shown || Instant::now() >= scope.query_deadline() {
            return Ok(None);
        }
        let others = scope.other_copies(&self.replica_addrs);
        if !scope.gains_from(&others, !went_on) {
            return Ok(None);
        }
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

    /// The answer of a search that ran twice: the second run's, unless it
    /// failed or has fewer shards than the first. What each lacks says less: a
    /// relay that was never heard from counts as one shard there.
    fn better_of<T: StatesOutcome>(
        &self,
        first: Result<T, Status>,
        second: Result<T, Status>,
        others: &[OtherCopy],
    ) -> Result<T, Status> {
        match (first, second) {
            (Err(first), Err(second)) => Err(both_runs_failed(first, &second)),
            (Ok(mut first), second) => match second {
                Ok(second) if second.shards_complete() >= first.shards_complete() => Ok(second),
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

/// The first run's error, which says too that the search started over.
fn both_runs_failed(first: Status, second: &Status) -> Status {
    let message = format!(
        "{}; the search started over on the shard's other copy: {}",
        first.message(),
        second.message()
    );
    let details = bytes::Bytes::copy_from_slice(first.details());
    Status::with_details_and_metadata(first.code(), message, details, first.metadata().clone())
}

#[cfg(test)]
mod tests;
