//! One shard's attempt across its primary and replica.

use std::future::Future;

use tokio::time::Instant;

use super::*;
use crate::coordinator::shard_asks::{by_deadline, FailedCopy};
use crate::query_status::{both_failed, replica_may_answer};

/// A shard's answer and the copy that gave it.
pub(in crate::coordinator) struct ShardAnswered {
    pub(in crate::coordinator) done: SearchShardDone,
    pub(in crate::coordinator) by_replica: bool,
    /// The error of the copy that did not answer, when it failed in this
    /// pass or in the pass that tied the shard to the copy that answered. A
    /// copy that was merely outrun, or a shard with one copy, leaves this
    /// empty.
    pub(in crate::coordinator) other_error: Option<Status>,
}

impl ShardAnswered {
    fn by(leg: Leg, done: SearchShardDone, other_error: Option<Status>) -> Self {
        Self {
            done,
            by_replica: leg == Leg::Replica,
            other_error,
        }
    }

    /// The copy that answered.
    pub(super) fn leg(&self) -> Leg {
        if self.by_replica {
            Leg::Replica
        } else {
            Leg::Primary
        }
    }

    /// The primary's error, when the replica answered because of it.
    pub(super) fn primary_error(&self) -> Option<&Status> {
        self.other_error.as_ref().filter(|_| self.by_replica)
    }
}

/// The copies of a shard one pass asks.
pub(in crate::coordinator) enum Copies {
    /// The primary, and its replica when it has one.
    Both(crate::link::NodeLink, Option<crate::link::NodeLink>),
    /// One copy alone: the one whose answer an earlier pass could not keep
    /// under a floor of the other. With the other copy's error, when it had
    /// failed.
    Alone(Leg, crate::link::NodeLink, Option<Status>),
}

/// How one copy's attempt ended.
type LegDone = Result<SearchShardDone, Status>;

/// One shard's full query attempt: primary stream, hedged replica after
/// `hedge_delay` (first answer wins), failover on primary error, all
/// bounded by the shard timeout. An admitted read is pinned to the copy
/// that answered its version read and comes here without a replica.
pub(in crate::coordinator) async fn run_shard_with_hedge(
    shard: u32,
    copies: Copies,
    ctx: ShardQueryCtx,
    hedge_delay: Option<Duration>,
) -> Result<ShardAnswered, Status> {
    let deadline = ctx.terms.deadline();
    let admitted = ctx.admission.is_some();
    let failed = FailedCopy::default();
    let attempt = async {
        let (primary, replica) = match copies {
            Copies::Both(primary, replica) => (primary, replica),
            Copies::Alone(leg, copy, other_error) => {
                let run = run_shard_stream((shard, leg), copy, ctx);
                return awaited_alone(shard, &failed, (leg, run), other_error).await;
            }
        };
        let primary_run = run_shard_stream((shard, Leg::Primary), primary, ctx.clone());
        let Some(replica) = replica else {
            let done = primary_run.await?;
            return Ok(ShardAnswered::by(Leg::Primary, done, None));
        };
        let replica_run = run_shard_stream((shard, Leg::Replica), replica, ctx.clone());
        match hedge_delay {
            Some(delay) => hedged(shard, (primary_run, replica_run), delay, (&ctx, &failed)).await,
            // Replica without a hedge delay: pure failover.
            None => {
                let first = (Leg::Primary, primary_run.await);
                settle(shard, &failed, first, replica_run).await
            }
        }
    };
    if admitted {
        // An admitted stream bounds its own two waits.
        return attempt.await;
    }
    until(deadline, shard, &failed, attempt).await
}

/// `attempt` at a shard's copies until the shard timeout, the one clock the
/// copies have. A copy still awaited when it runs out has timed out beside
/// whatever the other copy `failed` with.
async fn until(
    deadline: Instant,
    shard: u32,
    failed: &FailedCopy,
    attempt: impl Future<Output = Result<ShardAnswered, Status>>,
) -> Result<ShardAnswered, Status> {
    let late = || failed.timed_out(shard, shard_timed_out(shard));
    by_deadline(deadline, attempt, late).await
}

/// Race the primary against a replica started after `delay`.
async fn hedged(
    shard: u32,
    (primary_run, replica_run): (impl Future<Output = LegDone>, impl Future<Output = LegDone>),
    delay: Duration,
    (ctx, failed): (&ShardQueryCtx, &FailedCopy),
) -> Result<ShardAnswered, Status> {
    tokio::pin!(primary_run, replica_run);
    tokio::select! {
        // The primary ended before the hedge window: the replica is asked
        // only when the primary failed.
        first = &mut primary_run => {
            return settle(shard, failed, (Leg::Primary, first), replica_run).await;
        }
        _ = tokio::time::sleep(delay) => {}
    }
    ctx.hedges.fetch_add(1, AtomicOrdering::Relaxed);
    tokio::select! {
        first = &mut primary_run => {
            settle(shard, failed, (Leg::Primary, first), replica_run).await
        }
        first = &mut replica_run => {
            let answered = settle(shard, failed, (Leg::Replica, first), primary_run).await?;
            if answered.by_replica {
                ctx.hedge_wins.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Ok(answered)
        }
    }
}

/// Decide a shard from `first`, how the copy `leg` ended, and `other`, the
/// attempt of its second copy. An answer of the first copy is the shard's.
/// The second copy is awaited only when the first failed, and not for a
/// primary that refused the request.
async fn settle(
    shard: u32,
    failed: &FailedCopy,
    (leg, first): (Leg, LegDone),
    other: impl Future<Output = LegDone>,
) -> Result<ShardAnswered, Status> {
    let first_error = match first {
        Ok(done) => return Ok(ShardAnswered::by(leg, done, None)),
        Err(error) if leg == Leg::Primary && !replica_may_answer(&error) => return Err(error),
        Err(error) => error,
    };
    awaited_alone(shard, failed, (leg.other(), other), Some(first_error)).await
}

/// Await `run`, the attempt of the copy `leg`, where that copy is the only
/// one left to answer for its shard. What the other copy failed with is
/// noted for the shard's clock first, so that a copy still silent when the
/// shard timeout runs out does not replace that error with its timeout.
async fn awaited_alone(
    shard: u32,
    failed: &FailedCopy,
    (leg, run): (Leg, impl Future<Output = LegDone>),
    other_error: Option<Status>,
) -> Result<ShardAnswered, Status> {
    match (leg, &other_error) {
        (_, None) => {}
        (Leg::Replica, Some(primary)) => failed.primary(primary),
        (Leg::Primary, Some(replica)) => failed.replica(replica),
    }
    alone(shard, (leg, run.await), other_error)
}

/// Decide a shard from how its copy `leg` ended, where that copy is the
/// only one left to answer: the other was not asked, or failed with
/// `other_error`. Two failures are weighed together.
fn alone(
    shard: u32,
    (leg, ended): (Leg, LegDone),
    other_error: Option<Status>,
) -> Result<ShardAnswered, Status> {
    let error = match ended {
        Ok(done) => return Ok(ShardAnswered::by(leg, done, other_error)),
        Err(error) => error,
    };
    Err(match (&other_error, leg) {
        (None, _) => error,
        (Some(replica), Leg::Primary) => both_failed(shard, &error, replica),
        (Some(primary), Leg::Replica) => both_failed(shard, primary, &error),
    })
}

#[cfg(test)]
#[path = "hedge_tests.rs"]
mod tests;
