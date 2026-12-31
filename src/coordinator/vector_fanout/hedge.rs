//! One shard's attempt across its primary and replica.

use std::future::Future;

use super::*;
use crate::coordinator::shard_asks::FailedCopy;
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
    /// Both of them, where the shard has two: the named one is asked first.
    Both(Leg, crate::link::NodeLink, Option<crate::link::NodeLink>),
    /// One copy alone: the one whose answer an earlier pass could not keep
    /// under a floor of the other. With the other copy's error, when it had
    /// failed.
    Alone(Leg, crate::link::NodeLink, Option<Status>),
}

impl Copies {
    /// The one that is asked first.
    fn first(&self) -> Leg {
        match self {
            Self::Both(leg, ..) | Self::Alone(leg, ..) => *leg,
        }
    }
}

/// Why no copy of a shard answered.
pub(in crate::coordinator) struct ShardFailed {
    pub(in crate::coordinator) error: Status,
    /// Whether the replica is the copy that failed. When both did, `error` is of both.
    pub(in crate::coordinator) by_replica: bool,
}

/// How one copy's attempt ended.
type LegDone = Result<SearchShardDone, Status>;

/// One shard's full query attempt: the first copy's stream, hedged by the
/// second's after `hedge_delay` (first answer wins), failover on an error of
/// the first, all bounded by the shard timeout. An admitted read is pinned
/// to the copy that answered its version read and comes here without a
/// second one.
pub(in crate::coordinator) async fn run_shard_with_hedge(
    shard: u32,
    copies: Copies,
    ctx: ShardQueryCtx,
    hedge_delay: Option<Duration>,
) -> Result<ShardAnswered, ShardFailed> {
    let by_replica = copies.first() == Leg::Replica;
    let deadline = ctx.terms.deadline();
    let admitted = ctx.admission.is_some();
    let ctx = ShardQueryCtx {
        until: (!admitted).then_some(deadline),
        ..ctx
    };
    let failed = Arc::new(FailedCopy::default());
    let (terms, asked) = (ctx.terms.clone(), Arc::clone(&ctx.asked));
    let attempt = async {
        let (first, copy, second) = match copies {
            Copies::Both(first, copy, second) => (first, copy, second),
            Copies::Alone(leg, copy, other_error) => {
                let run = run_shard_stream((shard, leg), copy, ctx);
                return awaited_alone(shard, &failed, (leg, run), other_error).await;
            }
        };
        let first_run = run_shard_stream((shard, first), copy, ctx.clone());
        let Some(second) = second else {
            return Ok(ShardAnswered::by(first, first_run.await?, None));
        };
        let second_run = run_shard_stream((shard, first.other()), second, ctx.clone());
        match hedge_delay {
            Some(delay) => {
                let runs = (first_run, second_run);
                hedged((shard, first), runs, delay, (&ctx, &failed)).await
            }
            // A second copy without a hedge delay: pure failover.
            None => {
                let ended = (first, first_run.await);
                settle(shard, &failed, ended, second_run).await
            }
        }
    };
    let ended = match admitted {
        // An admitted stream bounds its own two waits.
        true => attempt.await,
        false => {
            let late = late(shard, &failed);
            let asked = (shard as usize, &*asked);
            terms.awaited(asked, deadline, attempt, late).await
        }
    };
    ended.map_err(|error| ShardFailed { error, by_replica })
}

/// How a shard's attempt ends when the shard timeout, the one clock its copies have, runs
/// out. A copy still awaited then has timed out beside whatever the other copy `failed`
/// with.
fn late(shard: u32, failed: &Arc<FailedCopy>) -> impl Fn() -> Status + Clone + Send + 'static {
    let failed = Arc::clone(failed);
    move || failed.timed_out(shard, shard_timed_out(shard))
}

/// Race the copy asked first against the other, started after `delay`.
async fn hedged(
    (shard, asked_first): (u32, Leg),
    (first_run, second_run): (impl Future<Output = LegDone>, impl Future<Output = LegDone>),
    delay: Duration,
    (ctx, failed): (&ShardQueryCtx, &FailedCopy),
) -> Result<ShardAnswered, Status> {
    let hedge = asked_first.other();
    tokio::pin!(first_run, second_run);
    tokio::select! {
        // The first copy ended before the hedge window: the second is asked
        // only when the first failed.
        ended = &mut first_run => {
            return settle(shard, failed, (asked_first, ended), second_run).await;
        }
        _ = tokio::time::sleep(delay) => {}
    }
    ctx.hedges.fetch_add(1, AtomicOrdering::Relaxed);
    failed.both_awaited();
    tokio::select! {
        ended = &mut first_run => {
            settle(shard, failed, (asked_first, ended), second_run).await
        }
        ended = &mut second_run => {
            let answered = settle(shard, failed, (hedge, ended), first_run).await?;
            if answered.leg() == hedge {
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
