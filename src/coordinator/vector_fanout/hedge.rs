//! One shard's attempt across its primary and replica.

use std::future::Future;

use super::*;
use crate::query_status::{both_failed, replica_may_answer, shard_code};

/// A shard's answer and how its replica came to give it.
pub(in crate::coordinator) struct ShardAnswered {
    pub(in crate::coordinator) done: SearchShardDone,
    pub(in crate::coordinator) by_replica: bool,
    /// The primary's error, when the replica answered because of it. A
    /// replica that merely outran a slow primary leaves this empty.
    pub(in crate::coordinator) primary_error: Option<Status>,
}

impl ShardAnswered {
    fn by(leg: Leg, done: SearchShardDone, primary_error: Option<Status>) -> Self {
        Self {
            done,
            by_replica: leg == Leg::Replica,
            primary_error,
        }
    }
}

/// How one copy's attempt ended.
type LegDone = Result<SearchShardDone, Status>;

/// One shard's full query attempt: primary stream, hedged replica after
/// `hedge_delay` (first answer that can stand wins), failover on primary
/// error, all bounded by the shard timeout. An admitted read is pinned to
/// the copy that answered its version read and comes here without a
/// replica.
pub(in crate::coordinator) async fn run_shard_with_hedge(
    shard: u32,
    primary: crate::link::NodeLink,
    replica: Option<crate::link::NodeLink>,
    ctx: ShardQueryCtx,
    hedge_delay: Option<Duration>,
) -> Result<ShardAnswered, Status> {
    let deadline = ctx.terms.deadline();
    let admitted = ctx.admission.is_some();
    let attempt = async {
        let primary_run = run_shard_stream((shard, Leg::Primary), primary, ctx.clone());
        let Some(replica) = replica else {
            let done = primary_run.await?;
            return Ok(ShardAnswered::by(Leg::Primary, done, None));
        };
        let replica_run = run_shard_stream((shard, Leg::Replica), replica, ctx.clone());
        match hedge_delay {
            Some(delay) => hedged(shard, (primary_run, replica_run), delay, &ctx).await,
            // Replica without a hedge delay: pure failover.
            None => {
                let first = (Leg::Primary, primary_run.await);
                settle(shard, &ctx.raised_by[shard as usize], first, replica_run).await
            }
        }
    };
    if admitted {
        // An admitted stream bounds its own two waits.
        return attempt.await;
    }
    tokio::time::timeout_at(deadline, attempt)
        .await
        .unwrap_or_else(|_| Err(shard_timed_out(shard)))
}

/// Race the primary against a replica started after `delay`.
async fn hedged(
    shard: u32,
    (primary_run, replica_run): (impl Future<Output = LegDone>, impl Future<Output = LegDone>),
    delay: Duration,
    ctx: &ShardQueryCtx,
) -> Result<ShardAnswered, Status> {
    let raised_by = &ctx.raised_by[shard as usize];
    tokio::pin!(primary_run, replica_run);
    tokio::select! {
        // The primary ended before the hedge window: the replica is asked
        // only when the primary's outcome cannot stand.
        first = &mut primary_run => {
            return settle(shard, raised_by, (Leg::Primary, first), replica_run).await;
        }
        _ = tokio::time::sleep(delay) => {}
    }
    ctx.hedges.fetch_add(1, AtomicOrdering::Relaxed);
    tokio::select! {
        first = &mut primary_run => {
            settle(shard, raised_by, (Leg::Primary, first), replica_run).await
        }
        first = &mut replica_run => {
            let answered = settle(shard, raised_by, (Leg::Replica, first), primary_run).await?;
            if answered.by_replica {
                ctx.hedge_wins.fetch_add(1, AtomicOrdering::Relaxed);
            }
            Ok(answered)
        }
    }
}

/// Whether one copy's answer can stand for its shard. A relay's partial
/// answer lacks the rows of a child. When the shard's other copy raised the
/// shared floor, the rows that floor rests on may be among them, and the
/// other shards have already pruned against it. A complete answer holds
/// those rows: both copies hold the same ones.
fn stands(done: &SearchShardDone, other_raised: bool) -> bool {
    done.status == crate::pb::QueryStatus::Success as i32 || !other_raised
}

/// Decide a shard from `first`, how the copy `leg` ended, and `other`, the
/// attempt of its second copy. The second copy is awaited only when the
/// first outcome cannot stand for the shard: it failed, unless as a
/// primary that refused the request, or it is a partial answer the other
/// copy's floor rules out. The shard timeout the two copies share bounds
/// the whole attempt from outside, so a primary that ran it out left its
/// replica none.
async fn settle(
    shard: u32,
    raised_by: &RaisedBy,
    (leg, first): (Leg, LegDone),
    other: impl Future<Output = LegDone>,
) -> Result<ShardAnswered, Status> {
    let first_error = match first {
        Ok(done) if stands(&done, raised_by.by(leg.other())) => {
            return Ok(ShardAnswered::by(leg, done, None));
        }
        Err(error) if leg == Leg::Primary && !replica_may_answer(&error) => return Err(error),
        first => first.err(),
    };
    match (first_error, other.await) {
        (first_error, Ok(done)) if stands(&done, raised_by.by(leg)) => {
            let primary_error = first_error.filter(|_| leg == Leg::Primary);
            Ok(ShardAnswered::by(leg.other(), done, primary_error))
        }
        (Some(first_error), Err(second_error)) => {
            let (primary, replica) = match leg {
                Leg::Primary => (&first_error, &second_error),
                Leg::Replica => (&second_error, &first_error),
            };
            Err(both_failed(shard, primary, replica))
        }
        (first_error, second) => {
            let failure = first_error.as_ref().or(second.as_ref().err());
            Err(floor_unbacked(shard, failure))
        }
    }
}

/// The error of a shard left with one copy's partial answer after the
/// other shards pruned against a floor of its other copy: the shard is
/// lost as a whole, under the code of the failure that left it so.
fn floor_unbacked(shard: u32, failure: Option<&Status>) -> Status {
    let code = failure.map_or(tonic::Code::Unavailable, shard_code);
    let cause = failure.map_or(String::new(), |failure| format!(": {}", failure.message()));
    Status::new(
        code,
        format!(
            "shard {shard}: one copy answered in part after the other shards pruned against              a floor of its other copy{cause}"
        ),
    )
}

#[cfg(test)]
#[path = "hedge_tests.rs"]
mod tests;
