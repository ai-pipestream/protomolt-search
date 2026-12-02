//! One shard's attempt across its primary and replica.

use super::*;
use crate::query_status::{both_failed, replica_may_answer};

/// A shard's answer and how its replica came to give it.
pub(in crate::coordinator) struct ShardAnswered {
    pub(in crate::coordinator) done: SearchShardDone,
    pub(in crate::coordinator) by_replica: bool,
    /// The primary's error, when the replica answered because of it. A
    /// replica that merely outran a slow primary leaves this empty.
    pub(in crate::coordinator) primary_error: Option<Status>,
}

impl ShardAnswered {
    fn by_primary(done: SearchShardDone) -> Self {
        Self {
            done,
            by_replica: false,
            primary_error: None,
        }
    }
}

/// One shard's full query attempt: primary stream, hedged replica after
/// `hedge_delay` (first success wins), failover on primary error, all
/// bounded by the shard timeout. An admitted read is pinned to the copy
/// that answered its version read and comes here without a replica.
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
        match (replica, hedge_delay) {
            (Some(replica), Some(delay)) => hedged(shard, (primary, replica), delay, &ctx).await,
            // Replica without a hedge delay: pure failover.
            (Some(replica), None) => match run_shard_stream(shard, primary, ctx.clone()).await {
                Ok(done) => Ok(ShardAnswered::by_primary(done)),
                Err(error) => fail_over(shard, replica, &ctx, error).await,
            },
            (None, _) => run_shard_stream(shard, primary, ctx.clone())
                .await
                .map(ShardAnswered::by_primary),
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
    (primary, replica): (crate::link::NodeLink, crate::link::NodeLink),
    delay: Duration,
    ctx: &ShardQueryCtx,
) -> Result<ShardAnswered, Status> {
    let primary_run = run_shard_stream(shard, primary, ctx.clone());
    tokio::pin!(primary_run);
    tokio::select! {
        result = &mut primary_run => return match result {
            Ok(done) => Ok(ShardAnswered::by_primary(done)),
            // The primary failed before the hedge window: go straight to
            // the replica.
            Err(error) => fail_over(shard, replica, ctx, error).await,
        },
        _ = tokio::time::sleep(delay) => {}
    }
    ctx.hedges.fetch_add(1, AtomicOrdering::Relaxed);
    let replica_run = run_shard_stream(shard, replica, ctx.clone());
    tokio::pin!(replica_run);
    tokio::select! {
        result = &mut primary_run => match result {
            Ok(done) => Ok(ShardAnswered::by_primary(done)),
            Err(primary_error) if !replica_may_answer(&primary_error) => Err(primary_error),
            Err(primary_error) => match replica_run.await {
                Ok(done) => Ok(ShardAnswered {
                    done,
                    by_replica: true,
                    primary_error: Some(primary_error),
                }),
                Err(replica_error) => Err(both_failed(shard, &primary_error, &replica_error)),
            },
        },
        result = &mut replica_run => match result {
            Ok(done) => {
                ctx.hedge_wins.fetch_add(1, AtomicOrdering::Relaxed);
                Ok(ShardAnswered {
                    done,
                    by_replica: true,
                    primary_error: None,
                })
            }
            Err(replica_error) => match primary_run.await {
                Ok(done) => Ok(ShardAnswered::by_primary(done)),
                Err(primary_error) => Err(both_failed(shard, &primary_error, &replica_error)),
            },
        },
    }
}

/// Ask the replica of a shard whose primary failed, unless the primary
/// refused the request. The shard timeout the two copies share bounds the
/// whole attempt from outside, so a primary that ran it out left its
/// replica none.
async fn fail_over(
    shard: u32,
    replica: crate::link::NodeLink,
    ctx: &ShardQueryCtx,
    primary_error: Status,
) -> Result<ShardAnswered, Status> {
    if !replica_may_answer(&primary_error) {
        return Err(primary_error);
    }
    match run_shard_stream(shard, replica, ctx.clone()).await {
        Ok(done) => Ok(ShardAnswered {
            done,
            by_replica: true,
            primary_error: Some(primary_error),
        }),
        Err(replica_error) => Err(both_failed(shard, &primary_error, &replica_error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pair_of_failures_degrades_only_when_both_may() {
        let away = Status::unavailable("away");
        let slow = Status::deadline_exceeded("slow");
        let refused = Status::permission_denied("no");
        let broken = Status::data_loss("bad page");
        let busy = Status::resource_exhausted("busy");
        assert_eq!(
            both_failed(1, &away, &busy).code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            both_failed(1, &busy, &busy).code(),
            tonic::Code::ResourceExhausted
        );
        for (primary, replica) in [(&away, &slow), (&slow, &away), (&slow, &slow)] {
            assert_eq!(
                both_failed(1, primary, replica).code(),
                tonic::Code::DeadlineExceeded
            );
        }
        assert_eq!(
            both_failed(1, &away, &refused).code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(both_failed(1, &broken, &away).code(), tonic::Code::DataLoss);
        assert_eq!(
            both_failed(1, &broken, &refused).code(),
            tonic::Code::DataLoss
        );
        let message = both_failed(4, &away, &slow).message().to_string();
        assert!(
            message.starts_with("shard 4: primary failed ("),
            "{message}"
        );
    }
}
