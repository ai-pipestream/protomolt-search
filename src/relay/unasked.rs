//! The version check of children that a filter rules out.

use std::sync::Arc;
use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::pb::{TermStatsRequest, TermStatsResponse};
use crate::placement::ShardMask;
use crate::query_status::{may_degrade, shard_reason};
use crate::stats_identity::{stale_stats_epoch_status, StatsClaim};

use super::fanout::Opened;
use super::RelayService;

impl RelayService {
    /// Refuse the parent's claim when a child that `mask` rules out answers
    /// that it changed since: it gives no legs, but its share is in the
    /// statistics of every score. The counts of one that cannot be reached, or
    /// says nothing within the version check timeout, stay in use, so the
    /// parent does not lose this relay over a child whose rows it does not
    /// want. A later answer with another version forgets the parent's claim.
    ///
    /// `patience` is how long the parent waits for this relay, if it said so. A
    /// child it does not want is given at most half of that.
    pub(super) async fn check_unasked_children(
        &self,
        opened: &Opened,
        mask: Option<&ShardMask>,
        timeout: Option<Duration>,
        patience: Option<Duration>,
    ) -> Result<(), Status> {
        let spared = patience.into_iter().chain(timeout).min();
        let spared = spared.map(|patience| patience / 2);
        let deadline = opened.frozen.fanout_deadline();
        let mut reads = tokio::task::JoinSet::new();
        for (shard, (addr, claim)) in opened.children.iter().zip(&opened.claims).enumerate() {
            let ruled_out = mask.is_some_and(|mask| mask.skipped[shard]);
            if !ruled_out || opened.left_out[shard] || *claim == StatsClaim::default() {
                continue;
            }
            let mut link = opened.frozen.node_client(addr)?;
            let mut version = Request::new(TermStatsRequest {
                version_only: true,
                ..Default::default()
            });
            if let Some(timeout) = timeout {
                version.set_timeout(timeout);
            }
            let read = async move {
                let read = tokio::time::timeout_at(deadline, link.term_stats(version)).await;
                let late = |_| Status::deadline_exceeded("version read exceeded the shard timeout");
                claim_of(read.map_err(late)?)
            };
            let (relay, child, claim) = (Arc::clone(&self.inner), addr.clone(), *claim);
            let heard = move |now: Result<StatsClaim, Status>| {
                if now.is_ok_and(|now| now != claim) {
                    let mut tokens = relay.tokens.lock().expect("relay token registry poisoned");
                    tokens.outdated(&child, claim);
                }
            };
            let read = opened.frozen.version_in_time(addr, spared, read, heard);
            reads.spawn(async move { (shard, read.await) });
        }
        while let Some(read) = reads.join_next().await {
            let (shard, now) = read
                .map_err(|error| Status::internal(format!("relay version read task: {error}")))?;
            match now {
                None => {}
                Some(Ok(now)) if now == opened.claims[shard] => {}
                Some(Ok(_)) => {
                    return Err(stale_stats_epoch_status(format!(
                        "relay: child {shard}, which the filter rules out, changed since its \
                         statistics were read; refetch TermStats"
                    )))
                }
                Some(Err(error)) if may_degrade(shard_reason(&error)) => {}
                Some(Err(error)) => return Err(error),
            }
        }
        Ok(())
    }
}

fn claim_of(read: Result<Response<TermStatsResponse>, Status>) -> Result<StatsClaim, Status> {
    let stats = read?.into_inner();
    StatsClaim::required(stats.stats_epoch, &stats.stats_incarnation)
}
