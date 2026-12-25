//! A vector scan that runs while its shards are asked what they hold.
//!
//! A search is answered only when every shard serves the same provider state,
//! so each search asks for it. Waiting for that before the scan starts costs a
//! whole round trip to the farthest shard. The scan needs none of it: once the
//! coordinator has heard from every shard, the two go out together, and the
//! scan's answer counts only when the shards' answers allow it.

use std::future::Future;
use std::pin::pin;

use super::fleet::ShardRead;
use super::*;

impl CoordinatorServiceImpl {
    /// Run `scan` over the shards, and return what it found with the rows
    /// the fleet holds. `scan` runs beside the read of the shards' vector
    /// backends when the coordinator knows them all, and after it otherwise.
    /// It runs again when a shard's primary did not answer that read: what the
    /// read says of such a shard decides who is asked.
    pub(in crate::coordinator) async fn scan_checked<T, S>(
        &self,
        scan: impl Fn() -> S,
    ) -> Result<(T, u64), Status>
    where
        S: Future<Output = Result<T, Status>>,
    {
        if !self.knows_every_shard() {
            let rows = self.search_vector_identity().await?.rows;
            return Ok((scan().await?, rows));
        }
        let mut early = Box::pin(scan());
        let mut found = None;
        let reads = {
            let mut reads = pin!(self.read_backends(true));
            tokio::select! {
                // The scan is polled first, so it is under way at once.
                biased;
                answer = &mut early => {
                    found = Some(answer);
                    reads.await?
                }
                reads = &mut reads => reads?,
            }
        };
        if reads.iter().all(ShardRead::by_primary) {
            let rows = self.agreed_identity(reads, true)?.rows;
            let answer = match found {
                Some(answer) => answer,
                None => early.await,
            };
            return Ok((answer?, rows));
        }
        drop(early);
        self.forget_dropped_run();
        let rows = self.agreed_identity(reads, true)?.rows;
        Ok((scan().await?, rows))
    }

    /// Whether every shard has said before what it holds, and no failure
    /// stands against one. The shares of the common floor come from what the
    /// shards said, and a scan beside a shard that is known to fail would
    /// only run twice.
    fn knows_every_shard(&self) -> bool {
        let healthy = |addr: &String| self.health.standing(addr).is_none();
        if self.any_shard_lost() || !self.node_addrs.iter().all(healthy) {
            return false;
        }
        let rows = self.shard_vector_rows.lock();
        let rows = rows.expect("shard vector row cache poisoned");
        self.node_addrs.iter().all(|addr| rows.contains_key(addr))
    }
}
