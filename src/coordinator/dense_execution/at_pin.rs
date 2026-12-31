//! The shards' vector backends, asked for while a query pins its versions.
//!
//! A query with a dense leaf plans against what every shard says of its
//! vector backend. That read needs nothing the version reads return, so the
//! two go out together. Each answer names the version it was given at, and
//! only answers given at the pinned versions stand for a read after them.

use super::fleet::ShardRead;
use super::*;

/// One read per shard the request asked.
pub(in crate::coordinator) struct BackendsAtPin(Vec<ShardRead>);

impl BackendsAtPin {
    /// Whether every shard answered here for itself, as it did in `other`.
    pub(in crate::coordinator) fn agree_with(&self, other: &Self) -> bool {
        let same = |(one, other): (&ShardRead, &ShardRead)| {
            let answers = (&one.backend, &other.backend);
            one.shard == other.shard
                && matches!(answers, (Ok((one, None)), Ok((other, None))) if one == other)
        };
        self.0.len() == other.0.len() && self.0.iter().zip(&other.0).all(same)
    }

    /// Whether every shard of `pinned` that answered did so at the version
    /// and address `pinned` holds for it.
    fn stand_for(&self, asked: &[String], pinned: &CoordinatorServiceImpl) -> bool {
        let Some(claims) = pinned.query_read_versions.as_deref() else {
            return false;
        };
        asked == pinned.node_addrs
            && self.0.iter().all(|read| match &read.backend {
                Ok((at, _)) => {
                    pinned.shard_lost(read.shard)
                        || StatsClaim::required(at.read_epoch, &at.read_incarnation)
                            .is_ok_and(|claim| claims.get(read.shard) == Some(&claim))
                }
                // It may have failed for a node that the pin goes on without.
                Err(_) => pinned.left_out(read.shard).is_empty(),
            })
    }
}

impl CoordinatorServiceImpl {
    /// Pin the versions a query reads, and ask every shard's primary for its
    /// vector backend meanwhile when the query's plan needs that.
    pub(in crate::coordinator) async fn pin_for_plan(
        &self,
        dense: bool,
    ) -> Result<(Self, Vec<(String, StatsClaim)>), Status> {
        if !dense || self.has_clustered_vectors() {
            return self.pin_read_versions().await;
        }
        let reading = self.read_backends(false, Some(self.fanout_deadline()));
        let ((mut pinned, reads), backends) = tokio::try_join!(self.pin_read_versions(), reading)?;
        for read in &backends {
            if let Ok((at, _)) = &read.backend {
                // True of the target whichever version it answered at.
                self.keep_leaf_shards(read.shard, at.leaf_shards, at.issues.is_empty());
            }
        }
        let backends = BackendsAtPin(backends);
        if backends.stand_for(&self.node_addrs, &pinned) {
            pinned.backends_at_pin = Some(Arc::new(backends));
        }
        Ok((pinned, reads))
    }

    /// The vector backend of every shard the request still asks, in shard
    /// order: as asked beside the pin, or asked now. With `replicas`, a
    /// replica answers a read made now for a primary that fails on its own;
    /// a pinned query has settled on one copy of each shard.
    pub(super) async fn dense_backends(&self, replicas: bool) -> Result<Vec<ShardRead>, Status> {
        let Some(at_pin) = &self.backends_at_pin else {
            let deadline = Some(self.fanout_deadline());
            return self.read_backends(replicas, deadline).await;
        };
        let asked = |read: &&ShardRead| !self.shard_lost(read.shard);
        Ok(at_pin.0.iter().filter(asked).cloned().collect())
    }
}
