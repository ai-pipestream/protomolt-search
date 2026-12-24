//! Which copy of which shard a delivery on the merged lane comes from.
//!
//! A shard's primary and, after a failover, its replica read into the same
//! merged lane. Each delivery carries a [`CopyTag`], never a bare index:
//! only the fan-out reads it, drops what a copy that no longer answers for
//! its shard had queued, and hands consumers an [`Inbound`] that names the
//! shard itself. So a tag cannot be used where a shard index is meant.

use super::*;

/// The copy a delivery comes from: its shard, and whether it is the
/// shard's replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CopyTag {
    shard: usize,
    replica: bool,
}

impl CopyTag {
    /// `shard`'s primary.
    pub(crate) const fn primary(shard: usize) -> Self {
        Self {
            shard,
            replica: false,
        }
    }

    /// `shard`'s replica.
    pub(crate) const fn replica(shard: usize) -> Self {
        Self {
            shard,
            replica: true,
        }
    }

    /// The shard this copy holds.
    pub(super) fn shard(self) -> usize {
        self.shard
    }
}

/// One delivery as a copy's reader sends it to the merged lane.
pub(crate) type CopyDelivery = (CopyTag, Result<Option<StreamSearchResponse>, Status>);

impl StreamFanout {
    /// From now on `shard`'s replica answers for it: what its primary had
    /// queued no longer counts.
    pub(in crate::coordinator) fn answer_with_replica(&mut self, shard: usize) {
        self.by_replica[shard] = true;
    }

    /// The delivery as its shard's, when it comes from the copy that
    /// answers for that shard.
    pub(super) fn admit(&self, (tag, item): CopyDelivery) -> Option<Inbound> {
        (tag.replica == self.by_replica[tag.shard]).then(|| Inbound::of(tag.shard, item))
    }
}
