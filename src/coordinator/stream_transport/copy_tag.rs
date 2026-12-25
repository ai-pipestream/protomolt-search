//! Which copy of which shard a delivery on the merged lane comes from.
//!
//! A shard can open more than one copy's stream in one fan-out: its primary
//! (copy 0; the replica, for a shard scanned on its replica since the seed
//! pass of a `SEEDED_CAP` search), a replica raced beside a slow primary,
//! and, when a primary that won that race fails later, a fresh replica
//! stream. Each copy reads into the merged lane under its own [`CopyTag`],
//! never a bare index. Stopping a copy aborts its reader, but what it had
//! already queued stays in the lane. Only the fan-out reads a tag: it drops
//! what a stopped or replaced copy had queued, so a leftover never passes for
//! a later copy's, and hands consumers an [`Inbound`] that names the shard
//! itself, so a tag cannot be used where a shard index is meant.

use super::*;

/// The copy a delivery comes from: its shard, and which of the shard's
/// copies it is (0 is the first one opened; later ones count up).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CopyTag {
    shard: usize,
    copy: usize,
}

impl CopyTag {
    /// The copy `shard`'s stream opens on: its primary, unless the shard is
    /// scanned on its replica.
    pub(crate) const fn first(shard: usize) -> Self {
        Self { shard, copy: 0 }
    }

    /// The copy opened after the first: the replica of a shard whose
    /// primary was opened first.
    #[cfg(test)]
    pub(crate) const fn replica(shard: usize) -> Self {
        Self { shard, copy: 1 }
    }

    /// The shard this copy holds.
    pub(super) fn shard(self) -> usize {
        self.shard
    }
}

/// One delivery as a copy's reader sends it to the merged lane.
pub(crate) type CopyDelivery = (CopyTag, Result<Option<StreamSearchResponse>, Status>);

/// Per shard: how many streams it has opened after the first, and
/// which copy answers for it now (0 is the first).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ShardCopies {
    opened: usize,
    answering: usize,
}

/// What a delivery's copy is to its shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopyRole {
    /// The copy that answers for the shard.
    Answering,
    /// The replica racing the answering primary.
    Racing,
    /// A copy stopped or replaced: nothing it says counts.
    Stopped,
}

impl StreamFanout {
    /// Number a new copy of `shard`: the tag its reader delivers under.
    pub(in crate::coordinator) fn new_copy(&mut self, shard: usize) -> CopyTag {
        let copies = &mut self.copies[shard];
        copies.opened += 1;
        CopyTag {
            shard,
            copy: copies.opened,
        }
    }

    /// From now on the copy `tag` names answers for its shard.
    pub(in crate::coordinator) fn answer_with(&mut self, tag: CopyTag) {
        self.copies[tag.shard].answering = tag.copy;
    }

    /// A stand-in for a failover that opens no stream: the next replica
    /// copy of `shard` answers for it.
    #[cfg(test)]
    pub(in crate::coordinator) fn answer_with_replica(&mut self, shard: usize) -> CopyTag {
        let tag = self.new_copy(shard);
        self.answer_with(tag);
        tag
    }

    /// What `tag`'s copy is to its shard.
    fn role_of(&self, tag: CopyTag) -> CopyRole {
        if tag.copy == self.copies[tag.shard].answering {
            CopyRole::Answering
        } else if self.races[tag.shard]
            .as_ref()
            .is_some_and(|race| race.tag == tag)
        {
            CopyRole::Racing
        } else {
            CopyRole::Stopped
        }
    }

    /// The delivery as its shard's, with what its copy is to the shard,
    /// unless it comes from a copy that was stopped or replaced.
    pub(super) fn admit(&self, (tag, item): CopyDelivery) -> Option<(CopyRole, Inbound)> {
        match self.role_of(tag) {
            CopyRole::Stopped => None,
            role => Some((role, Inbound::of(tag.shard, item))),
        }
    }
}

#[cfg(test)]
impl StreamFanout {
    /// Race a stand-in replica beside `shard`'s primary, its deliveries the
    /// test's; returns the tag they go under and what the stand-in is asked.
    pub(in crate::coordinator) fn race_stand_in(
        &mut self,
        shard: usize,
    ) -> (CopyTag, mpsc::Receiver<StreamSearchRequest>) {
        let tag = self.new_copy(shard);
        let (requests, asked) = mpsc::channel(8);
        let reader = self.readers.spawn(std::future::pending());
        self.races[shard] = Some(super::failover::OpenCopy {
            tag,
            requests,
            lane: None,
            reader,
        });
        (tag, asked)
    }
}
