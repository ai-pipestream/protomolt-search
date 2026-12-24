//! Which copy of its shard a delivery on the merged lane comes from.
//!
//! A shard can open more than one copy's stream in one fan-out: its primary
//! (copy 0), a replica raced beside a slow primary, and, when a primary that
//! won that race fails later, a fresh replica stream. Each copy reads into
//! the merged lane under its own tag, `copy * n + shard` for a fan-out of
//! `n` shards. Stopping a copy aborts its reader, but what it had already
//! queued stays in the lane, so the collector counts a delivery only from
//! the copy that answers for its shard or the one racing it, and drops the
//! rest: a stopped copy's leftovers never pass for a later copy's.

use super::*;

/// Per shard: how many replica streams it has opened, and which copy
/// answers for it now (0 is the primary).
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
    /// Number a new copy of `shard`; returns the copy and the tag its
    /// reader delivers under.
    pub(in crate::coordinator) fn new_copy(&mut self, shard: usize) -> (usize, usize) {
        let copies = &mut self.copies[shard];
        copies.opened += 1;
        (copies.opened, copies.opened * self.floor_txs.len() + shard)
    }

    /// From now on `copy` answers for `shard`.
    pub(in crate::coordinator) fn answer_with(&mut self, shard: usize, copy: usize) {
        self.copies[shard].answering = copy;
    }

    /// The shard a delivery's tag names, and what its copy is to it.
    pub(crate) fn copy_of(&self, tag: usize) -> (usize, CopyRole) {
        let n = self.floor_txs.len();
        let (shard, copy) = (tag % n, tag / n);
        let role = if copy == self.copies[shard].answering {
            CopyRole::Answering
        } else if self.races[shard]
            .as_ref()
            .is_some_and(|race| race.copy == copy)
        {
            CopyRole::Racing
        } else {
            CopyRole::Stopped
        };
        (shard, role)
    }
}

#[cfg(test)]
impl StreamFanout {
    /// Race a stand-in replica beside `shard`'s primary, its deliveries the
    /// test's; returns the tag they go under.
    pub(in crate::coordinator) fn race_stand_in(&mut self, shard: usize) -> usize {
        let (copy, tag) = self.new_copy(shard);
        let (requests, _) = mpsc::channel(1);
        let reader = self.readers.spawn(std::future::pending());
        self.races[shard] = Some(super::failover::OpenCopy {
            copy,
            requests,
            lane: None,
            reader,
        });
        tag
    }
}
