//! The shards of a topology as a routed write names them.

use super::*;
use crate::pb::ShardIdentity;

impl CoordinatorServiceImpl {
    /// State the first id of each shard, parallel to `node_addrs`. Routed
    /// writes need it for every shard. Stated before
    /// [`Self::with_hot_topology`], which takes it into the first generation.
    pub fn with_slot_offsets(mut self, slot_offsets: Vec<Option<u64>>) -> Result<Self, String> {
        if self.live_topology.is_some() {
            return Err(
                "the topology is live; its shards' first ids are stated before it is, or in the \
                 next generation"
                    .to_string(),
            );
        }
        if slot_offsets.len() != self.node_addrs.len() {
            return Err(format!(
                "topology has {} shard addresses but {} first ids",
                self.node_addrs.len(),
                slot_offsets.len()
            ));
        }
        self.slot_offsets = slot_offsets;
        Ok(self)
    }

    /// The name of shard `shard`, when the map states its first id.
    pub(super) fn shard_name(&self, shard: usize) -> Option<ShardIdentity> {
        let slot_offset = self.slot_offsets.get(shard).copied().flatten()?;
        Some(ShardIdentity {
            collection: self.collection.clone(),
            slot_offset,
        })
    }

    /// Every shard of this topology by the name its node must have. A write
    /// that cannot name its shards is refused: what a node says it is at the
    /// time cannot stand in for the map, since a wrong node says so too.
    pub(super) fn shards_to_write(&self) -> Result<Vec<ShardIdentity>, Status> {
        let name = |(shard, addr): (usize, &String)| {
            self.shard_name(shard).ok_or_else(|| {
                Status::failed_precondition(format!(
                    "the topology does not state the first id of shard {shard} ({addr}), so a \
                     write could reach another shard there unnoticed; give its shard map entry \
                     the node's slot_offset"
                ))
            })
        };
        self.node_addrs.iter().enumerate().map(name).collect()
    }
}

/// `error` of the call that sent shard `shard` a part of a write, with the
/// shard and its address in front.
pub(super) fn write_failed(shard: usize, addr: &str, error: Status) -> Status {
    Status::with_details_and_metadata(
        error.code(),
        format!("shard {shard} ({addr}): {}", error.message()),
        bytes::Bytes::copy_from_slice(error.details()),
        error.metadata().clone(),
    )
}
