//! What the plan says of a shard for which nothing can be planned.

use std::collections::BTreeSet;

use crate::control_plane::state::{
    replica_key, StoredNodeState, StoredRefusal, StoredReplica, StoredState,
};
use crate::control_plane::DurableControlPlane;
use crate::pb::PlacementActionKind;

impl DurableControlPlane {
    /// What the plan says of a shard whose primary is closed on a node that
    /// holds a lease.
    pub(super) fn waits_for_its_primary(
        state: &StoredState,
        shard_id: &str,
    ) -> Option<StoredRefusal> {
        let mut copies = state.replicas.values();
        let primary = copies.find(|it| it.shard_id == shard_id && it.is_closed_primary())?;
        let node = state.nodes.get(&primary.node_id)?;
        (node.state != StoredNodeState::Expired).then(|| StoredRefusal {
            shard_id: shard_id.to_string(),
            kind: PlacementActionKind::PromoteReplica as i32,
            reason: format!(
                "shard {shard_id:?} takes no writes, and no other copy takes over: its primary on \
                 node {:?} is closed and can have writes that the others lack ({})",
                primary.node_id, primary.closed
            ),
        })
    }

    /// What the plan says when no node can take the copy that `primary` needs.
    pub(super) fn no_target(
        state: &StoredState,
        primary: &StoredReplica,
        kept: &BTreeSet<String>,
    ) -> Option<StoredRefusal> {
        let shard_id = &primary.shard_id;
        let node = state.nodes.get(&primary.node_id)?;
        let mut reason = match node.state {
            StoredNodeState::Draining => format!(
                "node {:?} cannot be emptied: it serves shard {shard_id:?}, and no other active \
                 node is there to take a copy",
                primary.node_id
            ),
            _ if kept.is_empty() => return None,
            _ => format!(
                "shard {shard_id:?} has too few copies, and no other active node is there to \
                 take one"
            ),
        };
        for node_id in kept {
            let copy = state.replicas.get(&replica_key(shard_id, node_id))?;
            reason += &match copy.is_closed() {
                true => format!("; its copy on node {node_id:?} is closed ({})", copy.closed),
                false if copy.begins_unlike(primary) => {
                    format!("; the one on node {node_id:?} has rows of another shard")
                }
                false => format!("; the one on node {node_id:?} is in its configuration"),
            };
        }
        Some(StoredRefusal {
            shard_id: shard_id.clone(),
            kind: PlacementActionKind::CopyReplica as i32,
            reason,
        })
    }
}
