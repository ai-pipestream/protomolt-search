//! Which node takes the writes of a shard.
//!
//! A node takes them only while the plane has granted that, with its lease
//! ([`crate::pb::WriteGrant`]). The plane notes what a node can go by, also when
//! the answer with a later lease got lost on the way. Another copy takes over only
//! once the node with the primary copy can take no write any more. So no row comes
//! to a copy that the shard has left.
//!
//! A right ends with the lease. That of the only copy does not: nobody could take
//! over, and the shard would take no writes for nothing. As soon as there is to be
//! another copy, the next lease no longer says so, and that one waits until the
//! node has heard it.

use crate::pb::{PlacementActionKind, WriteGrant};

use super::state::{StoredGrant, StoredRefusal, StoredReplica, StoredRole, StoredState};
use super::DurableControlPlane;

impl DurableControlPlane {
    /// The rights that `node_id` gets with the lease of `revision`. It goes by the
    /// lease of `heard`, so what it had before that one is over.
    ///
    /// One that has just started goes by none, and `heard` is 0. That takes nothing
    /// back. The call can be a late one, and the node has a lease since then. Its
    /// next renewal says what it goes by.
    pub(super) fn grant_writes(
        state: &mut StoredState,
        node_id: &str,
        heard: u64,
        revision: u64,
    ) -> Vec<WriteGrant> {
        let copies = state.replicas.values();
        let granted: Vec<WriteGrant> = copies
            .filter(|copy| copy.node_id == node_id && Self::takes_writes(state, copy))
            .map(|copy| WriteGrant {
                shard_id: copy.shard_id.clone(),
                outlasts_lease: Self::is_the_only_copy(state, copy),
            })
            .collect();
        let Some(node) = state.nodes.get_mut(node_id) else {
            return Vec::new();
        };
        node.grants.retain(|_, held| held.revision >= heard);
        for held in node.grants.values_mut() {
            held.outlasting = held.outlasting.filter(|&revision| revision >= heard);
        }
        for grant in &granted {
            let outlasting = grant.outlasts_lease.then_some(revision);
            let before = node.grants.get(&grant.shard_id);
            let before = before.and_then(|held| held.outlasting);
            let held = StoredGrant {
                revision,
                outlasting: outlasting.or(before),
            };
            node.grants.insert(grant.shard_id.clone(), held);
        }
        granted
    }

    /// Whether the clients of the shard write to `copy`. A primary copy that
    /// another one waits to replace gets no more of them.
    fn takes_writes(state: &StoredState, copy: &StoredReplica) -> bool {
        copy.role == StoredRole::Primary
            && copy.closed.is_empty()
            && !copy.removed
            && !matches!(Self::successor(state, &copy.shard_id), Some(Ok(_)))
    }

    /// Whether no other node has a copy, also one that is not finished.
    fn is_the_only_copy(state: &StoredState, copy: &StoredReplica) -> bool {
        let mut others = state.replicas.values();
        let mut actions = state.actions.iter();
        let is_other = |it: &StoredReplica| {
            it.shard_id == copy.shard_id && it.node_id != copy.node_id && !it.removed
        };
        !others.any(is_other)
            && !actions.any(|action| {
                action.shard_id == copy.shard_id
                    && action.kind == PlacementActionKind::CopyReplica as i32
            })
    }

    /// Why no copy takes the shard over yet, while the node with the primary copy
    /// can take writes that would go with it.
    pub(super) fn waits_for_the_writer(
        state: &StoredState,
        shard_id: &str,
    ) -> Option<StoredRefusal> {
        let mut copies = state.replicas.values();
        let primary =
            copies.find(|it| it.shard_id == shard_id && it.role == StoredRole::Primary)?;
        let node = state.nodes.get(&primary.node_id)?;
        let grant = node.grants.get(shard_id).filter(|_| !primary.removed)?;
        let why = if Self::holds_a_lease(state, &node.node_id) {
            "it is there, but its copy is not ready, and it has not heard yet that it takes no \
             more writes"
        } else if grant.outlasting.is_some() {
            "it had the only copy when the plane last heard of it, so it goes on without a lease. \
             It has to come back first. If it is gone for good, force a copy in its place with \
             ForcePromoteReplica"
        } else {
            return None;
        };
        Some(StoredRefusal {
            shard_id: shard_id.to_string(),
            kind: PlacementActionKind::PromoteReplica as i32,
            reason: format!(
                "no other copy of shard {shard_id:?} takes over, because node {:?} can take writes \
                 for the shard that the others lack: {why}",
                node.node_id
            ),
        })
    }
}
