//! Shards that a split or a merge has replaced: the plane keeps them in mind,
//! so that a report that comes late does not bring one back, and it has the
//! copies removed that other nodes still hold.

use std::collections::BTreeMap;

use tonic::Status;

use crate::pb::{PlacementActionKind, ShardReplicaState};

use super::state::{
    replica_key, ActionSpec, StoredAction, StoredReplaced, StoredReplica, StoredState,
};
use super::DurableControlPlane;

/// How many replaced shards the plane keeps in mind, the latest ones and any
/// that still has a copy to remove. A report is late by moments.
const REMEMBERED: usize = 1_024;

const COPY: i32 = PlacementActionKind::CopyReplica as i32;
const DROP: i32 = PlacementActionKind::DropReplica as i32;

impl DurableControlPlane {
    /// Take the shard of `source` off the record for `outputs`, which
    /// `node_id` has built from it, and keep in mind which copies of it other
    /// nodes hold or are about to get. That node retires its own.
    pub(super) fn replace_shard(
        state: &mut StoredState,
        source: &StoredReplica,
        node_id: &str,
        outputs: &[StoredReplica],
    ) {
        let is_of_source = |shard_id: &str| shard_id == source.shard_id;
        let mut copies = BTreeMap::new();
        state.actions.retain(|action| {
            let is_copied = action.kind == COPY && is_of_source(&action.shard_id);
            if is_copied {
                let copy = StoredReplica {
                    node_id: action.target_node_id.clone(),
                    addr: String::new(),
                    ..source.clone()
                };
                copies.insert(action.target_node_id.clone(), copy);
            }
            !is_copied
        });
        state.replicas.retain(|_, held| {
            let is_replaced = is_of_source(&held.shard_id);
            if is_replaced {
                copies.insert(held.node_id.clone(), held.clone());
            }
            !is_replaced
        });
        copies.remove(node_id);
        state.replaced.push(StoredReplaced {
            shard_id: source.shard_id.clone(),
            generation: source.generation,
            hash_lo: source.hash_lo,
            hash_hi: source.hash_hi,
            slot_offset: source.slot_offset,
            copies: copies.into_values().collect(),
        });
        // A removal goes by the name, and could reach a copy of an output.
        let is_output = |shard_id: &str| outputs.iter().any(|output| output.shard_id == shard_id);
        let mut replaced = state.replaced.iter_mut();
        for replaced in replaced.by_ref().filter(|one| is_output(&one.shard_id)) {
            replaced.copies.clear();
        }
        let drops_an_output =
            |action: &StoredAction| action.kind == DROP && is_output(&action.shard_id);
        state.actions.retain(|action| !drops_an_output(action));
        let mut too_many = state.replaced.len().saturating_sub(REMEMBERED);
        state.replaced.retain(|replaced| {
            let is_forgotten = too_many > 0 && replaced.copies.is_empty();
            too_many -= usize::from(is_forgotten);
            !is_forgotten
        });
    }

    /// Fail a report of a shard that a split or a merge has replaced. The
    /// report was on its way at that moment, or its node still holds a copy.
    /// Taken, it would route a part of the hash space twice, or put a source
    /// back over an output that has its name.
    pub(super) fn check_not_replaced(
        state: &StoredState,
        report: &ShardReplicaState,
    ) -> Result<(), Status> {
        let reported = (report.hash_lo, report.hash_hi, report.slot_offset);
        // An output can be all that its source was, but for the generation.
        let is_on_record = state.replicas.values().any(|held| {
            held.shard_id == report.shard_id
                && (held.hash_lo, held.hash_hi, held.slot_offset) == reported
        });
        let is_replaced = state.replaced.iter().any(|replaced| {
            replaced.shard_id == report.shard_id
                && (replaced.hash_lo, replaced.hash_hi, replaced.slot_offset) == reported
                && (!is_on_record || report.generation <= replaced.generation)
        });
        if !is_replaced {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "shard {:?} was replaced by a split or a merge, so its copy of generation {} is not \
             taken back; a shard that is built again needs another name or other document ids",
            report.shard_id, report.generation
        )))
    }

    /// Queue the removal of each copy that a replaced shard has left, once the
    /// published routes no longer lead to it and the rows are on as many nodes
    /// without it. The outputs start with one copy each, on the node that
    /// built them, and until they have more, a leftover is the only other one.
    pub(super) fn queue_leftover_drops(&self, state: &mut StoredState) -> Result<(), Status> {
        let mut unused = Vec::new();
        let mut records = std::mem::take(&mut state.replaced);
        for replaced in &mut records {
            if !self.is_copied_again(state, replaced) {
                continue;
            }
            let (routed, left) = std::mem::take(&mut replaced.copies)
                .into_iter()
                .partition(|copy| state.topology.leads_to(copy));
            replaced.copies = routed;
            unused.extend::<Vec<StoredReplica>>(left);
        }
        state.replaced = records;
        for copy in unused {
            let spec = ActionSpec {
                kind: PlacementActionKind::DropReplica,
                peer_shard_id: String::new(),
                peer_source_generation: 0,
                target_node_id: copy.node_id.clone(),
                target_generation: copy.generation,
                reason: "a split or a merge has replaced the shard",
                child_slot_ranges: Vec::new(),
            };
            Self::push_action(state, &copy, spec)?;
        }
        Ok(())
    }

    /// Whether each shard that has taken over a part of `replaced` has as many
    /// ready copies as the policy asks for, or as `replaced` had if that is
    /// fewer. A copy that had fallen behind counts too: it has most rows.
    fn is_copied_again(&self, state: &StoredState, replaced: &StoredReplaced) -> bool {
        let had = 1 + replaced.copies.len();
        let wanted = self.policy.replication_factor.min(had);
        let mut ready: BTreeMap<&str, usize> = BTreeMap::new();
        for held in state.replicas.values() {
            if held.hash_lo <= replaced.hash_hi && replaced.hash_lo <= held.hash_hi {
                let is_ready = held.ready && Self::active_node(state, &held.node_id);
                *ready.entry(&held.shard_id).or_default() += usize::from(is_ready);
            }
        }
        !ready.is_empty() && ready.values().all(|copies| *copies >= wanted)
    }

    /// Whether `action` removes a copy that is on no record: one of a shard
    /// that was replaced. Nothing is left to change when it is done.
    pub(super) fn drops_a_leftover(state: &StoredState, action: &StoredAction) -> bool {
        let copy = replica_key(&action.shard_id, &action.target_node_id);
        action.kind == DROP && !state.replicas.contains_key(&copy)
    }
}
