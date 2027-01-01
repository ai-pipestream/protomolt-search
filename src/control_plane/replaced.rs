//! Shards that a split or a merge has replaced: the plane keeps them in mind,
//! so that a report that comes late does not bring one back, and it has the
//! copies removed that other nodes still hold.

use std::collections::{BTreeMap, BTreeSet};

use tonic::Status;

use crate::pb::{PlacementActionKind, ShardReplicaState};

use super::state::{
    replica_key, ActionSpec, StoredAction, StoredNodeState, StoredRefusal, StoredReplaced,
    StoredReplica, StoredState,
};
use super::DurableControlPlane;

/// How many replaced shards the plane keeps in mind, the latest ones and any
/// that still has a copy to remove. A report is late by moments.
const REMEMBERED: usize = 1_024;

const COPY: i32 = PlacementActionKind::CopyReplica as i32;
const DROP: i32 = PlacementActionKind::DropReplica as i32;

/// Whether `action` removes `copy`.
fn drops(action: &StoredAction, copy: &StoredReplica) -> bool {
    action.kind == DROP && action.shard_id == copy.shard_id && action.target_node_id == copy.node_id
}

/// Whether no removal of `copy` is queued.
pub(super) fn stays(state: &StoredState, copy: &StoredReplica) -> bool {
    !state.actions.iter().any(|action| drops(action, copy))
}

/// The nodes with a ready copy of each shard that holds a part of a replaced
/// one's range now. A copy that has fallen behind since counts too: it began
/// with all that its source had, so it has the rows of the replaced shard. One
/// that its node is to remove does not count.
struct OutputCopies<'a>(BTreeMap<&'a str, BTreeSet<&'a str>>);

impl<'a> OutputCopies<'a> {
    fn of(state: &'a StoredState, replaced: &StoredReplaced) -> Self {
        let mut nodes: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        for held in state.replicas.values() {
            if held.hash_lo <= replaced.hash_hi && replaced.hash_lo <= held.hash_hi {
                let is_ready = held.is_sure()
                    && stays(state, held)
                    && DurableControlPlane::is_a_copy(state, held);
                let ready = is_ready.then_some(held.node_id.as_str());
                nodes.entry(&held.shard_id).or_default().extend(ready);
            }
        }
        Self(nodes)
    }

    /// Whether each of the shards is ready on `wanted` nodes that are there.
    fn are_on(&self, wanted: usize, state: &StoredState) -> bool {
        let is_there = |node_id: &&&str| DurableControlPlane::active_node(state, node_id);
        self.are_each(|nodes| nodes.iter().filter(is_there).count() >= wanted)
    }

    /// Whether `node_id` has a ready copy of each of the shards.
    fn are_all_on(&self, node_id: &str) -> bool {
        self.are_each(|nodes| nodes.contains(node_id))
    }

    fn are_each(&self, holds: impl Fn(&BTreeSet<&str>) -> bool) -> bool {
        !self.0.is_empty() && self.0.values().all(holds)
    }
}

impl StoredReplaced {
    /// The highest generation of the source and of the copies it left behind,
    /// as plans state it: a node matches a copy of a replaced shard at it or
    /// below. Outputs start above it ([`highest_generation`]).
    pub(super) fn highest_generation(&self) -> u64 {
        let copies = self.copies.iter().map(|copy| copy.generation);
        copies
            .chain([self.generation])
            .max()
            .unwrap_or(self.generation)
    }
}

/// The highest generation of any copy of `shard_id` on record. A split or a
/// merge gives its outputs one above it, so that a plan that names the shard
/// as replaced, which states that generation, never matches an output or a
/// shard made from them under the old name.
pub(super) fn highest_generation(state: &StoredState, shard_id: &str) -> u64 {
    let copies = state.replicas.values().filter(|it| it.shard_id == shard_id);
    copies.map(|copy| copy.generation).max().unwrap_or(0)
}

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
            first_log_id: source.first_log_id.clone(),
            copies: copies.into_values().collect(),
        });
        // A removal goes by the name, and could reach a copy of an output.
        let is_output = |shard_id: &str| outputs.iter().any(|output| output.shard_id == shard_id);
        let mut replaced = state.replaced.iter_mut();
        for replaced in replaced.by_ref().filter(|one| is_output(&one.shard_id)) {
            let mut kept = std::mem::take(&mut replaced.copies);
            kept.retain(|copy| replaced.has_others_rows(copy));
            replaced.copies = kept;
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

    /// Queue the removal of each copy that a replaced shard has left and that
    /// the cluster can do without, and take back one that it needs again: its
    /// node can be away for long, and the copy can be the last one by then.
    pub(super) fn settle_leftovers(&self, state: &mut StoredState) -> Result<(), Status> {
        let unused = self.unused_leftovers(state);
        let is_needed = |action: &StoredAction| {
            let mut left = state.replaced.iter().flat_map(|replaced| &replaced.copies);
            left.any(|copy| drops(action, copy)) && !unused.iter().any(|copy| drops(action, copy))
        };
        state.actions.retain(|action| !is_needed(action));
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

    /// The copies left of replaced shards that no published route leads to and
    /// whose rows are safe without them. The outputs start with one copy each,
    /// on the node that built them, and until they have more, a leftover is the
    /// only other one. It can go when they have as many as the policy asks for,
    /// or when its own node has one of each: with too few nodes for the policy,
    /// nothing else would end it. One with rows of another shard stays.
    fn unused_leftovers(&self, state: &StoredState) -> Vec<StoredReplica> {
        let mut unused = Vec::new();
        for replaced in state.replaced.iter().filter(|one| !one.copies.is_empty()) {
            let outputs = OutputCopies::of(state, replaced);
            let is_copied_again = outputs.are_on(self.policy.replication_factor, state);
            let is_unused = |copy: &&StoredReplica| {
                !replaced.has_others_rows(copy)
                    && !state.topology.leads_to(copy)
                    && (is_copied_again || outputs.are_all_on(&copy.node_id))
            };
            unused.extend(replaced.copies.iter().filter(is_unused).cloned());
        }
        unused
    }

    /// `copy` is the primary from now on, so it is not removed any more. Its
    /// node can have removed it already and not have said so yet.
    pub(super) fn keep_as_primary(state: &mut StoredState, copy: &StoredReplica) {
        if stays(state, copy) {
            return;
        }
        Self::keep_copy(state, copy);
        let key = replica_key(&copy.shard_id, &copy.node_id);
        if let Some(held) = state.replicas.get_mut(&key) {
            held.confirmed = false;
        }
    }

    /// `copy` is needed, so it is not removed any more.
    pub(super) fn keep_copy(state: &mut StoredState, copy: &StoredReplica) {
        state.actions.retain(|action| !drops(action, copy));
    }

    /// Whether `action` removes a copy that was replaced while no other is
    /// ready on a node that is there. The plan does not list such a removal:
    /// the node can be away for long, and the replacement can be lost by then.
    /// The removal is listed again once the node of that one is back and has
    /// reported it. As with the copies of a replaced shard, which
    /// [`Self::settle_leftovers`] decides on, another copy does not count if it
    /// is to go itself.
    pub(super) fn drops_the_last_copy(state: &StoredState, action: &StoredAction) -> bool {
        let is_there = |node_id: &str| {
            let node = state.nodes.get(node_id);
            node.is_some_and(|node| node.state != StoredNodeState::Expired)
        };
        let dropped = replica_key(&action.shard_id, &action.target_node_id);
        let dropped = state.replicas.get(&dropped);
        let is_beside = |held: &StoredReplica| {
            let is_of_shard = held.shard_id == action.shard_id
                && !dropped.is_some_and(|dropped| held.begins_unlike(dropped));
            // One that does not follow its primary lacks the rows taken since.
            is_of_shard
                && held.is_sure()
                && Self::surely_follows_its_primary(state, held)
                && is_there(&held.node_id)
                && stays(state, held)
        };
        let mut left = state.replaced.iter().flat_map(|replaced| &replaced.copies);
        action.kind == DROP
            && !left.any(|copy| drops(action, copy))
            && !state.replicas.values().any(is_beside)
    }

    /// Say in the plan which removals it does not list, and what they wait for.
    pub(super) fn explain_waiting_removals(state: &mut StoredState) {
        let waiting = state.actions.iter();
        let waiting = waiting.filter(|action| Self::drops_the_last_copy(state, action));
        let explain = |action: &StoredAction| StoredRefusal {
            shard_id: action.shard_id.clone(),
            kind: action.kind,
            reason: format!(
                "node {:?} keeps its copy of shard {:?} for now: no node that is there has \
                 reported another ready copy that stays",
                action.target_node_id, action.shard_id
            ),
        };
        let refusals: Vec<StoredRefusal> = waiting.map(explain).collect();
        state.refused.extend(refusals);
    }

    /// The copy that `action` was to remove is gone.
    pub(super) fn forget_leftover(state: &mut StoredState, action: &StoredAction) {
        for replaced in &mut state.replaced {
            replaced.copies.retain(|copy| !drops(action, copy));
        }
    }

    /// Whether `action` removes a copy that is on no record: one of a shard
    /// that was replaced.
    pub(super) fn drops_a_leftover(state: &StoredState, action: &StoredAction) -> bool {
        let copy = replica_key(&action.shard_id, &action.target_node_id);
        action.kind == DROP && !state.replicas.contains_key(&copy)
    }
}
