//! Copies that go under the name of a shard and have the rows of another one.
//!
//! A shard whose node lost its disk can begin anew, take rows, and be copied, while a
//! node that is away still has the rows of before. Once that one is back, the two are
//! told apart by the first log that each names (`ShardReplicaState.first_log_id`). The
//! plane does not know whose rows are wanted, so it mixes none: the copy that is not of
//! the primary's shard is in no route, counts for nothing, and is not removed. The plan
//! names it until an operator has decided.

use crate::pb::{PlacementActionKind, ShardReplicaState};

use super::state::{
    replica_key, StoredRefusal, StoredReplaced, StoredReplica, StoredRole, StoredState,
};
use super::DurableControlPlane;

/// Whether two shards are known to have begun with different logs. One that states none
/// is older than the names, so it is no copy of one that has a name: a copy gets that with
/// its image.
fn differ(one: &Option<String>, other: &Option<String>) -> bool {
    one.is_some() && other.is_some() && one != other
}

impl StoredReplica {
    /// Whether this copy and `other` are known to be of two shards.
    pub(super) fn begins_unlike(&self, other: &Self) -> bool {
        !self.removed && differ(&self.first_log_id, &other.first_log_id)
    }
}

impl StoredReplaced {
    /// Whether `copy` has rows of another shard than the one that was replaced, so that
    /// nothing has those rows in its place.
    pub(super) fn has_others_rows(&self, copy: &StoredReplica) -> bool {
        copy.rows > 0 && differ(&self.first_log_id, &copy.first_log_id)
    }
}

impl DurableControlPlane {
    /// The copies under the name of `primary` with rows of another shard. One without
    /// rows is no copy either, but nobody misses it.
    fn others<'a>(
        state: &'a StoredState,
        primary: &'a StoredReplica,
    ) -> impl Iterator<Item = &'a StoredReplica> {
        let copies = state.replicas.values();
        copies.filter(|it| {
            it.shard_id == primary.shard_id && it.rows > 0 && it.begins_unlike(primary)
        })
    }

    /// Whether the name of `primary` is also that of rows of another shard. It is
    /// neither split nor merged then: that takes the name away, and with it the
    /// operator's way to make the other copy the primary.
    pub(super) fn shares_its_name(state: &StoredState, primary: &StoredReplica) -> bool {
        Self::others(state, primary).next().is_some()
    }

    /// Whether `primary` is the one that may have to give way: it is in its node's
    /// configuration, so it can have begun anew, no other node has rows of it, and
    /// one has rows of another shard. Its node closes it with the next report.
    pub(super) fn may_give_way(state: &StoredState, primary: &StoredReplica) -> bool {
        let is_copied = || {
            state.replicas.values().any(|it| {
                it.shard_id == primary.shard_id
                    && it.node_id != primary.node_id
                    && !it.removed
                    && it.rows > 0
                    && it.first_log_id == primary.first_log_id
            })
        };
        // One without a name began with rows.
        let has_name = primary
            .first_log_id
            .as_ref()
            .is_some_and(|it| !it.is_empty());
        let can_be_new = primary.configured && has_name;
        can_be_new && Self::shares_its_name(state, primary) && !is_copied()
    }

    /// Whether `copy` is no copy of the shard that `primary` is. When that one is closed
    /// because it began anew, `copy` is the one with the rows.
    pub(super) fn is_of_another_shard(
        state: &StoredState,
        copy: &StoredReplica,
        primary: &StoredReplica,
    ) -> bool {
        copy.begins_unlike(primary) && !(primary.is_closed() && Self::may_give_way(state, primary))
    }

    /// Whether `copy` has rows of the shard that its primary is.
    pub(super) fn is_a_copy(state: &StoredState, copy: &StoredReplica) -> bool {
        let primary = Self::primary_on_record(state, &copy.shard_id);
        primary.is_none_or(|primary| !Self::is_of_another_shard(state, copy, primary))
    }

    /// Say in the plan which copies have rows of another shard, and what an operator can
    /// do.
    pub(super) fn explain_other_rows(state: &mut StoredState) {
        let mut refused = Vec::new();
        let is_primary = |it: &&StoredReplica| it.role == StoredRole::Primary;
        for primary in state.replicas.values().filter(is_primary) {
            let others = Self::others(state, primary);
            let others = others.filter(|it| Self::is_of_another_shard(state, it, primary));
            for copy in others {
                let way_out = format!(
                    "The shard is neither split nor merged until that is decided. If its rows are \
                     not needed, move its files away and run give-up-copy for it there. \
                     If they are the ones that count, give up every other copy, the primary on \
                     node {:?} first, and make this one the primary with ForcePromoteReplica",
                    primary.node_id
                );
                refused.push(of_another_shard(copy, &way_out));
            }
        }
        for replaced in &state.replaced {
            let others = replaced.copies.iter();
            for copy in others.filter(|it| replaced.has_others_rows(it)) {
                let way_out = "The shard of that name has been split or merged since. If the rows \
                               are not needed, move its files away and run give-up-copy for \
                               it there";
                refused.push(of_another_shard(copy, way_out));
            }
        }
        state.refused.extend(refused);
    }

    /// Forget the copy of a replaced shard that `report` says an operator gave up.
    /// Returns whether it is of one: there is nothing else to do for the report then.
    pub(super) fn gives_up_a_leftover(
        state: &mut StoredState,
        report: &ShardReplicaState,
        node_id: &str,
    ) -> bool {
        let shard_id = &report.shard_id;
        let is_on_record = (state.replicas).contains_key(&replica_key(shard_id, node_id));
        if !report.given_up || is_on_record {
            return false;
        }
        let mut is_replaced = false;
        for replaced in &mut state.replaced {
            if &replaced.shard_id == shard_id {
                replaced.copies.retain(|copy| copy.node_id != node_id);
                is_replaced = true;
            }
        }
        is_replaced
    }
}

fn of_another_shard(copy: &StoredReplica, way_out: &str) -> StoredRefusal {
    let (shard_id, node_id) = (&copy.shard_id, &copy.node_id);
    StoredRefusal {
        shard_id: shard_id.clone(),
        kind: PlacementActionKind::CopyReplica as i32,
        reason: format!(
            "node {node_id:?} has {} rows of another shard that is called {shard_id:?} too: one of \
             the two began anew without the rows of the other. No search asks that copy, it does \
             not count as one, and it is not removed. {way_out}",
            copy.rows
        ),
    }
}
