//! Copies that do not take over.

use super::*;

/// The writes of each copy, by its node and its shard.
#[derive(Default)]
pub(super) struct Had(BTreeMap<(String, String), BTreeSet<usize>>);

impl Had {
    pub(super) fn note(&mut self, node_id: &str, shard_id: &str, writes: &[usize]) {
        let key = (node_id.to_string(), shard_id.to_string());
        self.0.insert(key, writes.iter().copied().collect());
    }

    fn of(&self, copy: &ShardReplicaState) -> BTreeSet<usize> {
        self.by_node(&copy.node_id, &copy.shard_id)
    }

    /// The last writes noted of the copy of `shard_id` on `node_id`.
    pub(super) fn by_node(&self, node_id: &str, shard_id: &str) -> BTreeSet<usize> {
        let key = (node_id.to_string(), shard_id.to_string());
        self.0.get(&key).cloned().unwrap_or_default()
    }
}

impl Cluster {
    /// A shard waits for someone to choose a copy only while each copy that is
    /// there lacks a write that the primary had, or could have taken without a
    /// lease, or a write that a ready copy on a node that is away has.
    pub(super) fn assert_refused_copies_lack_writes(&self) {
        let plan = self.plan();
        let is_active = |copy: &&ShardReplicaState| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == copy.node_id);
            node.is_some_and(|node| node.state() == ClusterNodeState::Active)
        };
        for refused in &plan.refused_actions {
            if refused.kind() != PlacementActionKind::PromoteReplica {
                continue;
            }
            let copies = plan.replicas.iter();
            let (primaries, copies): (Vec<_>, Vec<_>) = copies
                .filter(|copy| copy.shard_id == refused.shard_id)
                .partition(|copy| copy.role() == ShardReplicaRole::Primary);
            if self.waits_for_a_lost_writer(primaries[0], &plan) {
                continue;
            }
            for copy in copies
                .into_iter()
                .filter(|copy| copy.ready)
                .filter(is_active)
            {
                if self.an_away_copy_has_more(copy, &plan, &is_active) {
                    continue;
                }
                let has_every_write = self.had.of(primaries[0]).is_subset(&self.had.of(copy));
                // The primary was lost before its first client write: the copy lacks
                // only the records of its takeover, and the plane still refuses.
                // A ready copy stands past the record at which the primary took its
                // log in, and the plane still refuses.
                assert!(
                    !has_every_write
                        || self.waits_for_lead_records(primaries[0])
                        || self.waits_past_the_takeover(primaries[0], &plan),
                    "the copy of {} on {} has every write: {}\n{}",
                    copy.shard_id,
                    copy.node_id,
                    refused.reason,
                    self.told
                );
            }
        }
    }

    /// Whether a ready copy of `copy`'s shard, on a node that is not active, has
    /// a write that `copy` lacks: the plane holds the takeover back for it.
    fn an_away_copy_has_more(
        &self,
        copy: &ShardReplicaState,
        plan: &ClusterPlan,
        is_active: &dyn Fn(&&ShardReplicaState) -> bool,
    ) -> bool {
        let had = self.had.of(copy);
        let mut away = plan.replicas.iter().filter(|it| {
            it.shard_id == copy.shard_id
                && it.role() == ShardReplicaRole::Replica
                && it.ready
                && !is_active(it)
        });
        away.any(|it| !self.had.of(it).is_subset(&had))
    }

    /// Once the cluster settles, a copy of a ready primary with no write of its
    /// own waits for no person's step: no refusal names it for `give-up-copy`, and
    /// its node keeps it from no image. One with a write the primary lacks stands
    /// aside: no route leads to it.
    pub(super) fn assert_no_copy_waits_for_a_person(&self) {
        let plan = self.plan();
        let is_here = |node_id: &str| {
            let active = plan
                .nodes
                .iter()
                .any(|node| node.node_id == node_id && node.state() == ClusterNodeState::Active);
            let mut nodes = self.nodes.iter();
            active
                && nodes.any(|node| node.lease.node_id == node_id && node.reach == Reach::Everyone)
        };
        let ready_primary = |shard_id: &str| {
            plan.replicas.iter().find(|it| {
                it.shard_id == shard_id && it.role() == ShardReplicaRole::Primary && it.ready
            })
        };
        // A copy whose node lost its disk is not there, whatever the plane last heard.
        let holds = |copy: &ShardReplicaState| {
            let mut nodes = self.nodes.iter();
            nodes.any(|node| {
                node.lease.node_id == copy.node_id && node.disk.contains_key(&copy.shard_id)
            })
        };
        let copies = plan.replicas.iter().filter(|copy| {
            copy.role() == ShardReplicaRole::Replica
                && !copy.removed
                && copy.closed.is_empty()
                && is_here(&copy.node_id)
                && holds(copy)
        });
        for copy in copies {
            let Some(primary) = ready_primary(&copy.shard_id).filter(|it| is_here(&it.node_id))
            else {
                continue;
            };
            self.assert_waits_for_nobody(&plan, copy, primary);
        }
    }

    /// The check of [`Self::assert_no_copy_waits_for_a_person`] for one copy.
    fn assert_waits_for_nobody(
        &self,
        plan: &ClusterPlan,
        copy: &ShardReplicaState,
        primary: &ShardReplicaState,
    ) {
        let theirs = self.writes_on(&primary.node_id, &copy.shard_id);
        let mine = self.writes_on(&copy.node_id, &copy.shard_id);
        let (node_id, shard_id) = (&copy.node_id, &copy.shard_id);
        let named = plan.refused_actions.iter().find(|refused| {
            refused.shard_id == *shard_id
                && refused.reason.contains(&format!("node {node_id:?}"))
                && refused.reason.contains("give-up-copy")
        });
        let kept = self.nodes.iter().any(|node| {
            node.lease.node_id == *node_id && node.writes.get(shard_id).is_some_and(|it| it.kept)
        });
        let told = &self.told;
        match mine.is_subset(&theirs) {
            // A copy that took the lead and lost it before its first client write has
            // only the records of that takeover of its own: the plane still asks a
            // person to give it up.
            true => assert!(
                named.is_none() && !kept || self.waits_for_lead_records(copy),
                "the copy of {shard_id} on {node_id} has nothing of its own and waits for a \
                 person (kept by its node: {kept}): {named:?}\n{told}\ncopy {copy:?}\nprimary \
                 {primary:?}"
            ),
            false => assert!(
                !plan
                    .topology
                    .iter()
                    .any(|route| [&route.addr, &route.replica].contains(&&copy.addr)),
                "the copy of {shard_id} on {node_id} has writes the primary on {} lacks and \
                 a route leads to it\n{told}",
                primary.node_id
            ),
        }
    }
}
