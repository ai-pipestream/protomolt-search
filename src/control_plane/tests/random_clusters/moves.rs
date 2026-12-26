//! Shards that move to another node while clients write to them.

use super::*;
use crate::node_agent::moves::is_awaited;

/// The writes that a copy has.
#[derive(Clone, Default)]
pub(super) struct Writes {
    all: BTreeSet<usize>,
    /// The node that it was copied from, and how many that one had then.
    from: Option<(String, usize)>,
}

impl Cluster {
    /// A primary has more rows now than one shard may have.
    pub(super) fn grow(&mut self, dice: &mut Dice) {
        let primary = ShardReplicaRole::Primary as i32;
        let mut primaries = self.plan().replicas;
        primaries.retain(|one| one.role == primary);
        if self.tally.splits >= SPLITS || primaries.is_empty() {
            return;
        }
        let grown = &primaries[dice.below(primaries.len())];
        let mut nodes = self.nodes.iter_mut();
        let node = nodes.find(|one| one.lease.node_id == grown.node_id);
        if let Some(held) = node.and_then(|one| one.disk.get_mut(&grown.shard_id)) {
            held.rows = SPLIT_ROWS + 1;
        }
    }

    /// A client writes to where a route leads, if the node takes it.
    pub(super) fn write(&mut self, dice: &mut Dice) {
        let plan = self.plan();
        if plan.topology.is_empty() {
            return;
        }
        let route = &plan.topology[dice.below(plan.topology.len())];
        let leads = |one: &&ShardReplicaState| {
            one.addr == route.addr && (one.hash_lo, one.hash_hi) == (route.hash_lo, route.hash_hi)
        };
        let Some(copy) = plan.replicas.iter().find(leads) else {
            return;
        };
        self.named += 1;
        let written = self.named;
        let mut nodes = self.nodes.iter_mut();
        let node = nodes.find(|one| one.lease.node_id == copy.node_id);
        let Some(node) = node.filter(|node| node.reach != Reach::Nobody) else {
            return;
        };
        let held = node.disk.get_mut(&copy.shard_id);
        let takes_it = |held: &&mut ShardReplicaState| {
            held.ready && !held.takes_no_writes && held.tombstones < held.rows
        };
        if let Some(held) = held.filter(takes_it) {
            // One that the plane counts without a split.
            held.tombstones += 1;
            let writes = node.writes.entry(copy.shard_id.clone()).or_default();
            writes.all.insert(written);
            let told = format!("{} of {} takes a write,", copy.shard_id, copy.node_id);
            self.tell(told);
        }
    }

    /// The disk of the node is nearly full, or it has room again.
    pub(super) fn fill_the_disk(&mut self, at: usize) {
        let lease = &self.nodes[at].lease;
        let plan = self.plan();
        let mut nodes = plan.nodes.iter();
        let node = nodes.find(|node| node.node_id == lease.node_id);
        let capacity = node.and_then(|node| node.capacity.clone()).unwrap();
        let used_disk_bytes = capacity.disk_bytes * 9 / 10 - capacity.used_disk_bytes;
        let request = RenewNodeLeaseRequest {
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            capacity: Some(NodeCapacity {
                used_disk_bytes,
                ..capacity
            }),
            lease_ms: 10_000,
            ..Default::default()
        };
        let told = format!("{} has {used_disk_bytes} bytes,", lease.node_id);
        if self.plane.renew(request, self.now).is_ok() {
            self.tell(told);
        }
    }

    /// The node stops taking writes for each shard that another one is ready to
    /// take over, and takes them again when the plane has heard that nobody does.
    pub(super) fn settle_moves(&mut self, at: usize) {
        let plan = self.plan();
        let node_id = self.nodes[at].lease.node_id.clone();
        let shard_ids: Vec<String> = self.nodes[at].disk.keys().cloned().collect();
        for shard_id in shard_ids {
            let mut actions = plan.actions.iter().filter(|one| one.shard_id == shard_id);
            let is_left = actions.any(|one| {
                let is_to_go = one.kind() == PlacementActionKind::DropReplica;
                (is_to_go && one.target_node_id == node_id)
                    || (one.source_node_id == node_id && is_awaited(one, &plan))
            });
            let is_primary = self.is_primary(&plan, &node_id, &shard_id);
            let held = self.nodes[at].disk.get_mut(&shard_id).unwrap();
            if !held.ready || held.takes_no_writes == is_left || !(is_left || is_primary) {
                continue;
            }
            held.takes_no_writes = is_left;
            self.tell(format!("{shard_id} of {node_id} is to move: {is_left},"));
            self.tally.opened_again += u64::from(!is_left);
        }
        self.report(at);
    }

    pub(super) fn is_primary(&self, plan: &ClusterPlan, node_id: &str, shard_id: &str) -> bool {
        plan.replicas.iter().any(|one| {
            let is_it = one.shard_id == shard_id && one.node_id == node_id;
            is_it && one.role() == ShardReplicaRole::Primary
        })
    }

    /// The copy on the node has what the one on `from` has now.
    pub(super) fn copy_the_writes(&mut self, at: usize, from: &str, shard_id: &str) {
        let mut nodes = self.nodes.iter();
        let source = nodes.find(|one| one.lease.node_id == from);
        let all = source.and_then(|it| it.writes.get(shard_id));
        let all = all.map(|writes| writes.all.clone()).unwrap_or_default();
        let from = Some((from.to_string(), all.len()));
        let writes = Writes { all, from };
        self.nodes[at].writes.insert(shard_id.to_string(), writes);
    }

    /// What the node completes `action` with when its copy is the primary by now:
    /// nothing while the old one has a write that it lacks.
    pub(super) fn complete_as_primary(
        &self,
        at: usize,
        action: &PlacementAction,
    ) -> Option<Vec<ShardReplicaState>> {
        let (from, shard_id) = (&action.source_node_id, &action.shard_id);
        let mut nodes = self.nodes.iter();
        let source = nodes.find(|one| one.lease.node_id == *from && one.reach != Reach::Nobody)?;
        source.disk.get(shard_id).filter(|held| held.ready)?;
        let has = source
            .writes
            .get(shard_id)
            .map_or(0, |writes| writes.all.len());
        let node = &self.nodes[at];
        let held = node.disk.get(shard_id).filter(|held| held.ready)?;
        let writes = node.writes.get(shard_id)?;
        (writes.from == Some((from.clone(), has))).then(|| {
            vec![ShardReplicaState {
                role: ShardReplicaRole::Replica as i32,
                ..held.clone()
            }]
        })
    }

    /// The plane has taken the copy of `action` for complete.
    pub(super) fn check_the_move(&mut self, at: usize, action: &PlacementAction) {
        if action.kind() != PlacementActionKind::CopyReplica || !action.hands_over {
            return;
        }
        let (from, shard_id) = (action.source_node_id.clone(), action.shard_id.clone());
        let by = self.nodes[at].lease.node_id.clone();
        if self.is_primary(&self.plan(), &by, &shard_id) {
            self.tell(format!("{by} takes {shard_id} over from {from},"));
            self.moved.insert((shard_id.clone(), from.clone()), by);
            self.tally.moved += 1;
            self.assert_moved_with_all(&from, &shard_id);
        }
    }

    /// The node that took the shard over from `from` has every write that was
    /// there, unless another one has taken it over since.
    pub(super) fn assert_moved_with_all(&self, from: &str, shard_id: &str) {
        let Some(to) = self.moved.get(&(shard_id.to_string(), from.to_string())) else {
            return;
        };
        let writes_on = |node_id: &str| {
            let mut nodes = self.nodes.iter();
            let node = nodes.find(|one| one.lease.node_id == node_id);
            let writes = node.and_then(|one| one.writes.get(shard_id));
            writes.map(|writes| writes.all.clone()).unwrap_or_default()
        };
        let is_open = |one: &&Node| one.lease.node_id == *to && one.disk.contains_key(shard_id);
        if !self.is_primary(&self.plan(), to, shard_id) || !self.nodes.iter().any(|it| is_open(&it))
        {
            return;
        }
        assert!(
            writes_on(to).is_superset(&writes_on(from)),
            "{to} lacks a write of {shard_id} that {from} took\n{}",
            self.told
        );
    }
}
