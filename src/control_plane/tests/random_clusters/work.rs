//! What a node does: report, copy, split and remove.

use super::*;
use crate::node_agent::gone::is_missed;

impl Cluster {
    /// The node says what it holds, in the roles that the plane has given it,
    /// and what it no longer has. A report can be refused: the lease has ended,
    /// or the shard was replaced.
    pub(super) fn report(&mut self, at: usize) {
        let node = &self.nodes[at];
        let Node { lease, disk, .. } = node;
        let plan = self.plan();
        let mut replicas = node.closed(&plan);
        for held in disk.values().filter(|held| held.closed.is_empty()) {
            let is_it = |one: &&ShardReplicaState| {
                one.shard_id == held.shard_id && one.node_id == lease.node_id
            };
            let role = plan.replicas.iter().find(is_it).map(|one| one.role);
            replicas.push(ShardReplicaState {
                role: role.unwrap_or(held.role),
                ..held.clone()
            });
        }
        for copy in &plan.replicas {
            let is_removed = node.removed.contains(&copy.shard_id);
            if is_removed && is_missed(&lease.node_id, copy, &plan) {
                self.tally.missed += 1;
                replicas.push(ShardReplicaState {
                    ready: false,
                    closed: String::new(),
                    role: ShardReplicaRole::Replica as i32,
                    ..copy.clone()
                });
            }
        }
        for replica in replicas {
            let request = ReportShardRequest {
                collection: String::new(),
                node_id: lease.node_id.clone(),
                lease_token: lease.lease_token,
                replica: Some(replica),
            };
            let _ = self.plane.report(request, self.now);
            // As the service does after each report and each completion.
            self.plane.reconcile(false, self.now).unwrap();
        }
    }

    /// The node does its next action, or asks for its next plan.
    pub(super) fn work(&mut self, at: usize, dice: &mut Dice) {
        if self.nodes[at].reach != Reach::Everyone {
            return;
        }
        if self.nodes[at].round.is_empty() {
            self.report(at);
            self.settle_moves(at);
            let mut actions = self.plan().actions;
            actions.retain(|one| one.target_node_id == self.nodes[at].lease.node_id);
            self.nodes[at].round = actions;
            return;
        }
        let action = self.nodes[at].round.remove(0);
        let shard_id = action.shard_id.clone();
        let outputs = match PlacementActionKind::try_from(action.kind) {
            Ok(PlacementActionKind::CopyReplica) => self.copy(at, &action),
            Ok(PlacementActionKind::SplitShard) => return self.split(at, &action),
            Ok(PlacementActionKind::DropReplica) => self.remove(at, &action),
            _ => return,
        };
        let Some(outputs) = outputs else {
            return;
        };
        // The node can stop before it has told the plane, which matters most
        // after a removal.
        let is_removal = action.kind() == PlacementActionKind::DropReplica;
        if dice.one_in(if is_removal { 3 } else { 8 }) {
            return self.reach(at, Reach::Nobody);
        }
        let lease = self.nodes[at].lease.clone();
        let done = complete(&self.plane, &lease, action.action_id, outputs, self.now);
        match done {
            Ok(_) => {
                self.nodes[at].removed.remove(&shard_id);
                self.check_the_move(at, &action);
            }
            Err(error) => self.tell(format!("[{}],", error.message())),
        }
        self.plane.reconcile(false, self.now).unwrap();
    }

    fn copy(&mut self, at: usize, action: &PlacementAction) -> Option<Vec<ShardReplicaState>> {
        let plan = self.plan();
        if self.is_primary(&plan, &self.nodes[at].lease.node_id, &action.shard_id) {
            return self.complete_as_primary(at, action);
        }
        let from = &action.source_node_id;
        let mut others = self.nodes.iter().filter(|one| one.reach != Reach::Nobody);
        let source = others.find(|one| one.lease.node_id == *from)?;
        let held = source.disk.get(&action.shard_id).filter(|one| one.ready)?;
        let copied = ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            takes_no_writes: false,
            ..held.clone()
        };
        let is_awaited = action.hands_over && !held.takes_no_writes;
        let node = &mut self.nodes[at];
        if *from == node.lease.node_id || node.is_closed(&action.shard_id) {
            return None;
        }
        node.removed.remove(&action.shard_id);
        node.disk.insert(action.shard_id.clone(), copied.clone());
        let told = format!("{} copies {},", node.lease.node_id, action.shard_id);
        self.tell(told);
        self.tally.copies += 1;
        *self.copied.entry(action.action_id).or_default() += 1;
        self.copy_the_writes(at, from, &action.shard_id);
        (!is_awaited).then(|| vec![copied])
    }

    fn split(&mut self, at: usize, action: &PlacementAction) {
        let disk = &self.nodes[at].disk;
        let Some(held) = disk.get(&action.shard_id).filter(|one| one.ready).cloned() else {
            return;
        };
        let middle = held.hash_lo + (held.hash_hi - held.hash_lo) / 2;
        let halves = [(held.hash_lo, middle), (middle + 1, held.hash_hi)];
        let ranges = halves.into_iter().zip(&action.child_slot_ranges);
        let mut outputs = Vec::new();
        for (rows, ((lo, hi), ids)) in [50, 51].into_iter().zip(ranges) {
            let name = self.name("s");
            outputs.push(ShardReplicaState {
                slot_offset: ids.slot_offset,
                slot_limit: Some(ids.slot_limit),
                ..action_output(&name, action.target_generation, lo, hi, rows)
            });
        }
        let lease = self.nodes[at].lease.clone();
        let done = outputs.clone();
        if complete(&self.plane, &lease, action.action_id, done, self.now).is_err() {
            return;
        }
        self.plane.reconcile(false, self.now).unwrap();
        let names = [&outputs[0].shard_id, &outputs[1].shard_id];
        let told = format!("{} splits {} into {names:?},", lease.node_id, held.shard_id);
        self.tell(told);
        self.tally.splits += 1;
        let disk = &mut self.nodes[at].disk;
        disk.remove(&held.shard_id);
        disk.extend(outputs.into_iter().map(|one| (one.shard_id.clone(), one)));
        self.split_sources.insert(held.shard_id);
    }

    fn remove(&mut self, at: usize, action: &PlacementAction) -> Option<Vec<ShardReplicaState>> {
        let plan = self.plan();
        let mut listed = plan.actions.iter();
        if !listed.any(|one| one.action_id == action.action_id) {
            self.tally.not_listed_any_more += 1;
            return None;
        }
        let node_id = self.nodes[at].lease.node_id.clone();
        let is_ready = |shard_id: &String| {
            let held = self.nodes[at].disk.get(shard_id);
            held.is_some_and(|held| held.ready)
        };
        let is_counted_on = |one: &&ShardReplicaState| {
            let has_its_rows = one.hash_lo <= action.hash_hi && action.hash_lo <= one.hash_hi;
            one.node_id == node_id && one.ready && one.shard_id != action.shard_id && has_its_rows
        };
        let mut others = plan.replicas.iter().filter(is_counted_on);
        if others.any(|one| !is_ready(&one.shard_id)) {
            self.tally.not_ready_after_all += 1;
            return None;
        }
        let is_primary = plan.replicas.iter().any(|one| {
            let is_it = one.shard_id == action.shard_id && one.node_id == node_id;
            is_it && one.role == ShardReplicaRole::Primary as i32
        });
        if is_primary || self.nodes[at].is_closed(&action.shard_id) {
            return None;
        }
        self.assert_moved_with_all(&node_id, &action.shard_id);
        if let Some(removed) = self.nodes[at].disk.remove(&action.shard_id) {
            self.nodes[at].removed.insert(action.shard_id.clone());
            self.tell(format!("{node_id} removes {},", action.shard_id));
            assert!(
                !removed.ready || self.is_on_disk(removed.hash_lo, removed.hash_hi),
                "{node_id} has removed the last copy of {} ({})\n{}",
                action.shard_id,
                action.reason,
                self.told
            );
            match self.split_sources.contains(&action.shard_id) {
                true => self.tally.leftovers_removed += 1,
                false => self.tally.replaced_removed += 1,
            }
        }
        Some(Vec::new())
    }
}
