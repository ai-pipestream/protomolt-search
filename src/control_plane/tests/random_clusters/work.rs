//! What a node does: report, copy, split and remove.

use super::late::Said;
use super::*;
use crate::node_agent::gone::is_missed;

/// Each copy has a listener of its own.
pub(super) fn addr(node_id: &str, shard_id: &str) -> String {
    format!("http://{node_id}-{shard_id}")
}

impl Cluster {
    /// The node says what it holds, in the roles that the plane has given it,
    /// and what it no longer has. A report can be refused: the lease has ended,
    /// or the shard was replaced.
    pub(super) fn report(&mut self, at: usize) {
        let node = &self.nodes[at];
        let Node { lease, disk, .. } = node;
        let lease = lease.clone();
        let plan = self.plan();
        let mut replicas = node.closed(&plan);
        for held in disk.values().filter(|held| held.closed.is_empty()) {
            let is_it = |one: &&ShardReplicaState| {
                one.shard_id == held.shard_id && one.node_id == lease.node_id
            };
            let role = plan.replicas.iter().find(is_it).map(|one| one.role);
            let role = role.unwrap_or(held.role);
            let writes = node.writes.get(&held.shard_id);
            let may_be_ready = writes.is_none_or(moves::Writes::may_be_ready);
            replicas.push(ShardReplicaState {
                role,
                ready: held.ready && may_be_ready,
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
                    removed: true,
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
                number: next_number(),
                replica: Some(replica),
            };
            if self.say(Said::Report(Box::new(request))).is_ok() {
                self.take_what_is_due(at, &self.plan());
            }
        }
    }

    /// The node does its next action, or asks for its next plan.
    pub(super) fn work(&mut self, at: usize, dice: &mut Dice) {
        if self.nodes[at].reach != Reach::Everyone {
            return;
        }
        if let Some((action, outputs)) = self.nodes[at].done.take() {
            return self.tell_the_plane(at, &action, outputs);
        }
        if let Some(plan) = self.nodes[at].seen.take() {
            self.settle_moves(at, &plan);
            let mut actions = plan.actions;
            actions.retain(|one| one.target_node_id == self.nodes[at].lease.node_id);
            self.nodes[at].round = actions;
            return;
        }
        if self.nodes[at].round.is_empty() {
            self.report(at);
            self.nodes[at].seen = Some(self.plan());
            return;
        }
        let known = self.nodes[at].round.remove(0);
        let mut listed = self.plan().actions.into_iter();
        let Some(action) = listed.find(|one| one.action_id == known.action_id) else {
            let is_removal = known.kind() == PlacementActionKind::DropReplica;
            self.tally.not_listed_any_more += u64::from(is_removal);
            return;
        };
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
        match dice.one_in(3) {
            true => self.nodes[at].done = Some((action, outputs)),
            false => self.tell_the_plane(at, &action, outputs),
        }
    }

    fn tell_the_plane(
        &mut self,
        at: usize,
        action: &PlacementAction,
        outputs: Vec<ShardReplicaState>,
    ) {
        let lease = &self.nodes[at].lease;
        let request = CompletePlacementActionRequest {
            collection: String::new(),
            node_id: lease.node_id.clone(),
            lease_token: lease.lease_token,
            number: next_number(),
            action_id: action.action_id,
            outputs,
        };
        match self.say(Said::Done(Box::new(action.clone()), request)) {
            Ok(()) => {
                let plan = self.plan();
                let node = &mut self.nodes[at];
                node.removed.remove(&action.shard_id);
                if moves::is_primary(&plan, &node.lease.node_id, &action.shard_id) {
                    self.take_the_lead(at, &action.shard_id);
                }
                self.take_what_is_due(at, &plan);
            }
            Err(error) => self.tell(format!("[{}],", error.message())),
        }
    }

    /// What the node completes `action` with, once it has the last rows.
    fn copy(&mut self, at: usize, action: &PlacementAction) -> Option<Vec<ShardReplicaState>> {
        let node_id = self.nodes[at].lease.node_id.clone();
        let (from, shard_id) = (&action.source_node_id, &action.shard_id);
        if moves::is_primary(&self.plan(), &node_id, shard_id) {
            return self.complete_as_primary(at, action);
        }
        let is_its_own = self.nodes[at].is_configured(shard_id);
        if *from == node_id || is_its_own || self.nodes[at].is_closed(shard_id) {
            return None;
        }
        if self.begins_anew(at, action)? {
            return None;
        }
        self.catch_up(at, action)?;
        self.tell(format!("{node_id} copies {shard_id},"));
        self.tally.copies += 1;
        *self.copied.entry((node_id, shard_id.clone())).or_default() += 1;
        self.report(at);
        self.with_the_last_rows(at, action)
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
                addr: addr(&self.nodes[at].lease.node_id, &name),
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
        let node = &self.nodes[at];
        if is_primary || node.is_closed(&action.shard_id) || node.is_configured(&action.shard_id) {
            return None;
        }
        self.assert_moved_with_all(&node_id, &action.shard_id);
        if let Some(removed) = self.nodes[at].disk.remove(&action.shard_id) {
            self.nodes[at].removed.insert(action.shard_id.clone());
            self.nodes[at].writes.remove(&action.shard_id);
            let grants = &mut self.nodes[at].lease.write_grants;
            grants.retain(|grant| grant.shard_id != action.shard_id);
            self.tell(format!("{node_id} removes {},", action.shard_id));
            assert!(
                !removed.ready || self.is_on_disk(removed.hash_lo, removed.hash_hi),
                "{node_id} has removed the last copy of {} ({})\n{}\n{:?}",
                action.shard_id,
                action.reason,
                self.told,
                plan.replicas
            );
            match self.split_sources.contains(&action.shard_id) {
                true => self.tally.leftovers_removed += 1,
                false => self.tally.replaced_removed += 1,
            }
        }
        Some(Vec::new())
    }
}

/// Where the log of a node that takes a shard over stands then: it names there the
/// log it followed, and holds no client record past it until one comes.
pub(super) const LEAD_RECORDS: u64 = 1;

impl Cluster {
    /// Whether a copy of `shard_id` that the plane has a record of, on any node and
    /// removed or not, took the shard over and wrote no record since, while the plane
    /// keeps no proof of what it held then (`StoredReplica::took_over`): its copy was
    /// not confirmed in the log it followed when it first reported as primary, or it
    /// took over from a copy that had taken over in turn. Or the
    /// copy said it was quiet no more with no record since: a first write that the
    /// plane may not have heard of, or that the node did not live to store, also
    /// when that log was compacted or copied as an image since. Each
    /// time a check lets a shard wait for this, it counts, and the seed says how often.
    pub(super) fn waits_for_an_unproven_takeover(&self, shard_id: &str) -> bool {
        let state = self.plane.lock_state().unwrap();
        let unproven = |copy: &&crate::control_plane::state::StoredReplica| {
            let position = copy.log_position.as_ref();
            let led = position.filter(|position| {
                position.log_id.contains("-led-by-") && position.clock == LEAD_RECORDS
            });
            // A proof of a takeover from another copy that took over names the log
            // of that one alone: a copy in the log before it cannot use it.
            let of_a_takeover = |kept: &crate::control_plane::took_over::StoredTakeover| {
                kept.followed.log_id.contains("-led-by-")
            };
            led.is_some_and(|position| match position.quiet_since {
                Some(_) => copy.took_over.as_ref().is_none_or(of_a_takeover),
                None => true,
            })
        };
        // The same, after the log that took over was compacted, or copied as an image
        // of that compaction, with no record since: the compaction is quiet only
        // where the log before was.
        let unproven_compaction = |copy: &&crate::control_plane::state::StoredReplica| {
            let position = copy.log_position.as_ref().filter(|it| it.clock == 0);
            position.is_some_and(|position| {
                let from = position.made_from.as_ref().filter(|from| {
                    from.log_id.contains("-led-by-") && from.end_clock == LEAD_RECORDS
                });
                from.is_some_and(|from| {
                    from.quiet_since.is_none() || position.quiet_since.is_none()
                })
            })
        };
        let mut copies = (state.replicas.values()).filter(|copy| copy.shard_id == shard_id);
        let waits = copies.any(|copy| unproven(&copy) || unproven_compaction(&copy));
        let counted = &self.waited_for_an_unproven_takeover;
        counted.set(counted.get() + u64::from(waits));
        waits
    }

    /// Whether a ready copy of the shard of `primary`, on a node that is there, stands in
    /// a log that the primary took in, past the end it took in: the plane then waits,
    /// though what the copy holds past that end was never the primary's. Each time
    /// a check lets a shard wait for this, it counts, and the seed says how often.
    pub(super) fn waits_past_the_takeover(
        &self,
        primary: &ShardReplicaState,
        plan: &crate::pb::ClusterPlan,
    ) -> bool {
        let Some(target) = primary.log_position.as_ref() else {
            return false;
        };
        let is_here = |node_id: &str| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == node_id);
            node.is_some_and(|node| node.state() == crate::pb::ClusterNodeState::Active)
        };
        let past = |copy: &&ShardReplicaState| {
            let position = copy.log_position.as_ref();
            position.is_some_and(|position| {
                let took_in = target.took_in.iter();
                took_in
                    .into_iter()
                    .any(|it| it.log_id == position.log_id && it.end_clock < position.clock)
            })
        };
        let mut copies = plan.replicas.iter().filter(|copy| {
            copy.shard_id == primary.shard_id && copy.ready && is_here(&copy.node_id)
        });
        let waits = copies.any(|copy| past(&copy));
        let counted = &self.waited_past_the_takeover;
        counted.set(counted.get() + u64::from(waits));
        waits
    }

    /// The copy on node `at` leads `shard_id` from now on. A copy of another node that
    /// did not lead before starts a log of its own, which names the log that it read
    /// through where it stood, as a node that takes a shard over does: a copy of the
    /// earlier primary further along that log has records this one lacks. The first
    /// primary of a shard leads in the log that it began with.
    pub(super) fn take_the_lead(&mut self, at: usize, shard_id: &str) {
        let node = &mut self.nodes[at];
        let node_id = node.lease.node_id.clone();
        let writes = node.writes.entry(shard_id.to_string()).or_default();
        if !writes.leads && writes.from.is_some() {
            let held = node.disk.get_mut(shard_id);
            if let Some(position) = held.and_then(|held| held.log_position.as_mut()) {
                position.took_in.push(crate::pb::LogEnd {
                    log_id: std::mem::take(&mut position.log_id),
                    end_clock: position.clock,
                });
                // Named apart from the names of shards, so each seed plays as before.
                let log_id = format!("log-{shard_id}-led-by-{node_id}-{}", position.took_in.len());
                (position.log_id, position.clock) = (log_id, LEAD_RECORDS);
                // A takeover writes no client record (`WalWriter::quiet_since`).
                position.quiet_since = Some(LEAD_RECORDS);
                writes.held = true;
            }
        }
        writes.lead();
    }
}
