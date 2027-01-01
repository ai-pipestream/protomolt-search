//! Shards that move to another node while clients write to them.

use super::late::Said;
use super::*;
use crate::node_agent::moves::closes_for;
use crate::pb::LogOrigin;

/// The writes that a copy has.
#[derive(Clone, Default)]
pub(super) struct Writes {
    /// Each under the id that it has as a row.
    pub(super) all: Vec<usize>,
    /// The number of its log. An image and a compaction begin the next one.
    pub(super) log: usize,
    /// How far it has read which log of which node.
    pub(super) from: Option<(String, usize, usize)>,
    /// It was the primary since its last image.
    pub(super) leads: bool,
    /// Its node knows that another one has the primary, and takes nothing from
    /// clients.
    pub(super) follows: bool,
    /// Its node turned an image down for rows that the source lacks
    /// (`PlacedShard::keeps_its_rows`), until one goes in.
    pub(super) kept: bool,
    /// Its log took the shard over and may have been reported quiet, and the
    /// plane has not heard of a write since (`WalWriter::hold_for_the_plane`).
    pub(super) held: bool,
    /// It read records of its source beyond the place its last round noted
    /// (`cut_off::cut_off_round`).
    pub(super) past: bool,
}

impl Writes {
    /// Whether the node reports the copy as ready, as `replica_state` does: not
    /// one that its node keeps from an image.
    pub(super) fn may_be_ready(&self) -> bool {
        !self.kept
    }
}

impl Writes {
    fn goes_on_from(&self, node_id: &str, log: usize) -> bool {
        let from = self.from.as_ref();
        !self.leads && from.is_some_and(|(node, read, _)| node == node_id && *read == log)
    }

    /// What the log of `source` has since is played again. A row whose id is
    /// taken here is taken for one that came before.
    fn play(&mut self, source: &Writes) {
        let read = self.from.as_ref().map_or(0, |(_, _, read)| *read);
        let next = read.max(self.all.len());
        self.all.extend(source.all.iter().skip(next));
    }

    pub(super) fn lead(&mut self) {
        (self.leads, self.follows) = (true, false);
    }
}

impl Cluster {
    /// A client writes to where a route leads, or has led once, if the node takes
    /// it.
    pub(super) fn write(&mut self, dice: &mut Dice) {
        let plan = self.plan();
        for route in &plan.topology {
            let leads = |one: &&ShardReplicaState| {
                one.addr == route.addr
                    && (one.hash_lo, one.hash_hi) == (route.hash_lo, route.hash_hi)
            };
            let copy = plan.replicas.iter().find(leads);
            let led_to = copy.map(|copy| (copy.node_id.clone(), copy.shard_id.clone()));
            self.led_to.extend(led_to);
        }
        let led_to = self.led_to.iter().filter(|(node_id, shard_id)| {
            let mut nodes = self.nodes.iter();
            let node = nodes.find(|one| one.lease.node_id == *node_id);
            node.is_some_and(|node| {
                let held = node.disk.get(shard_id);
                let writes = node.writes.get(shard_id);
                node.reach != Reach::Nobody
                    && held.is_some_and(takes_a_write)
                    && node.may_write(shard_id, self.now)
                    && !writes.is_some_and(|writes| writes.follows)
            })
        });
        let mut led_to: Vec<_> = led_to.cloned().collect();
        if led_to.is_empty() {
            return;
        }
        let (node_id, shard_id) = led_to.remove(dice.below(led_to.len()));
        self.write_to(&node_id, &shard_id);
    }

    /// A client writes to the copy of `shard_id` at `node_id`, which takes writes.
    pub(super) fn write_to(&mut self, node_id: &str, shard_id: &str) {
        self.named += 1;
        let written = self.named;
        let Some(at) = self.first_write_heard(node_id, shard_id) else {
            return;
        };
        let node = &mut self.nodes[at];
        // One that the plane counts without a split, a record further in the log.
        let held = node.disk.get_mut(shard_id).unwrap();
        held.tombstones += 1;
        if let Some(position) = held.log_position.as_mut() {
            position.clock += 1;
            // A record that changes the shard ends where the log was quiet.
            position.quiet_since = None;
        }
        let writes = node.writes.entry(shard_id.to_string()).or_default();
        writes.all.push(written);
        self.had.note(node_id, shard_id, &writes.all);
        self.tell(format!("{shard_id} of {node_id} takes a write,"));
    }

    /// Someone compacts a shard on the node that takes writes.
    pub(super) fn compact(&mut self, at: usize, dice: &mut Dice) {
        let node = &self.nodes[at];
        let mut open: Vec<_> = node.disk.values().filter(|it| takes_a_write(it)).collect();
        if open.is_empty() {
            return;
        }
        let shard_id = open.remove(dice.below(open.len())).shard_id.clone();
        self.compact_shard(at, &shard_id);
    }

    /// The node at `at` compacts its copy of `shard_id`.
    pub(super) fn compact_shard(&mut self, at: usize, shard_id: &str) {
        let plan = self.plan();
        let node = &mut self.nodes[at];
        self.named += 1;
        // A compaction starts another log on the node, so a copy made from this
        // one cannot go on from the log before. Only a primary reports the new
        // log: a replica's node reports its cursor in the primary's log
        // (`log_position_of` in the node agent), which a compaction there leaves
        // alone. In the node a replica compacts only when its image had no rows
        // (a source whose rows were all deleted and compacted away: an export
        // needs a catalog, so a shard that never sealed a row gives no image);
        // the preflight turns down one whose log lacks the rows of its image. A copy made from a replica that could not
        // compact then takes a whole image here, with the same rows.
        let leads = is_primary(&plan, &node.lease.node_id, shard_id);
        node.writes.entry(shard_id.to_string()).or_default().log = self.named;
        let held = node.disk.get_mut(shard_id).unwrap();
        if let Some(position) = held.log_position.as_mut().filter(|_| leads) {
            let compacted = crate::pb::LogEnd {
                log_id: position.log_id.clone(),
                end_clock: position.clock,
            };
            // One that has taken nothing since the last one keeps where that is
            // from, as `WalWriter::origin_at` does.
            let unchanged = position.made_from.clone();
            let unchanged = unchanged.filter(|from| from.clock == Some(position.clock));
            // The identities the log had before a restart go with it, in where the
            // new one is from and among what it took in (`passed_through`).
            let earlier = std::mem::take(&mut position.earlier);
            position.made_from = unchanged.or(Some(LogOrigin {
                wal_generation: position.wal_generation,
                log_id: std::mem::take(&mut position.log_id),
                end_clock: Some(position.clock),
                clock: Some(0),
                earlier: earlier.clone(),
                quiet_since: position.quiet_since,
            }));
            // It names the logs it took in and the one it compacted, as
            // `shadow::tail` does, so a copy from before an earlier compaction
            // stays comparable after the next one.
            position.took_in.extend(earlier);
            position.took_in.push(compacted);
            (position.log_id, position.clock) = (format!("log-{shard_id}-{}", self.named), 0);
            // The new log holds no record past where it took the old one over, and
            // is quiet there only if the old one was (`WalWriter::quiet_since`).
            let source_quiet =
                (position.made_from.as_ref()).is_some_and(|from| from.quiet_since.is_some());
            position.quiet_since = source_quiet.then_some(0);
        }
        let told = format!("{} compacts {shard_id},", node.lease.node_id);
        self.tell(told);
    }

    /// The disk of the node is nearly full, or it has room again.
    pub(super) fn fill_the_disk(&mut self, at: usize) {
        if self.nodes[at].reach != Reach::Everyone {
            return;
        }
        let lease = &self.nodes[at].lease;
        let plan = self.plan();
        let mut nodes = plan.nodes.iter();
        let node = nodes.find(|node| node.node_id == lease.node_id);
        let capacity = node.and_then(|node| node.capacity.clone()).unwrap();
        let used_disk_bytes = capacity.disk_bytes * 9 / 10 - capacity.used_disk_bytes;
        let told = format!("{} has {used_disk_bytes} bytes,", lease.node_id);
        self.tell(told);
        let capacity = NodeCapacity {
            used_disk_bytes,
            ..capacity
        };
        self.renew(at, Some(capacity));
    }

    /// The node stops taking writes for each shard that another one has caught up
    /// with, or taken over, as far as `plan` knows. It takes them again when the
    /// plane agrees that nobody does.
    pub(super) fn settle_moves(&mut self, at: usize, plan: &ClusterPlan) {
        self.take_what_is_due(at, plan);
        let lease = self.nodes[at].lease.clone();
        let node_id = &lease.node_id;
        let shard_ids: Vec<String> = self.nodes[at].disk.keys().cloned().collect();
        for shard_id in shard_ids {
            let held = self.nodes[at].disk.get_mut(&shard_id).unwrap();
            if !held.closed.is_empty() {
                continue;
            }
            if let Some(action) = closes_for(node_id, &shard_id, plan) {
                held.closed_for = action.action_id;
                let told = format!(
                    "{shard_id} of {node_id} is closed for {},",
                    action.action_id
                );
                self.tell(told);
                if action.kind() == PlacementActionKind::CopyReplica {
                    self.report(at);
                }
                continue;
            }
            let closed_for = held.closed_for;
            let writes = self.nodes[at].writes.entry(shard_id.clone()).or_default();
            if !is_primary(plan, node_id, &shard_id) {
                writes.follows = on_record(plan, node_id, &shard_id).is_some();
                // A copy that follows waits for nothing (`follow_a_primary`).
                writes.held &= !writes.follows;
                continue;
            }
            if closed_for == 0 {
                self.take_the_lead(at, &shard_id);
                continue;
            }
            let opened = ReportShardRequest {
                collection: String::new(),
                node_id: node_id.clone(),
                lease_token: lease.lease_token,
                number: next_number(),
                replica: Some(ShardReplicaState {
                    closed_for: 0,
                    role: ShardReplicaRole::Primary as i32,
                    ..self.nodes[at].disk[&shard_id].clone()
                }),
            };
            match self.say(Said::Report(Box::new(opened))) {
                Ok(()) => {
                    let node = &mut self.nodes[at];
                    node.disk.get_mut(&shard_id).unwrap().closed_for = 0;
                    self.take_the_lead(at, &shard_id);
                    self.tell(format!("{shard_id} of {node_id} is open again,"));
                    self.tally.opened_again += 1;
                }
                Err(error) => {
                    self.tell(format!("[{}],", error.message()));
                    let has_moved = error.message().contains("has moved away");
                    self.tally.stayed_closed += u64::from(has_moved);
                }
            }
        }
    }

    /// The node that takes a shard over from this one is away until its lease has
    /// ended. It is back and goes on before this one goes by the plan of then.
    pub(super) fn the_new_node_is_away(&mut self, at: usize, dice: &mut Dice) {
        let plan = self.plan();
        let closed = self.nodes[at].disk.values().map(|held| held.closed_for);
        let closed: BTreeSet<_> = closed.filter(|&action| action != 0).collect();
        let mut moves = plan.actions.iter();
        let Some(under_way) = moves.find(|one| closed.contains(&one.action_id)) else {
            return;
        };
        let mut nodes = self.nodes.iter();
        let is_new = |one: &Node| one.lease.node_id == under_way.target_node_id;
        let Some(new) = nodes.position(is_new).filter(|&new| new != at) else {
            return;
        };
        self.reach(new, Reach::Nodes);
        self.pass(LONG);
        while self.nodes[at].reach == Reach::Everyone && self.nodes[at].seen.is_none() {
            self.work(at, dice);
        }
        self.the_others_go_on(at, dice);
        self.work(at, dice);
    }

    /// The copy that a node is to go by, while anybody can read it.
    fn source_of(&self, action: &PlacementAction) -> Option<(&ShardReplicaState, Writes)> {
        let mut nodes = self.nodes.iter();
        let source = nodes.find(|one| one.lease.node_id == action.source_node_id)?;
        let held = source.disk.get(&action.shard_id);
        let held = held.filter(|held| held.ready && source.reach != Reach::Nobody)?;
        let writes = source.writes.get(&action.shard_id).cloned();
        Some((held, writes.unwrap_or_default()))
    }

    /// Whether the node needs another image, because the log that its copy goes by
    /// has ended. It says so before it gets that, which can take long. `None` when
    /// it can't ask the source.
    pub(super) fn begins_anew(&mut self, at: usize, action: &PlacementAction) -> Option<bool> {
        let (from, shard_id) = (&action.source_node_id, &action.shard_id);
        let log = self.source_of(action)?.1.log;
        let node = &mut self.nodes[at];
        let writes = node.writes.get(shard_id);
        let goes_on = writes.is_some_and(|writes| writes.goes_on_from(from, log));
        let held = node.disk.get_mut(shard_id);
        let Some(held) = held.filter(|held| held.asks_to_close_for != 0 && !goes_on) else {
            return Some(false);
        };
        held.asks_to_close_for = 0;
        self.report(at);
        self.tally.began_anew += 1;
        Some(true)
    }

    /// The copy on the node has what the source of `action` has now, or cannot get
    /// it with the log alone.
    pub(super) fn catch_up(
        &mut self,
        at: usize,
        action: &PlacementAction,
    ) -> Option<ShardReplicaState> {
        let (from, shard_id) = (&action.source_node_id, &action.shard_id);
        let (held, source) = self.source_of(action)?;
        let copied = ShardReplicaState {
            addr: work::addr(&self.nodes[at].lease.node_id, shard_id),
            role: ShardReplicaRole::Replica as i32,
            closed_for: 0,
            asks_to_close_for: action.action_id,
            configured: false,
            ..held.clone()
        };
        // A copy that follows names where it stands in its source's log, and claims
        // no clock of a log of its own (`PlacedShard::cursor`).
        let mut copied = copied;
        if let Some(position) = copied.log_position.as_mut() {
            position.quiet_since = None;
        }
        // A copy made again from an image follows another log.
        self.named += 1;
        let fresh = self.named;
        let here = self.writes_of(at, shard_id);
        if !here.goes_on_from(from, source.log) {
            // The node's last check (`node_agent::overwrite`): a copy that led, or
            // followed another node, takes the image only if it lacks nothing of
            // it. The plane here cannot see that, since every copy of a shard
            // numbers one log, so the rows stand in for the logs.
            let follows_the_source =
                !here.leads && here.from.as_ref().is_some_and(|it| it.0 == *from);
            if !follows_the_source && here.all.iter().any(|row| !source.all.contains(row)) {
                self.tally.kept_by_the_node += 1;
                let node = &mut self.nodes[at];
                node.writes.entry(shard_id.clone()).or_default().kept = true;
                return None;
            }
            self.assert_no_image_replaces_the_only_copy(at, shard_id, &source);
        }
        let node = &mut self.nodes[at];
        node.removed.remove(shard_id);
        node.disk.insert(shard_id.clone(), copied.clone());
        let writes = node.writes.entry(shard_id.clone()).or_default();
        self.tally.led += u64::from(writes.leads);
        match writes.goes_on_from(from, source.log) {
            true => writes.play(&source),
            false => {
                writes.all.clone_from(&source.all);
                writes.log = fresh;
            }
        }
        self.had.note(&node.lease.node_id, shard_id, &writes.all);
        writes.from = Some((from.clone(), source.log, source.all.len()));
        (writes.held, writes.past) = (false, false);
        (writes.leads, writes.follows, writes.kept) = (false, true, false);
        (writes.all.len() == source.all.len()).then_some(copied)
    }

    /// The plane has heard that the copy has caught up.
    pub(super) fn with_the_last_rows(
        &mut self,
        at: usize,
        action: &PlacementAction,
    ) -> Option<Vec<ShardReplicaState>> {
        let plan = self.plan();
        let mut actions = plan.actions.iter();
        let action = actions.find(|one| one.action_id == action.action_id)?;
        if is_primary(&plan, &self.nodes[at].lease.node_id, &action.shard_id) {
            return self.complete_as_primary(at, action);
        }
        if !is_let_go(action, &plan) {
            return None;
        }
        self.catch_up(at, action).map(|copied| vec![copied])
    }

    /// What the node completes `action` with when its copy is the primary by now:
    /// nothing while the old one has a write that it lacks.
    pub(super) fn complete_as_primary(
        &self,
        at: usize,
        action: &PlacementAction,
    ) -> Option<Vec<ShardReplicaState>> {
        if !is_let_go(action, &self.plan()) {
            return None;
        }
        let (_, source) = self.source_of(action)?;
        let node = &self.nodes[at];
        let held = node.disk.get(&action.shard_id).filter(|held| held.ready)?;
        let read = node.writes.get(&action.shard_id)?.from.clone();
        let all = (action.source_node_id.clone(), source.log, source.all.len());
        (read == Some(all)).then(|| {
            vec![ShardReplicaState {
                role: ShardReplicaRole::Replica as i32,
                ..held.clone()
            }]
        })
    }

    /// The plane has taken the copy of `action` for complete.
    pub(super) fn check_the_move(&mut self, by: &str, action: &PlacementAction) {
        if action.kind() != PlacementActionKind::CopyReplica || !action.hands_over {
            return;
        }
        let (from, shard_id) = (action.source_node_id.clone(), action.shard_id.clone());
        if is_primary(&self.plan(), by, &shard_id) {
            self.tell(format!("{by} takes {shard_id} over from {from},"));
            let old = (shard_id.clone(), from.clone());
            self.moved.insert(old, by.to_string());
            self.is_not_missed(&from, &shard_id);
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
        let writes_on = |node_id: &str| self.writes_on(node_id, shard_id);
        let is_open = |one: &&Node| one.lease.node_id == *to && one.disk.contains_key(shard_id);
        if !is_primary(&self.plan(), to, shard_id) || !self.nodes.iter().any(|it| is_open(&it)) {
            return;
        }
        assert!(
            writes_on(to).is_superset(&writes_on(from)),
            "{to} lacks a write of {shard_id} that {from} took\n{}",
            self.told
        );
    }

    /// A node that is to be emptied has the primary of a shard only while no other
    /// one can take it.
    pub(super) fn assert_emptied(&self) {
        let plan = self.plan();
        let with = |state: ClusterNodeState| {
            let nodes = plan.nodes.iter().filter(move |node| node.state() == state);
            nodes.map(|node| &node.node_id)
        };
        for primary in plan.replicas.iter().filter(|it| it.ready) {
            let is_left = with(ClusterNodeState::Draining).any(|node| *node == primary.node_id)
                && primary.role() == ShardReplicaRole::Primary;
            let is_free = |node_id: &&String| {
                let copy = on_record(&plan, node_id, &primary.shard_id);
                copy.is_none_or(|copy| copy.closed.is_empty() && !copy.configured)
            };
            let free = with(ClusterNodeState::Active).find(is_free);
            assert!(
                !is_left || free.is_none(),
                "{} is still on {}, and {free:?} is free\n{}\n{:?}\n{:?}",
                primary.shard_id,
                primary.node_id,
                self.told,
                plan.actions,
                plan.refused_actions
            );
        }
    }

    /// The writes of `shard_id` that the node at `at` has, as a copy that has none yet.
    fn writes_of(&self, at: usize, shard_id: &str) -> Writes {
        let writes = self.nodes[at].writes.get(shard_id);
        writes.cloned().unwrap_or_default()
    }

    /// An image of `source` goes over the copy at `at`: no row that it has goes with
    /// the image unless the source or another node has it too.
    fn assert_no_image_replaces_the_only_copy(
        &mut self,
        at: usize,
        shard_id: &str,
        source: &Writes,
    ) {
        let node_id = self.nodes[at].lease.node_id.clone();
        let mut only_here = self.writes_on(&node_id, shard_id);
        only_here.retain(|row| !source.all.contains(row));
        for other in self.nodes.iter().filter(|one| one.lease.node_id != node_id) {
            let others = self.writes_on(&other.lease.node_id, shard_id);
            only_here.retain(|row| !others.contains(row));
        }
        self.tally.replaced_only_here += only_here.len() as u64;
        assert!(
            only_here.is_empty(),
            "an image of {shard_id} went over rows {only_here:?} that only {node_id} had\n{}",
            self.told
        );
    }

    /// The writes of `shard_id` on the node now.
    pub(super) fn writes_on(&self, node_id: &str, shard_id: &str) -> BTreeSet<usize> {
        let mut nodes = self.nodes.iter();
        let node = nodes.find(|one| one.lease.node_id == node_id);
        let writes = node.and_then(|one| one.writes.get(shard_id));
        let all = writes.map(|writes| writes.all.iter().copied());
        all.into_iter().flatten().collect()
    }

    /// The writes of `shard_id` that the node took: those on it now, and the
    /// last it had, which went with it if it was lost or lost its disk.
    pub(super) fn acknowledged(&self, node_id: &str, shard_id: &str) -> BTreeSet<usize> {
        let mut writes = self.writes_on(node_id, shard_id);
        writes.extend(self.had.by_node(node_id, shard_id));
        writes
    }

    /// Every shard that a node there can serve takes writes.
    pub(super) fn assert_writes_go_on(&self) {
        let plan = self.plan();
        let is_active = |copy: &ShardReplicaState| {
            let mut nodes = plan.nodes.iter();
            let node = nodes.find(|node| node.node_id == copy.node_id);
            node.is_some_and(|node| node.state() == ClusterNodeState::Active)
        };
        for copy in plan.replicas.iter().filter(|it| it.ready && is_active(it)) {
            let mut copies = plan.replicas.iter();
            let primary = copies
                .find(|it| it.shard_id == copy.shard_id && it.role() == ShardReplicaRole::Primary);
            if primary.is_some_and(|it| !it.closed.is_empty() || it.ready && it.closed_for == 0) {
                continue;
            }
            // Nobody writes to the shard: that is right only when the copy
            // lacks a write its primary took, and the plan says so.
            let lacks = primary.is_some_and(|primary| {
                let acknowledged = self.acknowledged(&primary.node_id, &copy.shard_id);
                !self
                    .writes_on(&copy.node_id, &copy.shard_id)
                    .is_superset(&acknowledged)
            });
            let named = plan.refused_actions.iter().any(|refused| {
                refused.shard_id == copy.shard_id
                    && refused.kind() == PlacementActionKind::PromoteReplica
            });
            // A copy stands past where the lost primary took its log in, or one took
            // over with no proof the plane kept, and the plane waits.
            let past = primary.is_some_and(|it| self.waits_past_the_takeover(it, &plan));
            let waits = !lacks && (past || self.waits_for_an_unproven_takeover(&copy.shard_id));
            assert!(
                named && (lacks || waits),
                "nobody can write to {}, although {} has it (lacks a write: {lacks}, \
                 refusal named: {named}): {primary:?}\n{}\n{:?}",
                copy.shard_id,
                copy.node_id,
                self.told,
                plan.refused_actions
            );
        }
    }
}

/// The plane's record of the copy on that node.
fn on_record<'a>(
    plan: &'a ClusterPlan,
    node_id: &str,
    shard_id: &str,
) -> Option<&'a ShardReplicaState> {
    let mut copies = plan.replicas.iter();
    copies.find(|one| one.shard_id == shard_id && one.node_id == node_id)
}

pub(super) fn is_primary(plan: &ClusterPlan, node_id: &str, shard_id: &str) -> bool {
    let record = on_record(plan, node_id, shard_id);
    record.is_some_and(|one| one.role() == ShardReplicaRole::Primary)
}

pub(super) fn takes_a_write(held: &ShardReplicaState) -> bool {
    held.ready && held.closed_for == 0 && held.tombstones < held.rows
}

/// Whether the copy on the source of `action` stays, or takes no more writes.
fn is_let_go(action: &PlacementAction, plan: &ClusterPlan) -> bool {
    let mut copies = plan.replicas.iter();
    !action.hands_over
        || copies.any(|copy| {
            copy.shard_id == action.shard_id
                && copy.node_id == action.source_node_id
                && copy.closed_for == action.action_id
        })
}
