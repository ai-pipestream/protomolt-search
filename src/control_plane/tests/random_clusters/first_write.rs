//! The first write of a client to a copy whose log the plane may keep as quiet
//! since a takeover: the node reports the log as no longer quiet, and takes the
//! write only once the plane has kept that report.

use super::late::Said;
use super::moves::takes_a_write;
use super::*;

impl Cluster {
    /// A primary has more rows now than one shard may have, written through
    /// its log, so a copy taken before is behind it.
    pub(super) fn grow(&mut self, dice: &mut Dice) {
        let primary = ShardReplicaRole::Primary as i32;
        let mut primaries = self.plan().replicas;
        primaries.retain(|one| one.role == primary);
        if self.tally.splits >= SPLITS || primaries.is_empty() {
            return;
        }
        let grown = primaries[dice.below(primaries.len())].clone();
        self.named += 1;
        let Some(node) = self
            .nodes
            .iter()
            .find(|one| one.lease.node_id == grown.node_id)
        else {
            return;
        };
        let follows = node
            .writes
            .get(&grown.shard_id)
            .is_some_and(|it| it.follows);
        let held = node.disk.get(&grown.shard_id);
        if !held.is_some_and(|held| takes_a_write(held) && !follows) {
            return;
        }
        let Some(at) = self.first_write_heard(&grown.node_id, &grown.shard_id) else {
            return;
        };
        let node = &mut self.nodes[at];
        let writes = node.writes.entry(grown.shard_id.clone()).or_default();
        let held = node.disk.get_mut(&grown.shard_id).unwrap();
        held.rows = SPLIT_ROWS + 1;
        if let Some(position) = held.log_position.as_mut() {
            position.clock += SPLIT_ROWS + 1;
        }
        writes.all.push(self.named);
        self.had.note(&grown.node_id, &grown.shard_id, &writes.all);
    }

    /// Where `node_id` is among the nodes, when a client write may go into its copy
    /// of `shard_id`: the plane has heard that the copy takes records again.
    pub(super) fn first_write_heard(&mut self, node_id: &str, shard_id: &str) -> Option<usize> {
        let at = self
            .nodes
            .iter()
            .position(|one| one.lease.node_id == node_id);
        let at = at.unwrap();
        self.plane_hears_of_the_write(at, shard_id).then_some(at)
    }

    /// Whether the plane has heard that the copy of `shard_id` on the node at `at`
    /// takes records again. A copy whose log the plane cannot keep as quiet needs
    /// no report.
    fn plane_hears_of_the_write(&mut self, at: usize, shard_id: &str) -> bool {
        let node = &mut self.nodes[at];
        let writes = node.writes.entry(shard_id.to_string()).or_default();
        if !writes.held {
            return true;
        }
        // From here on no report of the node says quiet, whatever comes of this.
        let held = node.disk.get_mut(shard_id).unwrap();
        if let Some(position) = held.log_position.as_mut() {
            position.quiet_since = None;
        }
        if node.reach != Reach::Everyone {
            return false;
        }
        let plan = self.plan();
        let node = &self.nodes[at];
        let held = &node.disk[shard_id];
        let is_it = |one: &&ShardReplicaState| {
            one.shard_id == shard_id && one.node_id == node.lease.node_id
        };
        let role = plan.replicas.iter().find(is_it).map(|one| one.role);
        let writes = node.writes.get(shard_id);
        let may_be_ready = writes.is_none_or(moves::Writes::may_be_ready);
        let replica = ShardReplicaState {
            role: role.unwrap_or(held.role),
            ready: held.ready && may_be_ready,
            ..held.clone()
        };
        let request = ReportShardRequest {
            collection: String::new(),
            node_id: node.lease.node_id.clone(),
            lease_token: node.lease.lease_token,
            number: next_number(),
            replica: Some(replica),
        };
        let heard = self.say(Said::Report(Box::new(request))).is_ok();
        if heard {
            self.nodes[at].writes.get_mut(shard_id).unwrap().held = false;
        }
        self.tell(format!(
            "{shard_id} of the node at {at} reports a first write: {heard},"
        ));
        heard
    }

    /// A copy that the plane makes the primary in place of another has every write
    /// that the other took: a client was told of each. `now` names the primary of
    /// each shard, and `self.led_by` the one before.
    pub(super) fn assert_promoted_with_all(&self, now: &BTreeMap<String, String>) {
        for (shard_id, node_id) in now {
            let Some(before) = self.led_by.get(shard_id).filter(|it| *it != node_id) else {
                continue;
            };
            if !self.promoted_by_a_takeover_proof(shard_id, before, node_id) {
                continue;
            }
            let took = self.acknowledged(before, shard_id);
            // What a lost node had counts: the plane can make its copy the primary.
            let has = self.acknowledged(node_id, shard_id);
            assert!(
                has.is_superset(&took),
                "{node_id} leads {shard_id} in place of {before} without the writes {:?}\n{}",
                took.difference(&has).collect::<Vec<_>>(),
                self.told
            );
        }
    }

    /// Whether the plane made `node_id` the primary of `shard_id` in place of
    /// `before` by what `before` held as it took over (`StoredReplica::took_over`):
    /// `node_id` stands in the log that `before` followed. Other promotions go by
    /// the last report of `before`, and writes after it are the documented limit of
    /// asynchronous replication.
    fn promoted_by_a_takeover_proof(&self, shard_id: &str, before: &str, node_id: &str) -> bool {
        let plan = self.plan();
        let of = |it: &&ShardReplicaState| it.shard_id == shard_id && it.node_id == node_id;
        let copy = plan.replicas.iter().find(of);
        let Some(log) = copy
            .and_then(|it| it.log_position.as_ref())
            .map(|it| &it.log_id)
        else {
            return false;
        };
        let state = self.plane.lock_state().unwrap();
        let mut copies = state.replicas.values();
        copies.any(|copy| {
            let proof = copy.took_over.as_ref();
            copy.shard_id == shard_id
                && copy.node_id == before
                && proof.is_some_and(|proof| proof.followed.log_id == *log)
        })
    }
}
