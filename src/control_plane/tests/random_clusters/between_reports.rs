//! A primary that changes between two of its reports: it starts again with its
//! disk, clients write to it, and it compacts, once or twice with writes in
//! between. The plane hears only the last of it. None of it is a takeover, so no
//! copy behind those writes may take the shard over by a proof of one.

use super::moves::{is_primary, takes_a_write};
use super::*;
use crate::pb::LogEnd;

impl Cluster {
    pub(super) fn change_between_reports(&mut self, at: usize, dice: &mut Dice) {
        let plan = self.plan();
        let node = &self.nodes[at];
        let open = node.disk.values().filter(|held| {
            let follows = node.writes.get(&held.shard_id).is_some_and(|it| it.follows);
            takes_a_write(held)
                && !follows
                && is_primary(&plan, &node.lease.node_id, &held.shard_id)
        });
        let mut open: Vec<String> = open.map(|held| held.shard_id.clone()).collect();
        if open.is_empty() {
            return;
        }
        let shard_id = open.remove(dice.below(open.len()));
        if dice.one_in(2) {
            self.start_with_the_disk(at);
        }
        for _ in 0..1 + dice.below(2) {
            let node = &self.nodes[at];
            let takes = node.reach != Reach::Nobody
                && node.disk.get(&shard_id).is_some_and(takes_a_write)
                && node.may_write(&shard_id, self.now);
            if takes {
                let node_id = node.lease.node_id.clone();
                self.write_to(&node_id, &shard_id);
            }
            if self.nodes[at].disk.contains_key(&shard_id) {
                self.compact_shard(at, &shard_id);
            }
        }
    }

    /// The node starts again with its disk. Each log of a primary goes on under a
    /// new identity and says nothing of being quiet (`WalManifest::renew_log_id`,
    /// `WalWriter::quiet_since`); one that took the shard over is held until the
    /// plane hears of its next write, as `go_by_grants` holds it.
    pub(super) fn start_with_the_disk(&mut self, at: usize) {
        let plan = self.plan();
        self.named += 1;
        let fresh = self.named;
        let node = &mut self.nodes[at];
        let node_id = node.lease.node_id.clone();
        for (shard_id, held) in node.disk.iter_mut() {
            let writes = node.writes.entry(shard_id.clone()).or_default();
            let leads = is_primary(&plan, &node_id, shard_id) || writes.leads;
            let Some(position) = held.log_position.as_mut().filter(|_| leads) else {
                continue;
            };
            let ended = LogEnd {
                log_id: std::mem::replace(&mut position.log_id, format!("log-{shard_id}-{fresh}")),
                end_clock: position.clock,
            };
            position.earlier.push(ended);
            position.quiet_since = None;
            writes.held |= !writes.follows && !position.took_in.is_empty();
        }
        self.start(at);
        self.tell(format!("{node_id} starts again with its disk,"));
    }
}
