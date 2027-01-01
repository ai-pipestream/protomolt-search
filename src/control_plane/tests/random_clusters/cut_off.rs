//! A round of a copy that follows ends after it applied records of its source and
//! before it noted where it stands (`PlacedShard::cursor`): the copy holds records
//! beyond its noted place and says how many (`parts_past_position`). When it takes
//! the shard over, the log it names ends at that place, though the copy has more,
//! so no copy at that place may take the shard over from it by a proof.

use super::*;

impl Cluster {
    pub(super) fn cut_off_round(&mut self, at: usize, dice: &mut Dice) {
        let node = &self.nodes[at];
        let follows = node.writes.iter().filter_map(|(shard_id, writes)| {
            let (from, log, read) = writes.from.clone()?;
            let reads = writes.follows && !writes.leads && !writes.kept;
            reads.then_some((shard_id.clone(), from, log, read))
        });
        let follows = follows.filter(|(shard_id, ..)| node.disk.contains_key(shard_id));
        let mut follows: Vec<_> = follows.collect();
        if follows.is_empty() {
            return;
        }
        let (shard_id, from, log, read) = follows.remove(dice.below(follows.len()));
        let Some(source) = self.nodes.iter().find(|it| it.lease.node_id == from) else {
            return;
        };
        let Some(source) = source.writes.get(&shard_id).filter(|it| it.log == log) else {
            return;
        };
        let more = source.all.len().saturating_sub(read).min(4);
        if more == 0 {
            return;
        }
        let taken = 1 + dice.below(more);
        let records = source.all[read..read + taken].to_vec();
        let node = &mut self.nodes[at];
        let node_id = node.lease.node_id.clone();
        let writes = node.writes.get_mut(&shard_id).unwrap();
        writes.all.extend(records);
        writes.from = Some((from, log, read + taken));
        writes.past = true;
        self.had.note(&node_id, &shard_id, &writes.all);
        let held = node.disk.get_mut(&shard_id).unwrap();
        held.parts_past_position += taken as u64;
        self.tell(format!(
            "{node_id} reads {taken} of {shard_id} past its place,"
        ));
    }
}
