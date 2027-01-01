//! A round of a copy that follows ends after it applied records of its source and
//! before it noted where it stands (`PlacedShard::cursor`). The copy states the
//! further place it holds every record up to (`FurtherPlace`), and names that place
//! when it takes the shard over, though it still reads on from its noted one. A copy
//! at the noted place lacks those records, so no proof may let it take the shard
//! over from this one.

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
        let Some(stated) = source
            .disk
            .get(&shard_id)
            .and_then(|it| it.log_position.clone())
        else {
            return;
        };
        let Some(source) = source.writes.get(&shard_id).filter(|it| it.log == log) else {
            return;
        };
        // Only where the copy stands in the source's log with as many records between
        // the two places as writes: then the further place is a clock of that log.
        let here = node.disk[&shard_id].log_position.as_ref();
        let behind = source.all.len().saturating_sub(read) as u64;
        let aligned = here.is_some_and(|here| {
            here.log_id == stated.log_id && here.clock + behind == stated.clock
        });
        if !aligned {
            return;
        }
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
        self.had.note(&node_id, &shard_id, &writes.all);
        let held = node.disk.get_mut(&shard_id).unwrap();
        held.tombstones += taken as u64;
        held.log_position.as_mut().unwrap().clock += taken as u64;
        self.tell(format!(
            "{node_id} reads {taken} of {shard_id} in a round cut off,"
        ));
    }
}
