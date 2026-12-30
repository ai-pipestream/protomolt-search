//! The version remembered of a shard, for a request whose filter rules the
//! shard out: which one it is, and when it is forgotten.

use super::*;

impl CoordinatorServiceImpl {
    /// Whether this request asks `shard` nothing it can do without: its filter
    /// rules the shard out, and the shard was silent or away at the pin. Each
    /// call would wait for it anew.
    pub(in crate::coordinator) fn leaves_alone(&self, shard: usize) -> bool {
        self.rules_out(shard) && self.unheard.as_ref().is_some_and(|unheard| unheard[shard])
    }

    /// For each shard that `mask` rules out, the version of the statistics
    /// remembered of it, or else the last one read: that serves a request which
    /// takes no statistics.
    pub(super) fn remembered_versions(
        &self,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Vec<Option<StatsClaim>> {
        let skipped = |shard: &usize| mask.is_some_and(|mask| mask.skipped[*shard]);
        let held = |shard| {
            let counted = self.stats_cache.claim(shard).map(StatsClaim::naming);
            counted.or_else(|| self.stats_cache.last_version(shard))
        };
        let shards = 0..self.node_addrs.len();
        shards
            .map(|shard| Some(shard).filter(skipped).and_then(held))
            .collect()
    }

    /// What to do with the version of `shard` that comes too late for the
    /// search under `claim`: forget the one it proves out of date, and note it
    /// for the next search.
    pub(super) fn late_version(
        &self,
        shard: usize,
        claim: StatsClaim,
    ) -> impl FnOnce(Result<crate::pb::TermStatsResponse, Status>) + Send + 'static {
        let cache = Arc::clone(&self.stats_cache);
        let whole = self.left_out(shard).is_empty();
        move |answer| {
            let now = answer.and_then(|stats| StatsClaim::just_read(&stats));
            if let Some(now) = now.ok().filter(|now| *now != claim) {
                match whole {
                    true => cache.told_late(shard, claim, now),
                    false => cache.outdated(shard, claim),
                }
            }
        }
    }
}
