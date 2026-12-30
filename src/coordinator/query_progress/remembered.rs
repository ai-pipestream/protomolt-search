//! The version remembered of a shard, for a request whose filter rules the
//! shard out: which one it is, and when it is forgotten.

use super::*;
use crate::stats_cache::HeldCounts;

impl CoordinatorServiceImpl {
    /// Whether this request asks `shard` nothing it can do without: its filter
    /// rules the shard out, and the shard was silent or away at the pin. Each
    /// call would wait for it anew.
    pub(in crate::coordinator) fn leaves_alone(&self, shard: usize) -> bool {
        !self.asks_every_shard
            && self.rules_out(shard)
            && self
                .unheard
                .as_ref()
                .is_some_and(|unheard| unheard[shard].is_some())
    }

    /// The counts this request keeps of a shard that was silent at the pin. The
    /// shard may tell its version later in the request, and is then no longer
    /// remembered at the pinned one.
    pub(in crate::coordinator) fn kept_counts(&self, shard: usize) -> Option<&HeldCounts> {
        self.unheard.as_ref()?.get(shard)?.as_ref()
    }

    /// What is remembered of `shard`, which is silent, to pin it at: its counts,
    /// with `claim` made theirs. The shard may have told its version while this
    /// request waited for it, so `claim` may no longer be the one remembered.
    pub(super) fn remembered_counts(&self, shard: usize, claim: &mut StatsClaim) -> HeldCounts {
        if let Some(kept) = self.kept_counts(shard) {
            return kept.clone();
        }
        let kept = self.stats_cache.held(shard);
        let counted = kept.claim().map(StatsClaim::naming);
        if let Some(now) = counted.or_else(|| self.stats_cache.last_version(shard)) {
            *claim = now;
        }
        kept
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

    /// The answer of `read`, the version of the shard at `addr`, within the
    /// version check timeout, and within `at_most` when that is shorter. One
    /// that comes later goes to `heard`.
    pub(crate) fn version_in_time<T: Send + 'static>(
        &self,
        addr: &str,
        at_most: Option<Duration>,
        read: impl std::future::Future<Output = T> + Send + 'static,
        heard: impl FnOnce(T) + Send + 'static,
    ) -> impl std::future::Future<Output = Option<T>> + Send + 'static {
        let (late, addr) = (self.late_versions.clone(), addr.to_string());
        let limit = self.limits.version_check_timeout;
        let wait = at_most.map_or(limit, |at_most| limit.min(at_most));
        async move { late.within(&addr, wait, read, heard).await }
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
        let whole = self.known_left_out(shard).is_empty();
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A read that began before a compaction tells the version from before it,
    /// after another read told the one since. The later one stays remembered.
    #[test]
    fn a_version_told_late_does_not_replace_one_that_was_noted_meanwhile() {
        let told = |lifetime: u8, stats_epoch| crate::pb::TermStatsResponse {
            stats_epoch,
            stats_incarnation: vec![lifetime; 32],
            ..Default::default()
        };
        let claim = |told: &crate::pb::TermStatsResponse| StatsClaim::just_read(told).unwrap();
        let (asked, before, compacted) = (told(1, 4), told(1, 5), told(2, 1));
        let coordinator = CoordinatorServiceImpl::new(vec!["http://a".into()]);
        let cache = &coordinator.stats_cache;
        cache.note_version(0, claim(&asked));
        let first = coordinator.late_version(0, claim(&asked));
        let second = coordinator.late_version(0, claim(&asked));
        first(Ok(compacted.clone()));
        assert_eq!(cache.last_version(0), Some(claim(&compacted)));
        second(Ok(before));
        assert_eq!(cache.last_version(0), Some(claim(&compacted)));
    }
}
