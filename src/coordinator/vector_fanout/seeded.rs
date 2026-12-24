//! The seeded cap of a vector fan-out: a first pass at a shallow depth
//! whose merged k-th best becomes the floor every shard's walk of the
//! main pass prunes under.
//!
//! The seed pass shares no floor between its shards, so each shard's
//! answer depends only on its rows and the query, and so does the cap.
//! The main pass prunes under the cap and nothing live, so its answers
//! are as deterministic as the seed's. A row the cap lets through is
//! never dropped: the seed rows join the main pass's rows before the
//! final merge, so the answer holds at least the k rows the cap was
//! measured from.

use std::collections::HashSet;

use super::*;
use crate::pb::{FloorPruneMode, QueryStage};

/// The rows each shard's seed walk returns: the ascent gate's depth for
/// the largest share any shard holds, `ceil(k p + 16 sqrt(k p (1 - p)))`,
/// within `1..=k`. A shard holding share `p` of the rows holds about
/// `k p` of the global top k, and the margin of sixteen standard
/// deviations makes a shard that holds more than its depth vanishingly
/// rare. An unknown share counts as the whole fleet.
pub(super) fn seed_depth(k: u32, shares: &[Option<u32>]) -> u32 {
    if k == 0 {
        return 0;
    }
    let ppm = shares
        .iter()
        .map(|share| share.unwrap_or(1_000_000))
        .max()
        .unwrap_or(1_000_000);
    let p = (f64::from(ppm) / 1_000_000.0).clamp(0.0, 1.0);
    let kf = f64::from(k);
    let depth = (kf * p + 16.0 * (kf * p * (1.0 - p)).sqrt()).ceil();
    (depth as u32).clamp(1, k)
}

/// The floor the merged seed rows prove: just under the k-th best of
/// them, or none when the seed found fewer than k rows.
pub(super) fn cap_of(replies: &[ShardDone], k: u32) -> Option<f32> {
    let lists = replies.iter().map(|(shard, _, done)| {
        let rows = done.hits.iter().map(|hit| (hit.vector_id, hit.score));
        (*shard, rows.collect())
    });
    let best = crate::merge::merge_topk(lists, k as usize);
    if k == 0 || best.len() < k as usize {
        return None;
    }
    best.last().map(|kth| kth.score.next_down())
}

/// Add to each main answer the seed rows of its shard it does not hold.
/// A shard the main pass went on without contributes nothing: its seed
/// rows would put rows of a shard reported lost in the answer.
pub(super) fn fold_seed(replies: &mut [ShardDone], seed: Vec<ShardDone>) {
    let mut by_shard: HashMap<u32, Vec<crate::pb::ScoredHit>> = seed
        .into_iter()
        .map(|(shard, _, done)| (shard, done.hits))
        .collect();
    for (shard, _, done) in replies.iter_mut() {
        let Some(seed_hits) = by_shard.remove(shard) else {
            continue;
        };
        let held: HashSet<u64> = done.hits.iter().map(|hit| hit.vector_id).collect();
        done.hits.extend(
            seed_hits
                .into_iter()
                .filter(|hit| !held.contains(&hit.vector_id)),
        );
    }
}

/// The rows and cap of a seed pass, and the hedges it fired and won.
pub(in crate::coordinator) struct Seed {
    pub(in crate::coordinator) cap: Option<f32>,
    pub(in crate::coordinator) replies: Vec<ShardDone>,
    /// Shards whose seed rows are their replica's.
    pub(in crate::coordinator) by_replica: Vec<u32>,
    hedges: (u64, u64),
}

impl CoordinatorServiceImpl {
    /// Ask every shard for its best `seed_depth` rows with no floor at
    /// all, and measure the cap from their merge.
    pub(in crate::coordinator) async fn seed_pass(
        &self,
        ask: &VectorAsk<'_>,
    ) -> Result<Seed, Status> {
        self.ensure_shard_vector_rows().await?;
        let depth = seed_depth(ask.k, &self.shard_floor_share_ppms(ask.filters, None));
        let mut filters = ask.filters.clone();
        filters.floor_prune = Some(false);
        filters.floor_prune_mode = FloorPruneMode::LocalOnly;
        filters.prune_floor = None;
        filters.floor_k = Some(depth);
        let seed = VectorAsk {
            k: depth,
            filters: &filters,
            stage: QueryStage::DenseSeed,
            ..*ask
        };
        let (scan, replies) = self.standing_vector_pass(&seed).await?;
        let hedges = (
            scan.hedges.load(AtomicOrdering::Relaxed),
            scan.hedge_wins.load(AtomicOrdering::Relaxed),
        );
        Ok(Seed {
            cap: cap_of(&replies, ask.k),
            replies,
            by_replica: scan.by_replica,
            hedges,
        })
    }

    /// The unary fan-out under `SEEDED_CAP`: the seed pass, then the main
    /// pass pruning under its cap, then the merge of both passes' rows.
    pub(in crate::coordinator) async fn seeded_cap_search(
        &self,
        ask: &VectorAsk<'_>,
    ) -> Result<FanoutResult, Status> {
        let seed = self.seed_pass(ask).await?;
        let mut filters = ask.filters.clone();
        filters.prune_floor = seed.cap;
        let main = VectorAsk {
            filters: &filters,
            ..*ask
        };
        let (scan, mut replies) = self.standing_vector_pass(&main).await?;
        let (hedges, wins) = seed.hedges;
        scan.hedges.fetch_add(hedges, AtomicOrdering::Relaxed);
        scan.hedge_wins.fetch_add(wins, AtomicOrdering::Relaxed);
        fold_seed(&mut replies, seed.replies);
        let mut result = best_rows(scan, replies, ask.k, &filters)?;
        result.seeded_cap = seed.cap;
        Ok(result)
    }
}

#[cfg(test)]
#[path = "seeded_tests.rs"]
mod tests;
