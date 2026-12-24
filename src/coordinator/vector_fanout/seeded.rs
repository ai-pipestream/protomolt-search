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
//! measured from. Where a shard's rows changed between the passes, its seed
//! rows stay out and the cap is proven again from the rows at hand.

use std::collections::HashSet;

use super::dispatch::{AnsweredBy, CopiesAsked, DroppedPasses};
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
/// Only the rows [`Seed::standing`] gives: ids of another copy, or of rows
/// numbered anew, would name other rows here.
fn fold_seed(replies: &mut [ShardDone], seed: Vec<ShardDone>) {
    let mut by_shard: HashMap<u32, Vec<crate::pb::ScoredHit>> = seed
        .into_iter()
        .map(|(shard, _, done)| (shard, done.hits))
        .collect();
    for (shard, _, done) in replies.iter_mut() {
        let Some(seed_hits) = by_shard.remove(shard) else {
            continue;
        };
        let held: HashSet<u64> = done.hits.iter().map(|hit| hit.vector_id).collect();
        let missing = seed_hits.into_iter();
        done.hits
            .extend(missing.filter(|hit| !held.contains(&hit.vector_id)));
    }
}

/// The rows and cap of a seed pass, and the hedges it fired and won.
pub(in crate::coordinator) struct Seed {
    pub(in crate::coordinator) cap: Option<f32>,
    pub(in crate::coordinator) replies: Vec<ShardDone>,
    /// The copy of each shard that gave its rows.
    answered_by: AnsweredBy,
    hedges: (u64, u64),
}

impl Seed {
    /// A seed whose rows the primaries gave.
    #[cfg(test)]
    pub(in crate::coordinator) fn for_tests(cap: Option<f32>, replies: Vec<ShardDone>) -> Self {
        Self {
            cap,
            replies,
            answered_by: AnsweredBy::new(),
            hedges: (0, 0),
        }
    }

    /// Shards whose replica answered the seed. A row id is one copy's own
    /// number for the row, so a stream scans those shards on the replica
    /// too: the primary would send the same documents under other ids.
    pub(in crate::coordinator) fn on_replica(&self) -> Vec<u32> {
        let answered = self.answered_by.iter();
        answered
            .filter_map(|(shard, leg)| (*leg == Leg::Replica).then_some(*shard))
            .collect()
    }

    /// The seed answers of the shards whose main answer, which names its
    /// rows as `version_of` says, read the very rows the seed did. The row
    /// ids and scores of a seed hold for those rows alone: not for the
    /// shard's other copy, which numbers its rows on its own and may be
    /// behind, nor for the same copy once rows were deleted, replaced or
    /// numbered anew. A shard that is gone, or an answer that names no
    /// version, stands by nothing.
    pub(in crate::coordinator) fn standing<'a>(
        self,
        version_of: impl Fn(u32) -> Option<&'a [u8]>,
    ) -> Vec<ShardDone> {
        let mut replies = self.replies;
        replies.retain(|(shard, _, done)| {
            !done.rows_version.is_empty() && version_of(*shard) == Some(&done.rows_version)
        });
        replies
    }
}

/// Whether `replies`, a main pass pruned under `cap` joined by the seed rows
/// that stand, prove that nothing the cap pruned belongs among the best `k`.
///
/// Every row here is one its shard held when the main pass read it. A row the
/// cap pruned scores under it, and each of `k` rows at or over the cap scores
/// more than such a row, so it ranks behind all of them. Which rows the cap
/// was first measured on no longer matters. What a walk that ended at the cap
/// did not reach is a matter of its recall, as under any floor. A pass without a cap pruned on
/// what each shard itself found, and has nothing to prove.
fn proves(replies: &[ShardDone], cap: Option<f32>, k: u32) -> bool {
    let Some(cap) = cap else {
        return true;
    };
    let rows = replies.iter().flat_map(|(_, _, done)| &done.hits);
    rows.filter(|hit| hit.score >= cap).count() >= k as usize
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
        // A shard refuses the gate's controls on a scan that does not prune.
        filters.floor_greediness_ppm = None;
        filters.floor_clamp_min = None;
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
            answered_by: scan.answered_by,
            hedges,
        })
    }

    /// The unary fan-out under `SEEDED_CAP`: the seed pass, then the main
    /// pass pruning under its cap, then the merge of the main rows with the
    /// seed rows that still stand. When these no longer prove the cap
    /// ([`proves`]), the main pass is dropped and runs again as `LOCAL_ONLY`
    /// would, with nothing of the seed's, within the request's one deadline.
    pub(in crate::coordinator) async fn seeded_cap_search(
        &self,
        ask: &VectorAsk<'_>,
    ) -> Result<FanoutResult, Status> {
        let seed = self.seed_pass(ask).await?;
        let mut filters = ask.filters.clone();
        filters.prune_floor = seed.cap;
        let main = VectorAsk {
            filters: &filters,
            copies: CopiesAsked::AfterPass(&seed.answered_by),
            ..*ask
        };
        let (mut scan, mut replies) = self.standing_vector_pass(&main).await?;
        let versions: HashMap<u32, Vec<u8>> = replies
            .iter()
            .map(|(shard, _, done)| (*shard, done.rows_version.clone()))
            .collect();
        let (cap, (hedges, wins)) = (seed.cap, seed.hedges);
        let standing = seed.standing(|shard| versions.get(&shard).map(Vec::as_slice));
        fold_seed(&mut replies, standing);
        let proven = proves(&replies, cap, ask.k);
        if !proven {
            let mut dropped = DroppedPasses::default();
            dropped.note(&scan);
            let again = VectorAsk {
                copies: CopiesAsked::AfterPass(&scan.answered_by),
                ..*ask
            };
            (scan, replies) = self.standing_vector_pass(&again).await?;
            dropped.carry_into(&mut scan);
        }
        scan.hedges.fetch_add(hedges, AtomicOrdering::Relaxed);
        scan.hedge_wins.fetch_add(wins, AtomicOrdering::Relaxed);
        let mut result = best_rows(scan, replies, ask.k, ask.filters)?;
        result.seeded_cap = cap.filter(|_| proven);
        result.seeded_cap_dropped = !proven;
        Ok(result)
    }
}

#[cfg(test)]
#[path = "seeded_tests.rs"]
mod tests;
