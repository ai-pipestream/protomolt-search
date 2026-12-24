//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first, and
//! its cap becomes every stream's prune floor. A shard is scanned on the copy
//! that answered its seed. The seed's rows wait until the streams have ended:
//! only then is it known which of them still stand, and no floor may rise on
//! one that does not. When they and the streamed rows no longer prove the
//! cap, the fan-out runs again with a fresh collector and nothing of the
//! seed's.

use super::*;
use crate::coordinator::vector_fanout::{CopiesAsked, Seed, ShardDone, VectorAsk};
use crate::pb::{FloorPruneMode, QueryStage};

/// What a seed pass adds to the finished answer beside its rows.
pub(super) struct SeedPart {
    cap: Option<f32>,
    /// The rerank candidates of the seed's rows. A shard resolves
    /// candidates only for the rows its own stream sent.
    candidates: HashMap<u64, crate::pb::RerankCandidatePayload>,
}

impl SeedPart {
    pub(super) fn complete(mut self, result: &mut StreamRunResult) {
        result.seeded_cap = self.cap;
        for hit in &mut result.hits {
            if hit.rerank_candidate.is_none() {
                hit.rerank_candidate = self.candidates.remove(&hit.vector_id);
            }
        }
    }
}

fn candidates(
    filters: &RequestFilters,
    standing: Vec<ShardDone>,
) -> HashMap<u64, crate::pb::RerankCandidatePayload> {
    if !filters.include_rerank_candidate {
        return HashMap::new();
    }
    let hits = standing.into_iter().flat_map(|(_, _, done)| done.hits);
    hits.filter_map(|hit| Some((hit.vector_id, hit.rerank_candidate?)))
        .collect()
}

impl StreamRun<'_> {
    /// Join the rows of `seed` that still stand to this collected run. What
    /// else the seed gives the finished answer, or none when the rows do not
    /// prove the cap and the run has to be dropped.
    pub(super) fn join(&mut self, seed: Seed) -> Result<Option<SeedPart>, Status> {
        let cap = seed.cap;
        let scans = &self.completion.summaries;
        let standing = seed.standing(|shard| {
            let scan = scans[shard as usize].as_ref();
            scan.map(|scan| scan.rows_version.as_slice())
        });
        self.collector.seed(&standing, self.query.k)?;
        if !self.proves(cap) {
            return Ok(None);
        }
        let candidates = candidates(self.query.filters, standing);
        Ok(Some(SeedPart { cap, candidates }))
    }

    /// Whether the collected rows prove that nothing pruned under `cap`, or
    /// under a floor this run shared, belongs in the answer: `k` of them score
    /// at or over it, so a pruned row ranks behind them all. Rows that raised
    /// a shared floor may have been set aside since, with the copy of a shard
    /// that failed.
    fn proves(&self, cap: Option<f32>) -> bool {
        let Some(cap) = cap else {
            return true;
        };
        let shared = (self.completion.floors_sent > 0).then_some(self.completion.last_floor);
        let floor = shared.map_or(cap, |shared| shared.max(cap));
        let StreamCollector::Rows(rows) = &self.collector else {
            return false;
        };
        let kth = rows.kth(self.query.k);
        kth.is_some_and(|kth| kth >= floor)
    }

    /// Drop a collected run whose rows the answer cannot use, and close its
    /// streams. The request is told of the shards that answered it, and
    /// goes on without the ones it lost, none of whose rows are kept.
    /// Returns the shards whose replica answered, for the next run to ask.
    pub(super) fn drop_answer(mut self, coordinator: &CoordinatorServiceImpl) -> Vec<u32> {
        let shards = self.completion.lost.len();
        // No row this run pruned is missing from the next one's answer.
        self.completion.pruned_with = vec![false; shards];
        let kept = (0..shards).map(|_| Vec::new()).collect();
        self.completion
            .report(coordinator, kept, false, self.started.elapsed());
        let by_replica = self.completion.by_replica.iter().zip(0u32..);
        by_replica
            .filter_map(|(by_replica, shard)| by_replica.then_some(shard))
            .collect()
    }
}

impl CoordinatorServiceImpl {
    /// The seed pass of a request that asks for `SEEDED_CAP`, and the filters
    /// its streams run under.
    pub(super) async fn stream_seed(
        &self,
        query: StreamQuery<'_>,
    ) -> Result<Option<(RequestFilters, Seed)>, Status> {
        if query.filters.floor_prune_mode != FloorPruneMode::SeededCap {
            return Ok(None);
        }
        let ask = VectorAsk {
            request_id: query.request_id,
            vector: query.vector,
            k: query.k,
            tie_complete: false,
            collapse: query.collapse,
            filters: query.filters,
            stage: QueryStage::Dense,
            copies: CopiesAsked::Both,
        };
        let seed = self.seed_pass(&ask).await?;
        let mut filters = query.filters.clone();
        filters.prune_floor = seed.cap;
        Ok(Some((filters, seed)))
    }
}

/// One shard's seed rows as the batch its stream would have sent.
fn seed_batch(hits: &[crate::pb::ScoredHit]) -> crate::pb::StreamSearchBatch {
    let mut bytes = Vec::with_capacity(hits.len() * 12);
    for hit in hits {
        bytes.extend_from_slice(&hit.vector_id.to_le_bytes());
        bytes.extend_from_slice(&hit.score.to_le_bytes());
    }
    crate::pb::StreamSearchBatch {
        hits: bytes,
        identities: hits
            .iter()
            .map(|hit| hit.identity.clone().unwrap_or_default())
            .collect(),
    }
}

impl StreamCollector {
    /// Hold rows of the seed pass. Only a row stream takes a seed: a
    /// request that keeps parents cannot ask for `SEEDED_CAP`.
    pub(super) fn seed(&mut self, replies: &[ShardDone], k: u32) -> Result<(), Status> {
        let Self::Rows(rows) = self else {
            return Err(Status::internal("a parent stream cannot take seed rows"));
        };
        for (shard, _, done) in replies {
            rows.batch(*shard as usize, &seed_batch(&done.hits), k)?;
        }
        Ok(())
    }
}
