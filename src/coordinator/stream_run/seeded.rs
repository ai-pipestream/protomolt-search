//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first, and
//! its cap becomes every stream's prune floor. A shard is scanned on the copy
//! that answered its seed. The seed's rows wait until the streams have ended:
//! only then is it known which of them still stand, and no floor may rise on
//! one that does not. When they and the streamed rows do not prove the cap,
//! the fan-out runs again with a fresh collector.

use super::*;
use crate::coordinator::vector_fanout::{
    CopiesAsked, Seed, ShardDone, VectorAsk, PASSES_UNDER_A_CAP,
};
use crate::pb::{FloorPruneMode, QueryStage};

/// What a seed pass adds to the finished answer beside its rows.
pub(super) struct SeedPart {
    cap: Option<f32>,
    /// The rerank candidates of the seed's rows. A shard resolves
    /// candidates only for the rows its own stream sent.
    candidates: HashMap<u64, crate::pb::RerankCandidatePayload>,
}

impl SeedPart {
    /// The part of `seed`, of whose rows only the standing ones are left.
    pub(super) fn of(seed: &Seed, filters: &RequestFilters) -> Self {
        let mut candidates = HashMap::new();
        if filters.include_rerank_candidate {
            let hits = seed.replies.iter().flat_map(|(_, _, done)| &done.hits);
            candidates.extend(
                hits.filter_map(|hit| Some((hit.vector_id, hit.rerank_candidate.clone()?))),
            );
        }
        Self {
            cap: seed.cap,
            candidates,
        }
    }

    pub(super) fn complete(mut self, result: &mut StreamRunResult) {
        result.seeded_cap = self.cap;
        for hit in &mut result.hits {
            if hit.rerank_candidate.is_none() {
                hit.rerank_candidate = self.candidates.remove(&hit.vector_id);
            }
        }
    }
}

/// What joining a seed to a collected run came to.
pub(super) enum Joined {
    /// The rows prove the cap: what else the seed gives the answer.
    Proven(SeedPart),
    /// They do not, but every shard accounts for its rows, so a cap measured
    /// on the ones that stand can still hold.
    Short,
    /// Some shard does not account for its rows.
    Unaccounted,
}

impl StreamRun<'_> {
    /// Join the rows of `seed` that still stand to this collected run.
    pub(super) fn join(&mut self, seed: &mut Seed) -> Result<Joined, Status> {
        let scans = &self.completion.summaries;
        let whole = seed.keep_standing(|shard| {
            let scan = scans[shard as usize].as_ref();
            scan.and_then(|scan| scan.rows_retired.as_ref())
        });
        if !whole && seed.cap.is_some() {
            return Ok(Joined::Unaccounted);
        }
        self.collector.seed(&seed.replies, self.query.k)?;
        if !self.proves(seed.cap) {
            return Ok(Joined::Short);
        }
        Ok(Joined::Proven(SeedPart::of(seed, self.query.filters)))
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
    /// Run `query` under the cap of `seed`. When the rows do not prove it,
    /// run it once more under the cap of the seed rows that stand, and when
    /// that fails too, or a shard does not account for its rows, without one.
    pub(super) async fn run_seeded(
        &self,
        query: StreamQuery<'_>,
        mut seed: Seed,
    ) -> Result<StreamRunResult, Status> {
        let mut on_replica = seed.on_replica();
        for pass in 0..PASSES_UNDER_A_CAP {
            let filters = seed.filters(query.filters);
            let under_cap = StreamQuery {
                filters: &filters,
                ..query
            };
            let mut run = self.start_stream_run(under_cap, &on_replica)?;
            run.collect(self).await?;
            let joined = run.join(&mut seed)?;
            if let Joined::Proven(part) = joined {
                let mut result = run.finish(self).await?;
                part.complete(&mut result);
                result.seeded_cap_lowered = pass > 0;
                return Ok(result);
            }
            on_replica = run.drop_answer(self);
            if matches!(joined, Joined::Unaccounted) || !seed.lower_cap(query.k) {
                break;
            }
        }
        let mut again = self.start_stream_run(query, &on_replica)?;
        again.collect(self).await?;
        let mut result = again.finish(self).await?;
        result.seeded_cap_dropped = true;
        Ok(result)
    }

    /// The seed pass of a request that asks for `SEEDED_CAP`.
    pub(super) async fn stream_seed(&self, query: StreamQuery<'_>) -> Result<Option<Seed>, Status> {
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
        Ok(Some(self.seed_pass(&ask).await?))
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
