//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first, and
//! its cap becomes every stream's prune floor. A shard is scanned on the copy
//! that answered its seed. The seed's rows wait until the streams have ended:
//! only then is it known which of them still stand, and no floor may rise on
//! one that does not. When they and the streamed rows do not prove the cap,
//! the fan-out runs again with a fresh collector.

use super::takeover::Pass;
use super::*;
use crate::coordinator::stream_transport::shard_failure;
use crate::coordinator::vector_fanout::{
    CopiesAsked, Seed, ShardDone, VectorAsk, PASSES_UNDER_A_CAP,
};
use crate::pb::QueryStage;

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

/// What a run knows of the shards' copies before it opens a stream.
#[derive(Default)]
pub(super) struct KnownCopies {
    /// Shards to ask through their replica first.
    pub(super) on_replica: Vec<u32>,
    /// Shards whose replica failed in the run before, after it had won the
    /// race or in it, with its error. It is not asked again: it could win
    /// and fail once more, and take rows with it that had raised the floor.
    pub(super) replica_failed: Vec<(usize, Status)>,
}

impl KnownCopies {
    /// What the request of `coordinator` found out before its first run.
    pub(super) fn of(coordinator: &CoordinatorServiceImpl) -> Self {
        Self {
            on_replica: coordinator.replicas_first(),
            ..Default::default()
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
    /// Some shard does not account for its rows, or rows a failed copy
    /// dropped left the answer short under the floor they raised.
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
        self.collector.seed(&seed.replies)?;
        // With no cap to prove, rows a broken copy dropped can still leave
        // the answer short under the floor they raised: as a run without a
        // seed, this one goes again.
        if self.short_by_dropped_rows().is_some() {
            return Ok(Joined::Unaccounted);
        }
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
    pub(super) fn proves(&mut self, cap: Option<f32>) -> bool {
        let Some(cap) = cap else {
            return true;
        };
        let shared = (self.completion.floors_sent > 0).then_some(self.completion.last_floor);
        let floor = shared.map_or(cap, |shared| shared.max(cap));
        let StreamCollector::Rows(rows) = &mut self.collector else {
            return false;
        };
        let kth = rows.settled_kth();
        kth.is_some_and(|kth| kth >= floor)
    }

    /// Whether a shard that paused could not go on: it failed, could not
    /// be told the bar, or its wait ended. Its rows stop where its first
    /// walk paused, short of the depth it was asked for.
    pub(super) fn lost_a_widening(&self) -> bool {
        let summaries = self.completion.summaries.iter().flatten();
        let mut widenings = summaries.filter_map(|summary| summary.widening.as_ref());
        widenings.any(|widening| widening.skipped() > 0)
    }

    /// The first shard whose other copy answered it in full after rows of
    /// the copy asked before had raised the floor, when the answer is short:
    /// a graph walk under that floor may miss rows its own copy holds. Had
    /// the failed copy never sent any, the answer would be whole.
    pub(super) fn short_by_dropped_rows(&self) -> Option<usize> {
        let completion = &self.completion;
        let shard = (0..completion.summaries.len())
            .find(|&shard| completion.summaries[shard].is_some() && completion.pruned_with[shard]);
        shard.filter(|_| self.collector.hits_from(self.shared_floor()) < self.query.k as usize)
    }

    /// Refuse an answer that a second pass left short as well, when the
    /// request takes no partial one, with the error of the copy that broke.
    pub(super) fn refuse_short(&self, coordinator: &CoordinatorServiceImpl) -> Result<(), Status> {
        if coordinator.fanout_terms().allows_partial() {
            return Ok(());
        }
        let Some(shard) = self.short_by_dropped_rows() else {
            return Ok(());
        };
        let given_up = &self.completion.failed_over[shard];
        let error = given_up
            .as_ref()
            .or(self.completion.replica_error[shard].as_ref());
        let error = error.map_or_else(
            || Status::unavailable("a copy failed after its rows had raised the floor"),
            Status::clone,
        );
        Err(shard_failure(shard, &error))
    }

    /// Drop a collected run whose rows the answer cannot use, and close its
    /// streams. The request is told of the shards that answered it, and
    /// goes on without the ones it lost, none of whose rows are kept.
    /// Returns what the next run is to know of the copies.
    pub(super) fn drop_answer(mut self, coordinator: &CoordinatorServiceImpl) -> KnownCopies {
        let shards = self.completion.lost.len();
        // No row this run pruned is missing from the next one's answer.
        self.completion.pruned_with = vec![false; shards];
        // Nor do the first walks of shards that could not go on stand for it.
        for summary in self.completion.summaries.iter_mut().flatten() {
            summary.widening = None;
        }
        let kept = (0..shards).map(|_| Vec::new()).collect();
        self.completion
            .report(coordinator, kept, false, self.started.elapsed());
        let completion = self.completion;
        let mut known = KnownCopies::default();
        for (shard, by_replica) in completion.by_replica.iter().enumerate() {
            if *by_replica {
                known.on_replica.push(shard as u32);
                continue;
            }
            let given_back = completion.failed_over[shard].as_ref();
            let error = completion.replica_error[shard].as_ref().or(given_back);
            let failed = error.map(|error| (shard, error.clone()));
            known.replica_failed.extend(failed);
        }
        known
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
        let mut known = KnownCopies {
            on_replica: seed.on_replica(),
            ..Default::default()
        };
        for pass in 0..PASSES_UNDER_A_CAP {
            let filters = seed.filters(query.filters);
            let under_cap = StreamQuery {
                filters: &filters,
                ..query
            };
            let mask = self.stream_mask(under_cap);
            let run = self.start_stream_run(under_cap, mask.as_ref(), &known)?;
            let mut joined = None;
            let proven = |run: &mut StreamRun<'_>| {
                let join = run.join(&mut seed)?;
                let proven = matches!(join, Joined::Proven(_));
                joined = Some(join);
                Ok(proven)
            };
            match self.pass(run, proven).await? {
                Pass::Answered(mut result) => {
                    if let Some(Joined::Proven(part)) = joined {
                        part.complete(&mut result);
                    }
                    result.seeded_cap_lowered = pass > 0;
                    return Ok(*result);
                }
                Pass::Dropped(dropped) => known = dropped,
            }
            // A run dropped for a copy that broke after its scan joined a
            // seed that may stand; the next run goes without a cap all the
            // same, as one that could not prove it.
            if !matches!(joined, Some(Joined::Short)) || !seed.lower_cap(query.k) {
                break;
            }
        }
        self.seeded_passes_dropped();
        let mut result = self.run_unseeded(query, &known).await?;
        result.seeded_cap_dropped = true;
        Ok(result)
    }

    /// The seed pass of a request whose floor mode measures a cap.
    pub(super) async fn stream_seed(&self, query: StreamQuery<'_>) -> Result<Option<Seed>, Status> {
        if !query.filters.measures_cap() {
            return Ok(None);
        }
        let ask = VectorAsk {
            request_id: query.request_id,
            vector: query.vector,
            k: query.k,
            tie_complete: false,
            collapse: query.collect.parents(),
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
        opportunistic: false,
    }
}

impl StreamCollector {
    /// Hold rows of the seed pass. Only a row stream takes a seed: a
    /// request that keeps parents cannot ask for `SEEDED_CAP`.
    pub(super) fn seed(&mut self, replies: &[ShardDone]) -> Result<(), Status> {
        let Self::Rows(rows) = self else {
            return Err(Status::internal("a parent stream cannot take seed rows"));
        };
        for (shard, _, done) in replies {
            rows.batch(*shard as usize, seed_batch(&done.hits))?;
        }
        Ok(())
    }
}

impl StreamRun<'_> {
    /// The seeded cap every stream of this run opened under, if any.
    pub(super) fn seeded_cap(&self) -> Option<f32> {
        let filters = self.query.filters;
        (filters.floor_prune_mode == crate::pb::FloorPruneMode::SeededCap)
            .then_some(filters.prune_floor)
            .flatten()
    }
}
