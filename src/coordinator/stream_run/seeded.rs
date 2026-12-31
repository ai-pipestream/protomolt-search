//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first,
//! its cap becomes every stream's prune floor, and its rows enter the
//! collector before any stream sends one. A shard is scanned on the copy that
//! answered its seed. When it was not after all, or its rows changed between
//! the two, the fan-out runs again with a fresh collector and nothing of the
//! seed's.

use super::*;
use crate::coordinator::stream_transport::shard_failure;
use crate::coordinator::vector_fanout::{CopiesAsked, Leg as Copy, Seed, ShardDone, VectorAsk};
use crate::pb::{FloorPruneMode, QueryStage};

/// The seed pass of a streamed fan-out: the filters the streams run
/// under and the rows the seed found.
pub(super) struct SeededStream {
    pub(super) filters: RequestFilters,
    pub(super) seed: Seed,
}

impl SeededStream {
    /// Shards whose replica answered the seed. A row id is one copy's own
    /// number for the row, so the streams scan those shards on the replica
    /// too: the primary would send the same documents under other ids.
    pub(super) fn on_replica(&self) -> Vec<u32> {
        let answered = self.seed.answered_by.iter();
        answered
            .filter_map(|(shard, leg)| (*leg == Copy::Replica).then_some(*shard))
            .collect()
    }

    /// `query` under the seeded filters.
    pub(super) fn query<'a>(&'a self, query: StreamQuery<'a>) -> StreamQuery<'a> {
        StreamQuery {
            filters: &self.filters,
            ..query
        }
    }

    /// Put the seed's part into the finished answer: its cap, and the
    /// rerank candidate of each row the main pass did not send, which a
    /// shard resolves only for the rows its own stream sent.
    pub(super) fn complete(self, result: &mut StreamRunResult) {
        result.seeded_cap = self.seed.cap;
        if !self.filters.include_rerank_candidate {
            return;
        }
        let rows = self
            .seed
            .replies
            .into_iter()
            .flat_map(|(_, _, done)| done.hits);
        let mut candidates: HashMap<u64, crate::pb::RerankCandidatePayload> = rows
            .filter_map(|hit| Some((hit.vector_id, hit.rerank_candidate?)))
            .collect();
        for hit in &mut result.hits {
            if hit.rerank_candidate.is_none() {
                hit.rerank_candidate = candidates.remove(&hit.vector_id);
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

impl StreamRun<'_> {
    /// Whether every shard read the rows the seed did ([`Seed::stood_by`]),
    /// and the answer still holds them. A shard given back to the copy that
    /// answered the seed, after a replica won its race and broke, has lost
    /// its seed rows, and a graph walk pruned by the cap does not find each
    /// of them again.
    pub(super) fn stood_by(&self, seeded: &SeededStream) -> bool {
        let scans = &self.completion.summaries;
        let mut answered = scans.iter().zip(&self.completion.pruned_with);
        let kept = !answered.any(|(scan, dropped)| scan.is_some() && *dropped);
        kept && seeded.seed.stood_by(|shard| {
            let scan = scans[shard as usize].as_ref();
            scan.map(|scan| scan.rows_version.as_slice())
        })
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
    /// Run the seed pass when the request asks for `SEEDED_CAP`.
    pub(super) async fn stream_seed(
        &self,
        query: StreamQuery<'_>,
    ) -> Result<Option<SeededStream>, Status> {
        if query.filters.floor_prune_mode != FloorPruneMode::SeededCap {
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
        let seed = self.seed_pass(&ask).await?;
        let mut filters = query.filters.clone();
        filters.prune_floor = seed.cap;
        Ok(Some(SeededStream { filters, seed }))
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

impl StreamRun<'_> {
    /// The seeded cap every stream of this run opened under, if any.
    pub(super) fn seeded_cap(&self) -> Option<f32> {
        let filters = self.query.filters;
        (filters.floor_prune_mode == FloorPruneMode::SeededCap)
            .then_some(filters.prune_floor)
            .flatten()
    }
}

impl StreamCollector {
    /// Hold the seed pass's rows. Only a row stream takes a seed: a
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
