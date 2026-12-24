//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first,
//! its cap becomes every stream's prune floor, and its rows enter the
//! collector before any stream sends one. Streams ask primaries only, and
//! so does their seed pass. When a shard's rows changed between the two, the
//! fan-out runs again with a fresh collector and nothing of the seed's.

use super::*;
use crate::coordinator::vector_fanout::{CopiesAsked, Seed, ShardDone, VectorAsk};
use crate::pb::{FloorPruneMode, QueryStage};

/// The seed pass of a streamed fan-out: the filters the streams run
/// under and the rows the seed found.
pub(super) struct SeededStream {
    filters: RequestFilters,
    pub(super) seed: Seed,
}

impl SeededStream {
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

impl StreamRun<'_> {
    /// Whether every shard read the rows the seed did ([`Seed::stood_by`]).
    pub(super) fn stood_by(&self, seeded: &SeededStream) -> bool {
        let scans = &self.completion.summaries;
        seeded.seed.stood_by(|shard| {
            let scan = scans[shard as usize].as_ref();
            scan.map(|scan| scan.rows_version.as_slice())
        })
    }

    /// Drop a collected run whose rows the answer cannot use, and close its
    /// streams. The request is told of the shards that answered it, and
    /// goes on without the ones it lost, none of whose rows are kept.
    pub(super) fn drop_answer(self, coordinator: &CoordinatorServiceImpl) {
        let kept = self.completion.lost.iter().map(|_| Vec::new()).collect();
        self.completion
            .report(coordinator, kept, self.started.elapsed());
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
            collapse: query.collapse,
            filters: query.filters,
            stage: QueryStage::Dense,
            copies: CopiesAsked::Primaries,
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

impl StreamCollector {
    /// Hold the seed pass's rows. Only a row stream takes a seed: a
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
