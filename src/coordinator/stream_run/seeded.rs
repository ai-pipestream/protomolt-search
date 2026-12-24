//! `SEEDED_CAP` on a streamed fan-out: the unary seed pass runs first,
//! its cap becomes every stream's prune floor, and its rows enter the
//! collector before any stream sends one.

use super::*;
use crate::coordinator::vector_fanout::{ShardDone, VectorAsk};
use crate::pb::{FloorPruneMode, QueryStage};

/// The seed pass of a streamed fan-out: the filters the streams run
/// under and the rows the seed found.
pub(super) struct SeededStream {
    filters: RequestFilters,
    pub(super) replies: Vec<ShardDone>,
    /// Shards whose replica answered the seed. A row id is one copy's own
    /// number for the row, so the streams scan those shards on the replica
    /// too: the primary would send the same documents under other ids. It
    /// is the copy such a shard fails over to, its seed rows then set aside.
    pub(super) by_replica: Vec<u32>,
    pub(super) cap: Option<f32>,
}

impl SeededStream {
    /// `query` under the seeded filters.
    pub(super) fn query<'a>(&'a self, query: StreamQuery<'a>) -> StreamQuery<'a> {
        StreamQuery {
            filters: &self.filters,
            ..query
        }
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
        };
        let seed = self.seed_pass(&ask).await?;
        let mut filters = query.filters.clone();
        filters.prune_floor = seed.cap;
        Ok(Some(SeededStream {
            filters,
            replies: seed.replies,
            by_replica: seed.by_replica,
            cap: seed.cap,
        }))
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
