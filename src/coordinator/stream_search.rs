//! Row top-k collection and the public streaming search entrypoint.

use super::row_hash::RowSet;
use super::*;
use crate::best_rows::{BestRows, Ranked};

impl CoordinatorServiceImpl {
    /// Execute [`Self::fanout_search`] over `NodeService.StreamSearch`. Shards
    /// emit all candidates at or above the live floor (`initial_floor` seeds the
    /// starting bound), the coordinator maintains the sole global top-`k` heap
    /// and broadcasts `floor_seed(kth)` raises, and every shard the answer
    /// counts as complete certifies its whole scan in its terminal summary.
    pub async fn fanout_stream_search(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        initial_floor: Option<f32>,
        filters: &RequestFilters,
    ) -> Result<StreamFanoutResult, Status> {
        let result = self
            .run_stream_query(super::stream_run::StreamQuery {
                request_id,
                vector,
                k,
                initial_floor,
                filters,
                collapse: false,
            })
            .await?;
        Ok(StreamFanoutResult {
            hits: result.hits,
            summaries: result.summaries,
            floors_sent: result.floors_sent,
            shards_floor_pruned: result.shards_floor_pruned,
            seeded_cap: result.seeded_cap,
            seeded_cap_dropped: result.seeded_cap_dropped,
        })
    }
}

/// The most identity bytes the collector holds for the rows in its heap.
const MAX_HELD_IDENTITY_BYTES: usize = 32 * 1024 * 1024;

/// A collected row, with the imported identity it arrived with, if any.
pub(super) struct HeldRow {
    pub(super) hit: MergedHit,
    pub(super) identity: Option<Box<crate::pb::DocumentIdentity>>,
}

impl Ranked for HeldRow {
    fn rank(&self, other: &Self) -> std::cmp::Ordering {
        cmp_hits(&self.hit, &other.hit)
    }
}

pub(super) struct RowCollector {
    best: BestRows<HeldRow>,
    /// The rows that were ever held.
    seen: RowSet,
    /// Whether every batch carries one identity per row.
    inline_identities: bool,
    identity_bytes: usize,
}

impl RowCollector {
    pub(super) fn new(k: u32, inline_identities: bool) -> Self {
        Self {
            best: BestRows::new(k as usize),
            seen: RowSet::with_capacity_and_hasher(k as usize * 2, Default::default()),
            inline_identities,
            identity_bytes: 0,
        }
    }

    pub(super) fn snapshot(&mut self) -> Vec<(u64, f32)> {
        self.settle();
        let rows = self.best.rows().iter();
        rows.map(|row| (row.hit.vector_id, row.hit.score)).collect()
    }

    pub(super) fn batch(
        &mut self,
        shard: usize,
        batch: crate::pb::StreamSearchBatch,
    ) -> Result<super::stream_run::BatchUpdate, Status> {
        let bytes = &batch.hits;
        if !bytes.len().is_multiple_of(12) {
            return Err(Status::internal(format!(
                "shard {shard} sent a misaligned batch of {} bytes",
                bytes.len()
            )));
        }
        let expected = if self.inline_identities {
            bytes.len() / 12
        } else {
            0
        };
        if batch.identities.len() != expected {
            return Err(Status::internal(format!(
                "shard {shard} sent {} identities with a batch that requires {expected}",
                batch.identities.len()
            )));
        }
        let mut identities = batch.identities.into_iter();
        for rec in bytes.as_chunks::<12>().0 {
            let hit = MergedHit {
                vector_id: u64::from_le_bytes(rec[..8].try_into().expect("8-byte id")),
                shard: shard as u32,
                score: f32::from_le_bytes(rec[8..12].try_into().expect("4-byte score")),
            };
            let identity = identities.next();
            let identity = identity.filter(|identity| !identity.document_key.is_empty());
            self.offer(hit, identity)?;
        }
        let bytes_of = |row: &HeldRow| identity_bytes(row.identity.as_deref());
        let dropped = self.best.select();
        self.identity_bytes -= dropped.map(|row| bytes_of(&row)).sum::<usize>();
        if self.identity_bytes > MAX_HELD_IDENTITY_BYTES {
            return Err(Status::resource_exhausted(
                "the identities of the collected rows exceed 32 MiB",
            ));
        }
        let kth = self.best.last().map(|row| row.hit.score);
        Ok(super::stream_run::BatchUpdate {
            full: kth.is_some(),
            kth,
        })
    }

    /// Hold `hit` when it is new and may rank inside the top `k`.
    fn offer(
        &mut self,
        hit: MergedHit,
        identity: Option<crate::pb::DocumentIdentity>,
    ) -> Result<(), Status> {
        // Most rows of a deep search end here, on one comparison.
        let row = HeldRow {
            hit,
            identity: None,
        };
        if !self.best.admits(&row) || !self.seen.insert((hit.shard, hit.vector_id)) {
            return Ok(());
        }
        if let Some(identity) = &identity {
            crate::source_archive::validate_identity(identity, identity.chunk_ordinal).map_err(
                |_| {
                    Status::failed_precondition(format!(
                        "shard {} sent an invalid identity for row {}",
                        hit.shard, hit.vector_id
                    ))
                },
            )?;
            self.identity_bytes += identity_bytes(Some(identity));
        }
        self.best.push(HeldRow {
            identity: identity.map(Box::new),
            ..row
        });
        Ok(())
    }

    /// Take every row of `shard` out of the collection, each with the
    /// identity it arrived with, and forget which of its rows were seen:
    /// another copy of the shard numbers its rows on its own.
    pub(super) fn take_shard(&mut self, shard: usize) -> Vec<HeldRow> {
        let shard = shard as u32;
        self.settle();
        let (taken, kept): (Vec<_>, Vec<_>) =
            (self.best.take().into_iter()).partition(|row| row.hit.shard == shard);
        for row in kept {
            self.best.push(row);
        }
        self.seen.retain(|(of, _)| *of != shard);
        let bytes = taken
            .iter()
            .map(|row| identity_bytes(row.identity.as_deref()));
        self.identity_bytes -= bytes.sum::<usize>();
        taken
    }

    /// Leave only the best `k` rows.
    fn settle(&mut self) {
        let dropped = self.best.settle();
        let bytes = dropped.map(|row| identity_bytes(row.identity.as_deref()));
        self.identity_bytes -= bytes.sum::<usize>();
    }

    /// Put back rows [`Self::take_shard`] took.
    pub(super) fn restore(&mut self, rows: Vec<HeldRow>) -> Result<(), Status> {
        for row in rows {
            self.offer(row.hit, row.identity.map(|identity| *identity))?;
        }
        self.settle();
        Ok(())
    }

    /// The best `k` rows, best first, each with the identity it arrived with.
    pub(super) fn finish(self) -> Vec<HeldRow> {
        self.best.into_sorted()
    }
}

fn identity_bytes(identity: Option<&crate::pb::DocumentIdentity>) -> usize {
    identity.map_or(0, prost::Message::encoded_len)
}
