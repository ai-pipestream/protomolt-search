//! Row top-k collection and the public streaming search entrypoint.

use super::*;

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

/// The identities of the rows a collector kept, by `(shard, vector_id)`.
/// A row without an imported identity maps to `None`.
pub(super) type RowIdentities = HashMap<(u32, u64), Option<crate::pb::DocumentIdentity>>;

pub(super) struct RowCollector {
    heap: std::collections::BinaryHeap<StreamHeapEntry>,
    seen: std::collections::HashSet<(u32, u64)>,
    /// Whether every batch carries one identity per row.
    inline_identities: bool,
    /// The identity each held row arrived with.
    identities: RowIdentities,
    identity_bytes: usize,
}

impl RowCollector {
    pub(super) fn new(k: u32, inline_identities: bool) -> Self {
        Self {
            heap: std::collections::BinaryHeap::with_capacity(k as usize + 1),
            seen: std::collections::HashSet::with_capacity(k as usize * 2),
            inline_identities,
            identities: HashMap::new(),
            identity_bytes: 0,
        }
    }

    pub(super) fn is_full(&self, k: u32) -> bool {
        self.heap.len() == k as usize
    }

    pub(super) fn snapshot(&self) -> Vec<(u64, f32)> {
        self.heap
            .iter()
            .map(|entry| (entry.0.vector_id, entry.0.score))
            .collect()
    }

    pub(super) fn batch(
        &mut self,
        shard: usize,
        batch: &crate::pb::StreamSearchBatch,
        k: u32,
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
        for (row, rec) in bytes.as_chunks::<12>().0.iter().enumerate() {
            let vector_id = u64::from_le_bytes(rec[..8].try_into().expect("8-byte id"));
            if !self.seen.insert((shard as u32, vector_id)) {
                continue;
            }
            let entry = StreamHeapEntry(MergedHit {
                vector_id,
                shard: shard as u32,
                score: f32::from_le_bytes(rec[8..12].try_into().expect("4-byte score")),
            });
            if self.heap.len() == k as usize {
                if cmp_hits(&entry.0, &self.heap.peek().expect("heap is full").0)
                    != std::cmp::Ordering::Less
                {
                    continue;
                }
                let dropped = self.heap.pop().expect("heap is full").0;
                self.release(dropped);
            }
            self.hold(&entry.0, batch.identities.get(row))?;
            self.heap.push(entry);
        }
        let full = self.is_full(k);
        Ok(super::stream_run::BatchUpdate {
            full,
            kth: full.then(|| self.heap.peek().expect("heap is full").0.score),
        })
    }

    /// Keep the identity a row arrived with for as long as the row is held.
    /// An empty document key says the row has no imported identity.
    fn hold(
        &mut self,
        hit: &MergedHit,
        identity: Option<&crate::pb::DocumentIdentity>,
    ) -> Result<(), Status> {
        let Some(identity) = identity else {
            return Ok(());
        };
        let identity = (!identity.document_key.is_empty()).then(|| identity.clone());
        if let Some(identity) = &identity {
            crate::source_archive::validate_identity(identity, identity.chunk_ordinal).map_err(
                |_| {
                    Status::failed_precondition(format!(
                        "shard {} sent an invalid identity for row {}",
                        hit.shard, hit.vector_id
                    ))
                },
            )?;
            self.identity_bytes += prost::Message::encoded_len(identity);
            if self.identity_bytes > MAX_HELD_IDENTITY_BYTES {
                return Err(Status::resource_exhausted(
                    "the identities of the collected rows exceed 32 MiB",
                ));
            }
        }
        self.identities.insert((hit.shard, hit.vector_id), identity);
        Ok(())
    }

    fn release(&mut self, hit: MergedHit) {
        if let Some(Some(identity)) = self.identities.remove(&(hit.shard, hit.vector_id)) {
            self.identity_bytes -= prost::Message::encoded_len(&identity);
        }
    }

    /// The kept rows, best first, and the identities they arrived with.
    pub(super) fn finish(self) -> (Vec<MergedHit>, RowIdentities) {
        let mut all: Vec<MergedHit> = self.heap.into_iter().map(|e| e.0).collect();
        all.sort_by(cmp_hits);
        (all, self.identities)
    }
}
