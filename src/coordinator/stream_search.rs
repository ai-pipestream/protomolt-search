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
            opportunistic: result.opportunistic,
            summaries: result.summaries,
            floors_sent: result.floors_sent,
            shards_floor_pruned: result.shards_floor_pruned,
            seeded_cap: result.seeded_cap,
            seeded_cap_dropped: result.seeded_cap_dropped,
            seeded_cap_lowered: result.seeded_cap_lowered,
        })
    }
}

/// The most identity bytes the collector holds for the rows in its heap.
const MAX_HELD_IDENTITY_BYTES: usize = 32 * 1024 * 1024;

/// The identities of the rows a collector kept, by `(shard, vector_id)`.
/// A row without an imported identity maps to `None`.
pub(super) type RowIdentities = HashMap<(u32, u64), Option<crate::pb::DocumentIdentity>>;

/// A row taken out of a collection, with the identity it arrived with.
pub(super) type HeldRow = (MergedHit, Option<Option<crate::pb::DocumentIdentity>>);

/// One 12-byte batch record.
fn record(rec: &[u8; 12]) -> (u64, f32) {
    let id = rec[..8].try_into().expect("8-byte id");
    let score = rec[8..].try_into().expect("4-byte score");
    (u64::from_le_bytes(id), f32::from_le_bytes(score))
}

pub(super) struct RowCollector {
    heap: std::collections::BinaryHeap<StreamHeapEntry>,
    seen: std::collections::HashSet<(u32, u64)>,
    /// Whether every batch carries one identity per row.
    inline_identities: bool,
    /// The identity each held row arrived with.
    identities: RowIdentities,
    identity_bytes: usize,
    /// Rows found past a walk's deterministic end. They take no place in
    /// `heap`, so no floor the coordinator broadcasts counts them.
    opportunistic: Vec<(u32, ScoredHit)>,
}

impl RowCollector {
    pub(super) fn new(k: u32, inline_identities: bool) -> Self {
        Self {
            heap: std::collections::BinaryHeap::with_capacity(k as usize + 1),
            seen: std::collections::HashSet::with_capacity(k as usize * 2),
            inline_identities,
            identities: HashMap::new(),
            identity_bytes: 0,
            opportunistic: Vec::new(),
        }
    }

    pub(super) fn is_full(&self, k: u32) -> bool {
        self.heap.len() == k as usize
    }

    /// The score of the `k`-th best row held, or none while fewer are.
    pub(super) fn kth(&self, k: u32) -> Option<f32> {
        let worst = self.heap.peek().filter(|_| self.is_full(k));
        worst.map(|entry| entry.0.score)
    }

    #[cfg(test)]
    pub(super) fn held_identity_bytes(&self) -> usize {
        self.identity_bytes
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
        if batch.opportunistic {
            self.set_aside(shard as u32, batch, k)?;
            return Ok(super::stream_run::BatchUpdate {
                full: false,
                kth: None,
            });
        }
        for (row, rec) in bytes.as_chunks::<12>().0.iter().enumerate() {
            let (vector_id, score) = record(rec);
            let hit = MergedHit {
                vector_id,
                shard: shard as u32,
                score,
            };
            let identity = batch.identities.get(row);
            let identity =
                identity.map(|identity| (!identity.document_key.is_empty()).then_some(identity));
            self.offer(hit, identity, k)?;
        }
        let full = self.is_full(k);
        Ok(super::stream_run::BatchUpdate {
            full,
            kth: self.kth(k),
        })
    }

    /// Hold `hit` when it is new and ranks inside the top `k`. `identity`
    /// is the one it arrived with, `Some(None)` for a row with no imported
    /// identity, and `None` on a stream without inline identities.
    fn offer(
        &mut self,
        hit: MergedHit,
        identity: Option<Option<&crate::pb::DocumentIdentity>>,
        k: u32,
    ) -> Result<(), Status> {
        if !self.seen.insert((hit.shard, hit.vector_id)) {
            return Ok(());
        }
        if self.heap.len() == k as usize {
            if cmp_hits(&hit, &self.heap.peek().expect("heap is full").0)
                != std::cmp::Ordering::Less
            {
                return Ok(());
            }
            let dropped = self.heap.pop().expect("heap is full").0;
            self.release(dropped);
        }
        if let Some(identity) = identity {
            self.hold(&hit, identity.cloned())?;
        }
        self.heap.push(StreamHeapEntry(hit));
        Ok(())
    }

    /// Keep the identity a row arrived with for as long as the row is held.
    fn hold(
        &mut self,
        hit: &MergedHit,
        identity: Option<crate::pb::DocumentIdentity>,
    ) -> Result<(), Status> {
        let identity = self.checked(hit.shard, hit.vector_id, identity)?;
        self.identities.insert((hit.shard, hit.vector_id), identity);
        Ok(())
    }

    /// Keep the rows of an opportunistic batch that can still have a place
    /// beside the top k.
    fn set_aside(
        &mut self,
        shard: u32,
        batch: &crate::pb::StreamSearchBatch,
        k: u32,
    ) -> Result<(), Status> {
        let kth = self.heap.peek().filter(|_| self.is_full(k));
        let kth = kth.map(|entry| entry.0.score);
        for (row, rec) in batch.hits.as_chunks::<12>().0.iter().enumerate() {
            let (vector_id, score) = record(rec);
            if kth.is_some_and(|kth| score < kth) {
                continue;
            }
            let identity = match batch.identities.get(row) {
                Some(identity) => {
                    let named = !identity.document_key.is_empty();
                    self.checked(shard, vector_id, named.then(|| identity.clone()))?
                }
                None => None,
            };
            let hit = ScoredHit {
                vector_id,
                score,
                identity,
                ..Default::default()
            };
            self.opportunistic.push((shard, hit));
        }
        Ok(())
    }

    /// The opportunistic rows held, with the shard that sent each.
    pub(super) fn take_opportunistic(&mut self) -> Vec<(u32, ScoredHit)> {
        std::mem::take(&mut self.opportunistic)
    }

    /// A row's identity as it is held, its bytes counted.
    fn checked(
        &mut self,
        shard: u32,
        vector_id: u64,
        identity: Option<crate::pb::DocumentIdentity>,
    ) -> Result<Option<crate::pb::DocumentIdentity>, Status> {
        if let Some(identity) = &identity {
            crate::source_archive::validate_identity(identity, identity.chunk_ordinal).map_err(
                |_| {
                    Status::failed_precondition(format!(
                        "shard {} sent an invalid identity for row {}",
                        shard, vector_id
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
        Ok(identity)
    }

    /// Take every row of `shard` out of the collection, each with the
    /// identity it arrived with, and forget which of its rows were seen:
    /// another copy of the shard numbers its rows on its own. Its
    /// opportunistic rows go for good: no floor counted them, so an answer
    /// without the shard leaves them out as well.
    pub(super) fn take_shard(&mut self, shard: usize) -> Vec<HeldRow> {
        let shard = shard as u32;
        let (taken, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.heap)
            .into_iter()
            .partition(|entry| entry.0.shard == shard);
        self.heap = kept.into_iter().collect();
        self.seen.retain(|(of, _)| *of != shard);
        let dropped = self.opportunistic.extract_if(.., |(of, _)| *of == shard);
        self.identity_bytes -= dropped
            .filter_map(|(_, hit)| hit.identity)
            .map(|identity| prost::Message::encoded_len(&identity))
            .sum::<usize>();
        taken
            .into_iter()
            .map(|entry| {
                let key = (entry.0.shard, entry.0.vector_id);
                let identity = self.identities.remove(&key);
                if let Some(Some(identity)) = &identity {
                    self.identity_bytes -= prost::Message::encoded_len(identity);
                }
                (entry.0, identity)
            })
            .collect()
    }

    /// Put back rows [`Self::take_shard`] took.
    pub(super) fn restore(&mut self, rows: Vec<HeldRow>, k: u32) -> Result<(), Status> {
        for (hit, identity) in rows {
            self.offer(hit, identity.as_ref().map(Option::as_ref), k)?;
        }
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
