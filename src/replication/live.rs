//! The live tail of a split: the source's durable prefix applied to the
//! already-installed child images, routed by stable key.
//!
//! A child gets whole rows only (`child_tail`), and the recorded state never
//! stands inside one.

use prost::Message;

use crate::pb::wal::{wal_record, LoggedAddDocuments, LoggedAddVectors, LoggedBinding, WalRecord};
use crate::pb::{HealthResponse, ReadWalRequest, ReadWalResponse, ShardIdentity};

use super::child_tail::ChildTail;
use super::{health_of, shard_client, vector_row, LiveChild, LiveReshardState};

#[cfg(test)]
#[path = "live_tests.rs"]
mod tests;

/// The source of a live reshard: where it serves, the hash range it
/// covers in the old topology, and the cutoff its baseline was built at.
pub struct LiveSource {
    pub addr: String,
    pub hash_lo: u64,
    pub hash_hi: u64,
    pub cutoff: crate::reshard::WalCutoff,
}

/// Capture the installed child-image tips before any live tail is applied.
pub async fn initialize_live_reshard(
    source: LiveSource,
    old_topology_generation: u64,
    new_topology_generation: u64,
    children: Vec<LiveChild>,
) -> Result<LiveReshardState, String> {
    if new_topology_generation <= old_topology_generation {
        return Err("new topology generation must be strictly newer".to_string());
    }
    let source_cutoff = source.cutoff;
    let mut state = LiveReshardState {
        source: source.addr,
        source_hash_lo: source.hash_lo,
        source_hash_hi: source.hash_hi,
        source_slot_offset: None,
        source_wal_generation: source_cutoff.generation,
        source_clock: source_cutoff.high_watermark,
        old_topology_generation,
        new_topology_generation,
        children,
    };
    state.validate_child_ranges()?;
    let source_health = health_of(&state.source, "source").await?;
    if source_health.wal_generation != source_cutoff.generation
        || source_health.wal_high_watermark < source_cutoff.high_watermark
    {
        return Err(format!(
            "source WAL moved outside the baseline cutoff: built from generation {} clock {}, live generation {} clock {}",
            source_cutoff.generation,
            source_cutoff.high_watermark,
            source_health.wal_generation,
            source_health.wal_high_watermark
        ));
    }
    let shard = source_shard(&state, &source_health)?;
    state.source_slot_offset = Some(shard.slot_offset);
    for child in &mut state.children {
        if child.slot_offset == shard.slot_offset {
            return Err(format!(
                "child {} would start at id {}, where the source {} starts; the source stays up \
                 after the cutover, and nothing could tell the two apart, so give the children \
                 first ids of their own",
                child.addr, child.slot_offset, state.source
            ));
        }
        let health = health_of(&child.addr, "child").await?;
        let own = ShardIdentity {
            slot_offset: child.slot_offset,
            ..shard.clone()
        };
        crate::shard_name::confirm(health.shard.as_ref(), &own)
            .map_err(|error| format!("child {}: {error}", child.addr))?;
        child.base_vectors = health.num_vectors;
        child.base_document_slots = health.document_slots;
        child.applied_vectors = 0;
        child.applied_documents = 0;
    }
    Ok(state)
}

/// The shard that answers at the source's address, held to the one the state
/// was recorded for.
fn source_shard(
    state: &LiveReshardState,
    health: &HealthResponse,
) -> Result<ShardIdentity, String> {
    let shard = ShardIdentity {
        collection: health.collection.clone(),
        slot_offset: state.source_slot_offset.unwrap_or(health.slot_offset),
    };
    crate::shard_name::confirm(health.shard.as_ref(), &shard)
        .map_err(|error| format!("source {}: {error}", state.source))?;
    Ok(shard)
}

/// The source's counts at the end of the exported prefix.
struct LivePrefix {
    vectors: u64,
    documents: u64,
    scoring: String,
    slot_offset: u64,
}

/// A live tail in progress: the children's connections, and the state at
/// the last point of the log where no row lacked a part it still gets.
struct LiveTail {
    updated: LiveReshardState,
    children: Vec<ChildTail>,
}

/// Apply the next durable source prefix to already-installed child images.
/// The state is retry-safe across the flush/cursor-write crash window by
/// reconciling each child's actual append tips with the checkpointed tips.
///
/// The returned state stands at the end of the prefix, or before the first
/// row there whose vector had not been logged. The next round goes on from
/// that point.
pub async fn catch_up_children_once(state: &LiveReshardState) -> Result<LiveReshardState, String> {
    state.validate_child_ranges()?;
    let source_health = health_of(&state.source, "source").await?;
    let shard = source_shard(state, &source_health)?;
    if source_health.wal_generation != state.source_wal_generation {
        return Err(format!(
            "source WAL rotated from generation {} to {}; install a new baseline",
            state.source_wal_generation, source_health.wal_generation
        ));
    }
    if source_health.deleted_docs != 0 {
        return Err(
            "live child catch-up currently requires the append-only product contract; source has deletes"
                .to_string(),
        );
    }
    let mut tail = LiveTail::open(state, &shard).await?;
    let stream = shard_client(&state.source, &source_health, &shard)?
        .read_wal(ReadWalRequest {
            generation: state.source_wal_generation,
            after_clock: state.source_clock,
        })
        .await
        .map_err(|error| format!("read live source WAL: {error}"))?
        .into_inner();
    let (high_watermark, prefix) = tail.apply_stream(stream, state.source_clock).await?;
    if prefix.slot_offset != source_health.slot_offset {
        return Err("live WAL prefix slot offset differs from source health".to_string());
    }
    let documents = tail.finish(high_watermark, &prefix).await?;
    verify_documents(&tail.updated, documents).await?;
    Ok(tail.updated)
}

/// Hold the children's `documents` to the source's. The slot counts agree
/// also when a row's document is missing on its child, because the slot is
/// there without it. The source reports its documents only as of now, so
/// this compares them when nothing was written after `state`, as after the
/// last round before a cutover.
async fn verify_documents(state: &LiveReshardState, documents: u64) -> Result<(), String> {
    let source = health_of(&state.source, "source").await?;
    if state.covers(&source) && source.bm25_docs != documents {
        return Err(format!(
            "the live children hold {documents} documents, and the source {}; install a new \
             baseline",
            source.bm25_docs
        ));
    }
    Ok(())
}

impl LiveTail {
    async fn open(state: &LiveReshardState, source: &ShardIdentity) -> Result<Self, String> {
        let mut children = Vec::with_capacity(state.children.len());
        for child in &state.children {
            children.push(ChildTail::open(child, &source.collection).await?);
        }
        let mut updated = state.clone();
        updated.source_slot_offset = Some(source.slot_offset);
        Ok(Self { updated, children })
    }

    async fn apply_stream(
        &mut self,
        mut stream: tonic::Streaming<ReadWalResponse>,
        mut high_watermark: u64,
    ) -> Result<(u64, LivePrefix), String> {
        let mut prefix = None;
        while let Some(frame) = stream
            .message()
            .await
            .map_err(|error| format!("stream live source WAL: {error}"))?
        {
            high_watermark = frame.high_watermark;
            if frame.completed {
                prefix = Some(LivePrefix {
                    vectors: frame.num_vectors,
                    documents: frame.document_slots,
                    scoring: frame.scoring_fingerprint,
                    slot_offset: frame.slot_offset,
                });
                continue;
            }
            let record = WalRecord::decode(frame.record.as_slice())
                .map_err(|error| format!("decode live source WAL: {error}"))?;
            self.apply(record).await?;
        }
        let prefix = prefix
            .ok_or_else(|| "live child catch-up ended without a complete prefix".to_string())?;
        Ok((high_watermark, prefix))
    }

    async fn apply(&mut self, record: WalRecord) -> Result<(), String> {
        match record.op {
            Some(wal_record::Op::AddVectors(add)) => self.apply_vectors(add).await?,
            Some(wal_record::Op::AddDocuments(add)) => self.apply_documents(add).await?,
            Some(wal_record::Op::DeleteDocument(_)) | Some(wal_record::Op::Replacement(_)) => {
                return Err("live child catch-up refuses delete/replacement records".to_string());
            }
            Some(wal_record::Op::Snapshot(snapshot)) => {
                return Err(format!(
                    "source rotated from snapshot generation {}; rebuild the child baseline",
                    snapshot.source_generation
                ));
            }
            Some(wal_record::Op::Bind(binding)) => self.apply_binding(&binding).await?,
            Some(wal_record::Op::Flush(_)) => {
                for child in &mut self.children {
                    child.send_waiting().await?;
                }
            }
            None => {}
        }
        self.record(record.clock);
        Ok(())
    }

    /// Move the state to `clock` if every row up to it is whole.
    fn record(&mut self, clock: u64) {
        if !self.children.iter().all(ChildTail::is_whole) {
            return;
        }
        for (child, tail) in self.updated.children.iter_mut().zip(&self.children) {
            tail.record(child);
        }
        self.updated.source_clock = clock;
    }

    /// Every child becomes a primary of the source's collection, so each
    /// one takes the source's mapped binding, rows routed to it or not.
    async fn apply_binding(&mut self, binding: &LoggedBinding) -> Result<(), String> {
        for child in &mut self.children {
            child.bind(binding).await?;
        }
        Ok(())
    }

    async fn apply_vectors(&mut self, add: LoggedAddVectors) -> Result<(), String> {
        let batch = add
            .batch
            .ok_or_else(|| "WAL vector record has no batch".to_string())?;
        let dim = batch.dim as usize;
        if dim == 0 || !batch.vectors.len().is_multiple_of(dim) {
            return Err("live WAL vector record has invalid dimensions".to_string());
        }
        let rows = batch.vectors.len() / dim;
        if add.stable_routing_keys.len() != rows {
            return Err("live child catch-up requires one stable key per vector".to_string());
        }
        crate::multi_res_wal::decode_batch(&batch)?;
        for (offset, (vector, key)) in batch
            .vectors
            .chunks_exact(dim)
            .zip(&add.stable_routing_keys)
            .enumerate()
        {
            let child = &mut self.children[self.updated.route(key)?];
            let row = vector_row(&batch, offset, vector);
            child
                .take_vector(add.first_id + offset as u64, row, key)
                .await?;
        }
        Ok(())
    }

    async fn apply_documents(&mut self, add: LoggedAddDocuments) -> Result<(), String> {
        if add.stable_routing_keys.len() != add.documents.len() {
            return Err("live child catch-up requires one stable key per document".to_string());
        }
        let keyed = add.documents.into_iter().zip(&add.stable_routing_keys);
        for (id, (document, key)) in (add.first_id..).zip(keyed) {
            let child = &mut self.children[self.updated.route(key)?];
            child.take_document(id, document, key)?;
        }
        Ok(())
    }

    /// End a round whose prefix ends at `high_watermark`: flush every child,
    /// and hold them to the rows they were sent, to the source's prefix and
    /// to its scoring fingerprint. Returns how many documents they hold.
    async fn finish(&mut self, high_watermark: u64, prefix: &LivePrefix) -> Result<u64, String> {
        self.record(high_watermark);
        let mut documents = 0u64;
        for child in &mut self.children {
            child.flush_every_row().await?;
            let health = child.verified_health().await?;
            documents += health.bm25_docs;
            if health.scoring_fingerprint != prefix.scoring {
                return Err(format!(
                    "child {} scoring fingerprint differs from source",
                    child.addr()
                ));
            }
        }
        let rows: u64 = self.updated.children.iter().map(LiveChild::rows).sum();
        let source_rows = prefix.vectors.max(prefix.documents);
        if self.updated.source_clock == high_watermark && rows != source_rows {
            return Err(format!(
                "live child verification count mismatch: source {source_rows} rows, children {rows}"
            ));
        }
        Ok(documents)
    }
}
