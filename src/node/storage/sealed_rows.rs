//! Which rows of a shard its catalog seals, and what a copy has that holds
//! those alone.

use crate::node::*;

/// The durable row prefix: rows the sealed catalog owns, never the
/// volatile heap tail. A frozen-but-unpublished part is not durable
/// either, so its base bounds the prefix while one exists.
pub(in crate::node) fn sealed_rows(guard: &ShardState) -> u64 {
    match guard.bm25.as_ref() {
        Some(Bm25Shard::Segmented(shard)) => u64::from(
            shard
                .frozen()
                .map_or_else(|| shard.tail_base(), |(base, _, _)| base),
        ),
        _ => match guard.index.as_ref().and_then(VectorIndex::as_segmented) {
            Some(provider) => provider
                .frozen()
                .map_or_else(|| provider.tail_base(), |(base, _, _)| base)
                as u64,
            None => physical_rows(guard),
        },
    }
}

/// The rows of the shard that no segment holds.
pub(in crate::node) fn unsealed_rows(guard: &ShardState) -> u64 {
    guard.rows_with_the_log().saturating_sub(sealed_rows(guard))
}

/// The sealed rows as a copy of the shard has them. What was deleted after
/// the flush marker in force is live in it; that includes every delete of a
/// row that is not sealed.
pub(in crate::node) struct SealedRows {
    pub(in crate::node) vectors: u64,
    pub(in crate::node) documents: u64,
    pub(in crate::node) live: u64,
    pub(in crate::node) deleted: u64,
}

impl SealedRows {
    pub(in crate::node) fn of(guard: &ShardState, slot_offset: u64) -> Self {
        let rows = sealed_rows(guard);
        let durable = durable_live_docs(guard, slot_offset);
        let live_docs = durable.as_ref().unwrap_or(&guard.live_docs);
        // Without a log, those of the other rows are still among them.
        let others = guard.rows_with_the_log().saturating_sub(rows);
        let deleted_others = live_docs.slice(rows as usize, others as usize);
        let deleted = live_docs.deleted_count() - deleted_others.deleted_count();
        Self {
            vectors: guard.index.as_ref().map_or(0, |_| rows),
            documents: guard.bm25.as_ref().map_or(0, |_| rows),
            live: rows - deleted,
            deleted,
        }
    }
}
