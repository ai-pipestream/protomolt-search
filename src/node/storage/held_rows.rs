//! The rows in a shard's files, to compare a log with that the shard gave up.

use std::path::Path;

use crate::exact_vectors::ExactVectorStore;
use crate::node::timestamp_to_epoch_micros;
use crate::pb::wal::LoggedBinding;
use crate::pb::{AddDocumentsRequest, IntegerValue};
use crate::postings::{Bm25Index, Bm25Reader};
use crate::reconcile::open_child;
use crate::reshard::{open_segment_exact, reconstruct_document, SegmentSourceShard, SourceTables};
use crate::segments::COMPACTED;

/// The catalog of a shard, read for one comparison. Without one that can be read there is no
/// row.
pub(super) struct HeldInFiles {
    shard: Result<(SegmentSourceShard, SourceTables), String>,
    /// The exact vectors of the segment asked for last.
    vectors: Option<(usize, ExactVectorStore)>,
}

impl HeldInFiles {
    pub(super) fn open(index_path: &Path) -> Self {
        Self {
            shard: open_child(index_path),
            vectors: None,
        }
    }

    /// The segment that has row `slot`, and its number in there.
    fn place(&self, slot: u64) -> Option<(usize, u32)> {
        let (shard, _) = self.shard.as_ref().ok()?;
        let set = &shard.set;
        let segment = (0..set.len()).find(|i| {
            let segment = set.metadata(*i);
            (segment.base_label..segment.base_label + segment.rows).contains(&slot)
        })?;
        let row = slot - set.metadata(segment).base_label;
        Some((segment, u32::try_from(row).ok()?))
    }

    /// The document of row `slot`, if it can be compared with `logged`.
    fn document(&self, slot: u64, logged: &AddDocumentsRequest) -> Option<AddDocumentsRequest> {
        let (segment, row) = self.place(slot)?;
        let (shard, tables) = self.shard.as_ref().ok()?;
        let store = shard.set.bm25(segment);
        if !store.has_document(row) || !have_one_text(store, row, logged) {
            return None;
        }
        reconstruct_document(store, row, tables, true).ok()
    }
}

/// Whether the text of the row is all that was searched in it, like the text of `logged` in
/// that document. Of another field, a shard keeps the words and not the text, so nobody can
/// tell whether it is the one that was logged.
fn have_one_text(store: &Bm25Reader, row: u32, logged: &AddDocumentsRequest) -> bool {
    // These fields are made from the text.
    let is_made = |name: &str| {
        name == logged.phrase_field
            || name == logged.cased_field
            || logged.bigram_fields.iter().any(|it| it.field == name)
    };
    let mut others = (1..store.field_count()).filter(|field| !is_made(store.field_name(*field)));
    logged.fields.is_empty() && others.all(|field| store.field(field).doc_length(row) == 0)
}

/// Whether every value of `held` is among those of `logged`, and every field that `logged`
/// has a value in is in `held` too. The two list them in their own order.
fn agree<V, K: PartialEq>(
    held: &[V],
    logged: &[V],
    key: impl Fn(&V) -> K,
    same: impl Fn(&V, &V) -> bool,
) -> bool {
    held.iter()
        .all(|it| logged.iter().any(|other| same(it, other)))
        && (logged.iter()).all(|it| held.iter().any(|other| key(it) == key(other)))
}

fn same_number(a: f64, b: f64) -> bool {
    a.to_bits() == b.to_bits()
}

/// The integers that `logged` was stored with: a timestamp is one too.
fn integers_of(logged: &AddDocumentsRequest) -> Vec<IntegerValue> {
    let instants = logged.timestamps.iter().filter_map(|it| {
        let value = timestamp_to_epoch_micros(&it.field, it.value.as_ref()?).ok()?;
        let field = it.field.clone();
        Some(IntegerValue { field, value })
    });
    logged.integers.iter().cloned().chain(instants).collect()
}

/// Whether the columns of a row are those of the document that was logged.
fn has_columns_of(held: &AddDocumentsRequest, logged: &AddDocumentsRequest) -> bool {
    agree(
        &held.facets,
        &logged.facets,
        |it| it.field.clone(),
        |a, b| a == b,
    ) && agree(
        &held.integers,
        &integers_of(logged),
        |it| it.field.clone(),
        |a, b| a == b,
    ) && agree(
        &held.unsigned_integers,
        &logged.unsigned_integers,
        |it| it.field.clone(),
        |a, b| a == b,
    ) && agree(
        &held.numerics,
        &logged.numerics,
        |it| it.field.clone(),
        |a, b| a.field == b.field && same_number(a.value, b.value),
    ) && agree(
        &held.geo_points,
        &logged.geo_points,
        |it| it.field.clone(),
        |a, b| a.field == b.field && same_number(a.lat, b.lat) && same_number(a.lon, b.lon),
    ) && has_maps_of(held, logged)
}

fn has_maps_of(held: &AddDocumentsRequest, logged: &AddDocumentsRequest) -> bool {
    agree(
        &held.map_facets,
        &logged.map_facets,
        |it| (it.field.clone(), it.key.clone()),
        |a, b| a == b,
    ) && agree(
        &held.map_integers,
        &logged.map_integers,
        |it| (it.field.clone(), it.key.clone()),
        |a, b| a == b,
    ) && agree(
        &held.map_unsigned_integers,
        &logged.map_unsigned_integers,
        |it| (it.field.clone(), it.key.clone()),
        |a, b| a == b,
    ) && agree(
        &held.map_numerics,
        &logged.map_numerics,
        |it| (it.field.clone(), it.key.clone()),
        |a, b| a.field == b.field && a.key == b.key && same_number(a.value, b.value),
    )
}

impl crate::wal::HeldRows for HeldInFiles {
    /// A compaction numbers the rows anew. One that a log knew of began another log.
    fn is_renumbered(&self) -> bool {
        self.shard.as_ref().is_ok_and(|(shard, _)| {
            let mut segments = (0..shard.set.len()).map(|i| shard.set.metadata(i));
            segments.any(|it| it.segment_id.starts_with(COMPACTED))
        })
    }

    fn has_document(&mut self, slot: u64, document: &AddDocumentsRequest) -> bool {
        self.document(slot, document).is_some_and(|held| {
            // Which columns are derived, and how, is in the manifest of the log, which has to
            // be this node's.
            held.text == document.text
                && held.lineage == document.lineage
                && held.identity == document.identity
                && held.original_source == document.original_source
                && held.source_chunk_ordinal == document.source_chunk_ordinal
                && has_columns_of(&held, document)
        })
    }

    fn has_vector(&mut self, slot: u64, vector: &[f32]) -> bool {
        let Some((segment, row)) = self.place(slot) else {
            return false;
        };
        if self.vectors.as_ref().is_none_or(|(of, _)| *of != segment) {
            let shard = self.shard.as_ref().ok().map(|(shard, _)| shard);
            let opened = shard.and_then(|it| open_segment_exact(it, segment).ok().flatten());
            self.vectors = opened.map(|store| (segment, store));
        }
        let store = self.vectors.as_ref().map(|(_, store)| store);
        let held = store.and_then(|it| it.row_values(row as usize, row as usize + 1).ok());
        held.is_some_and(|held| {
            held.len() == vector.len()
                && (held.iter().zip(vector)).all(|(a, b)| a.to_bits() == b.to_bits())
        })
    }

    fn is_deleted(&self, slot: u64) -> bool {
        self.place(slot).is_some_and(|(segment, row)| {
            let shard = self.shard.as_ref().ok().map(|(shard, _)| shard);
            shard.is_some_and(|it| !it.is_live(segment, row, slot))
        })
    }

    fn deleted(&self) -> std::io::Result<Vec<u64>> {
        let (shard, _) = self
            .shard
            .as_ref()
            .map_err(|e| std::io::Error::other(e.as_str()))?;
        let mut deleted = Vec::new();
        for i in 0..shard.set.len() {
            let first = shard.set.metadata(i).base_label;
            for row in 0..shard.set.metadata(i).rows {
                if !shard.is_live(i, row as u32, first + row) {
                    deleted.push(first + row);
                }
            }
        }
        Ok(deleted)
    }

    fn is_bound_by(&self, binding: &LoggedBinding) -> bool {
        let shard = self.shard.as_ref().ok().map(|(shard, _)| shard);
        let held = shard.and_then(|it| it.set.manifest().binding.clone());
        held.is_some_and(|held| held.protobuf == prost::Message::encode_to_vec(binding))
    }
}
