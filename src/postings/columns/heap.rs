//! What the heap column tables take in memory.

use crate::heap_size::{allocated, hash_entry, vec_bytes};

use super::ColumnSet;

/// The bytes `value` took in a dictionary that held `before` values and now
/// holds `after`: nothing when it was known, else its two copies, one in
/// ordinal order and one in the index over them.
pub(super) fn interned(before: usize, after: usize, value: &str) -> u64 {
    const SLOTS: u64 = size_of::<String>() as u64 + hash_entry(size_of::<(String, u32)>());
    match after - before {
        0 => 0,
        _ => 2 * allocated(value.len()) + SLOTS,
    }
}

/// The bytes row `doc_id`'s entries take in a map column.
pub(super) fn row<T>(pairs: &[Vec<T>], doc_id: u32) -> u64 {
    pairs.get(doc_id as usize).map_or(0, vec_bytes)
}

impl ColumnSet {
    /// The heap bytes of every table: the per-row slots at their capacity,
    /// and what the dictionaries and map entries took when they were set.
    pub(in crate::postings) fn heap_bytes(&self) -> u64 {
        fn sum(tables: impl Iterator<Item = u64>) -> u64 {
            tables.sum()
        }
        self.entry_bytes
            + sum(self.facets.iter().map(|c| vec_bytes(&c.ords)))
            + sum(self.numerics.iter().map(|c| vec_bytes(&c.vals)))
            + sum(self.map_facets.iter().map(|c| vec_bytes(&c.pairs)))
            + sum(self.map_numerics.iter().map(|c| vec_bytes(&c.pairs)))
            + sum(self.map_integers.iter().map(|c| c.table_bytes()))
            + sum(self.map_unsigned_integers.iter().map(|c| c.table_bytes()))
            + sum(self
                .integers
                .iter()
                .map(|c| vec_bytes(&c.vals) + vec_bytes(&c.present)))
            + sum(self
                .unsigned_integers
                .iter()
                .map(|c| vec_bytes(&c.vals) + vec_bytes(&c.present)))
            + sum(self.geos.iter().map(|c| vec_bytes(&c.vals)))
            + sum(self.vector_spans.iter().map(|c| vec_bytes(&c.vals)))
            + self.routing_keys.heap_bytes()
    }
}
