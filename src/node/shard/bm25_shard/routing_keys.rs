//! The key each row of a [`Bm25Shard`] is routed by.

use super::*;

impl Bm25Shard {
    /// The key shard-local row `row` is routed by, if it has one.
    pub(crate) fn routing_key(&self, row: u32) -> Option<&[u8]> {
        match self {
            Bm25Shard::Building(s) => s.routing_key(row),
            Bm25Shard::Segmented(g) => g.routing_key(row),
        }
    }

    /// Record `row`'s key.
    pub(crate) fn set_routing_key(&mut self, row: u32, key: &[u8]) -> Result<(), String> {
        match self {
            Bm25Shard::Building(s) => s.set_routing_key(row, key),
            Bm25Shard::Segmented(g) => g.set_routing_key(row, key),
        }
    }
}
