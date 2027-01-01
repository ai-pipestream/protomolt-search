//! The key a split routes each row by, kept with the row's document.

use super::Bm25Store;

impl Bm25Store {
    /// Record the key that `row` is routed by. The document and the vector
    /// of a row both bring it, in either order, so the same key again
    /// changes nothing; another one is refused. The row needs no document.
    pub fn set_routing_key(&mut self, row: u32, key: &[u8]) -> Result<(), String> {
        self.columns.routing_keys.set(row, key)
    }

    /// The key `row` is routed by, if it has one.
    pub fn routing_key(&self, row: u32) -> Option<&[u8]> {
        self.columns.routing_keys.get(row)
    }
}
