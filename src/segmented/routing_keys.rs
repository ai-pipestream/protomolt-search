//! The key each row is routed by, across a segmented shard's sealed parts and
//! tail.

use super::Placement;
use super::SegmentedShard;

impl SegmentedShard {
    /// The key row `doc` is routed by, read from whichever part holds the
    /// row; `None` when it has none or its segment knows none.
    pub fn routing_key(&self, doc: u32) -> Option<&[u8]> {
        match self.place(doc) {
            Placement::Sealed { part, local } => self.reader(part).routing_key(local),
            Placement::Frozen { local } => self.frozen_store().routing_key(local),
            Placement::Tail { local } => self.tail.routing_key(local),
        }
    }

    /// Record row `doc`'s routing key. A row takes it before it seals, so a
    /// sealed or freezing row is an error that names it.
    pub fn set_routing_key(&mut self, doc: u32, key: &[u8]) -> Result<(), String> {
        match self.place(doc) {
            Placement::Tail { local } => self
                .tail
                .set_routing_key(local, key)
                .map_err(|error| format!("{error} (shard row {doc})")),
            _ => Err(format!(
                "row {doc} is already sealed; its routing key must arrive before that"
            )),
        }
    }
}
