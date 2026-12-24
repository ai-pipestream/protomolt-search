//! Vector source spans across a segmented shard's sealed parts and tail.

use super::Placement;
use super::SegmentedShard;

impl SegmentedShard {
    /// The source span of row `doc`'s vector in vector field `field`, read
    /// from whichever part holds the row.
    pub fn vector_span(&self, field: &str, doc: u32) -> Option<(u32, u32)> {
        match self.place(doc) {
            Placement::Sealed { part, local } => self.reader(part).vector_span(field, local),
            Placement::Frozen { local } => self.frozen_store().vector_span(field, local),
            Placement::Tail { local } => self.tail.vector_span(field, local),
        }
    }

    /// Record row `doc`'s vector span. A vector seals with its document,
    /// so its row is always in the open tail; a sealed or freezing row is
    /// an error that names it.
    pub fn set_vector_span(
        &mut self,
        field: &str,
        doc: u32,
        span: (u32, u32),
    ) -> Result<(), String> {
        self.check_vector_span_target(field, doc, span)?;
        match self.place(doc) {
            Placement::Tail { local } => self.tail.set_vector_span(field, local, span),
            _ => unreachable!("checked above: the row is in the open tail"),
        }
    }

    /// Every check [`Self::set_vector_span`] makes, without recording.
    pub fn check_vector_span_target(
        &self,
        field: &str,
        doc: u32,
        span: (u32, u32),
    ) -> Result<(), String> {
        match self.place(doc) {
            Placement::Tail { local } => self
                .tail
                .check_vector_span_target(field, local, span)
                .map_err(|error| format!("{error} (shard row {doc})")),
            _ => Err(format!(
                "vector field {field:?}: row {doc} is already sealed; its vector and span \
                 must arrive before the row seals"
            )),
        }
    }
}
