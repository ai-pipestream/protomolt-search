//! Vector source span accessors of [`Bm25Shard`].

use super::*;

impl Bm25Shard {
    /// Record shard-local row `doc`'s vector span, checked against the
    /// row's stored text.
    pub(crate) fn set_vector_span(
        &mut self,
        field: &str,
        doc: u32,
        span: (u32, u32),
    ) -> Result<(), String> {
        match self {
            Bm25Shard::Building(s) => s.set_vector_span(field, doc, span),
            Bm25Shard::Segmented(g) => g.set_vector_span(field, doc, span),
        }
    }

    /// Every check [`Self::set_vector_span`] makes, without recording.
    pub(crate) fn check_vector_span_target(
        &self,
        field: &str,
        doc: u32,
        span: (u32, u32),
    ) -> Result<(), String> {
        match self {
            Bm25Shard::Building(s) => s.check_vector_span_target(field, doc, span),
            Bm25Shard::Segmented(g) => g.check_vector_span_target(field, doc, span),
        }
    }
}
