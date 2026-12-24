//! Per-row vector source spans: for one vector field, the `[start, end)`
//! UTF-8 byte range of the row's stored text that the row's vector was
//! computed from.

use std::io::{self, Write};

use super::super::format::write_u32;

/// The pair marking "this row has no span" in a vector-span column. A
/// present span is never empty (`start < end`), so `(0, 0)` cannot be one.
pub const VECTOR_SPAN_ABSENT: (u32, u32) = (0, 0);

/// The column-table entry name for `field`'s spans. The prefix keeps the
/// entry out of the name space of user columns.
pub fn vector_span_entry_name(field: &str) -> String {
    format!("{VECTOR_SPAN_PREFIX}{field}")
}

/// The prefix of every vector-span entry name.
pub const VECTOR_SPAN_PREFIX: &str = "vector-span:";

/// One vector field's span column: a per-slot `(start, end)` pair at a
/// fixed 8 B stride, [`VECTOR_SPAN_ABSENT`] for a row with no span.
#[derive(Debug)]
pub(in crate::postings) struct VectorSpanStore {
    /// The vector field the spans belong to (not the entry name).
    pub(in crate::postings) field: String,
    /// Per-slot spans. May be shorter than the slot count; missing
    /// trailing slots read as absent.
    pub(in crate::postings) vals: Vec<(u32, u32)>,
}

impl VectorSpanStore {
    pub(in crate::postings) fn new(field: &str) -> Self {
        Self {
            field: field.to_string(),
            vals: Vec::new(),
        }
    }

    /// The column-table entry name.
    pub(in crate::postings) fn entry_name(&self) -> String {
        vector_span_entry_name(&self.field)
    }

    pub(in crate::postings) fn value(&self, slot: usize) -> Option<(u32, u32)> {
        match self.vals.get(slot).copied() {
            None | Some(VECTOR_SPAN_ABSENT) => None,
            some => some,
        }
    }

    /// Record `doc_id`'s span. Callers check the span against the row's
    /// text first and turn a bad one into a refusal; here an empty span or
    /// a second span for one row is a bug and panics.
    pub(in crate::postings) fn set(&mut self, doc_id: u32, start: u32, end: u32) {
        assert!(
            start < end,
            "vector field {:?}: empty span [{start}, {end}) for doc {doc_id}",
            self.field
        );
        let slot = doc_id as usize;
        if self.vals.len() <= slot {
            self.vals.resize(slot + 1, VECTOR_SPAN_ABSENT);
        }
        assert_eq!(
            self.vals[slot], VECTOR_SPAN_ABSENT,
            "doc {doc_id} already has a span for vector field {:?}",
            self.field
        );
        self.vals[slot] = (start, end);
    }

    /// Write the `n_slots x (u32 start, u32 end)` section.
    pub(in crate::postings) fn write_section(
        &self,
        w: &mut impl Write,
        n_slots: usize,
    ) -> io::Result<()> {
        for slot in 0..n_slots {
            let (start, end) = self.vals.get(slot).copied().unwrap_or(VECTOR_SPAN_ABSENT);
            write_u32(w, start)?;
            write_u32(w, end)?;
        }
        Ok(())
    }
}
