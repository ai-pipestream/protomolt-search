//! Source spans of a shard's vectors: for each vector field, the range of
//! the row's stored text its vector was embedded from.

use super::super::columns::{ColumnKind, VectorSpanStore};
use super::Bm25Store;

/// Check that `(start, end)` is a non-empty character range of row
/// `doc_id`'s stored `text` (UTF-8 byte offsets), naming the field and row
/// when it is not.
pub fn check_vector_span(
    field: &str,
    doc_id: u32,
    text: Option<&str>,
    (start, end): (u32, u32),
) -> Result<(), String> {
    let text = text.ok_or_else(|| {
        format!("vector field {field:?}: row {doc_id} has no stored text to span")
    })?;
    let in_text = start < end
        && (end as usize) <= text.len()
        && text.is_char_boundary(start as usize)
        && text.is_char_boundary(end as usize);
    if in_text {
        Ok(())
    } else {
        Err(format!(
            "vector field {field:?}: span [{start}, {end}) for row {doc_id} is not a \
             non-empty character range of its {}-byte stored text",
            text.len()
        ))
    }
}

impl Bm25Store {
    /// Record the source span of `doc_id`'s vector in vector field
    /// `field`: UTF-8 byte offsets `[start, end)` into the row's stored
    /// text. The span must be a non-empty character range inside that
    /// text, and a row takes one span per vector field.
    pub fn set_vector_span(
        &mut self,
        field: &str,
        doc_id: u32,
        (start, end): (u32, u32),
    ) -> Result<(), String> {
        self.check_vector_span_target(field, doc_id, (start, end))?;
        let vi = match self.columns.index(ColumnKind::VectorSpan, field) {
            Some(vi) => vi,
            None => {
                self.columns.vector_spans.push(VectorSpanStore::new(field));
                self.columns.vector_spans.len() - 1
            }
        };
        self.columns.set_vector_span(vi, doc_id, start, end);
        Ok(())
    }

    /// Every check [`Self::set_vector_span`] makes, without recording:
    /// a batch checks all its spans before anything changes.
    pub fn check_vector_span_target(
        &self,
        field: &str,
        doc_id: u32,
        span: (u32, u32),
    ) -> Result<(), String> {
        check_vector_span(field, doc_id, self.text(doc_id), span)?;
        if self.vector_span(field, doc_id).is_some() {
            return Err(format!(
                "vector field {field:?}: row {doc_id} already has a source span"
            ));
        }
        Ok(())
    }

    /// The source span of `doc_id`'s vector in vector field `field`.
    pub fn vector_span(&self, field: &str, doc_id: u32) -> Option<(u32, u32)> {
        let vi = self.columns.index(ColumnKind::VectorSpan, field)?;
        self.columns.vector_spans[vi].value(doc_id as usize)
    }

    /// Whether this store records source spans for vector field `field`.
    pub fn has_vector_spans(&self, field: &str) -> bool {
        self.columns.index(ColumnKind::VectorSpan, field).is_some()
    }
}

#[cfg(test)]
mod tests {
    use crate::postings::format::parse_integrity;
    use crate::postings::reader::validate_structure_v6;
    use crate::postings::{AnalyzedDoc, AnalyzedField, Bm25Store};

    /// A saved store whose one row `"zéta"` has the span `[0, 3)`, as
    /// file bytes plus where that span's end offset sits.
    fn saved() -> (Vec<u8>, usize, usize, bool) {
        let mut store = Bm25Store::new();
        store.add_document(
            0,
            "zéta".to_string(),
            AnalyzedDoc {
                fields: vec![AnalyzedField {
                    terms: vec![("t".into(), 1, Vec::new())],
                    length: 1,
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        store.set_vector_span("embedding", 0, (0, 3)).unwrap();
        let path = std::env::temp_dir().join(format!(
            "vector-span-validate-{}-{:?}.bm25",
            std::process::id(),
            std::thread::current().id()
        ));
        store.save(&path).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        let table = parse_integrity(&bytes).unwrap();
        let payload_len = table.payload_len as usize;
        // The span section is the payload's last: its one slot is the
        // final 8 payload bytes.
        let end_at = payload_len - 4;
        assert_eq!(bytes[end_at..payload_len], 3u32.to_le_bytes());
        (bytes, end_at, payload_len, table.base_v7)
    }

    #[test]
    fn validation_accepts_the_saved_span() {
        let (bytes, _, payload_len, v7) = saved();
        validate_structure_v6(&bytes[..payload_len], v7).unwrap();
    }

    #[test]
    fn validation_rejects_a_span_past_the_text_or_inside_a_character() {
        for (end, why) in [(6u32, "past the 5-byte text"), (2, "inside the two-byte é")] {
            let (mut bytes, end_at, payload_len, v7) = saved();
            bytes[end_at..end_at + 4].copy_from_slice(&end.to_le_bytes());
            let err = validate_structure_v6(&bytes[..payload_len], v7).unwrap_err();
            assert!(
                err.to_string()
                    .contains("vector field \"embedding\": slot 0 span"),
                "{why}: {err}"
            );
        }
    }
}
