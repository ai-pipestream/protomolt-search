//! Appending analyzed documents to the heap store.

use super::{heap, Bm25Store, FieldStore};
use crate::heap_size::{allocated, vec_bytes};
use crate::postings::{clone_parallel_ordinals, AnalyzedDoc, AnalyzedField, DocLineage, Posting};

impl Bm25Store {
    /// Append one analyzed document with the given local doc id.
    ///
    /// `doc_id` must be `>= next_doc_id()` (append-only); ids above the
    /// current tip create sparse slots, which is how the vector and
    /// document sides share one positional id space.
    pub fn add_document(&mut self, doc_id: u32, text: String, doc: AnalyzedDoc) {
        self.add_document_with_lineage(doc_id, text, doc, None);
    }

    /// Like [`Self::add_document`], with corpus lineage attached. Panics
    /// where [`Self::try_add_document_with_lineage`] refuses; for callers
    /// that assign the ids themselves.
    pub fn add_document_with_lineage(
        &mut self,
        doc_id: u32,
        text: String,
        doc: AnalyzedDoc,
        lineage: Option<DocLineage>,
    ) {
        if let Err(refusal) = self.try_add_document_with_lineage(doc_id, text, doc, lineage) {
            panic!("{refusal}");
        }
    }

    /// Like [`Self::add_document_with_lineage`], but refuses what
    /// [`Self::check_document`] refuses and leaves the store unchanged.
    pub fn try_add_document_with_lineage(
        &mut self,
        doc_id: u32,
        text: String,
        doc: AnalyzedDoc,
        lineage: Option<DocLineage>,
    ) -> Result<(), String> {
        self.check_document(doc_id, &doc)?;
        let slot = doc_id as usize;
        self.lineages.set(slot, lineage)?;
        for field in &mut self.fields {
            field.doc_lengths.resize(slot + 1, 0);
            if field.sentences {
                field.doc_sentences.resize_with(slot + 1, Vec::new);
            }
        }
        self.texts.resize_with(slot + 1, || None);
        self.text_bytes += allocated(text.capacity());
        self.texts[slot] = Some(text);
        for (fi, analyzed) in doc.fields.into_iter().enumerate() {
            self.fields[fi].record_analyzed(doc_id, analyzed);
        }
        Ok(())
    }

    /// Whether `doc` can be added at `doc_id`: the id is unused, the
    /// document carries no more fields than the store has, and every field
    /// that keeps sentence spans or positions receives them.
    pub fn check_document(&self, doc_id: u32, doc: &AnalyzedDoc) -> Result<(), String> {
        if (doc_id as usize) < self.texts.len() {
            return Err(format!("doc id {doc_id} already used"));
        }
        if doc.fields.len() > self.fields.len() {
            return Err(format!(
                "document carries {} fields, store has {}",
                doc.fields.len(),
                self.fields.len()
            ));
        }
        for (field, analyzed) in self.fields.iter().zip(&doc.fields) {
            let missing = if field.sentences && analyzed.sentences.is_none() {
                "sentence spans"
            } else if field.positions && analyzed.positions.is_none() {
                "positions"
            } else {
                continue;
            };
            return Err(format!(
                "field {:?} keeps {missing} but the document carried none",
                field.name
            ));
        }
        Ok(())
    }
}

impl FieldStore {
    fn record_analyzed(&mut self, doc_id: u32, analyzed: AnalyzedField) {
        let slot = doc_id as usize;
        self.doc_lengths[slot] = analyzed.length;
        self.total_length += u64::from(analyzed.length);
        if self.sentences {
            self.doc_sentences[slot] = analyzed.sentences.unwrap_or_else(|| {
                panic!(
                    "field {:?} keeps sentence spans but the document carried none",
                    self.name
                )
            });
            self.entry_bytes += vec_bytes(&self.doc_sentences[slot]);
        }
        let positions = if self.positions {
            Some(analyzed.positions.unwrap_or_else(|| {
                panic!(
                    "field {:?} keeps positions but the document carried none",
                    self.name
                )
            }))
        } else {
            None
        };
        let pos_lengths = if self.positions {
            if analyzed.pos_lengths.is_some() {
                self.has_lattice = true;
            }
            analyzed.pos_lengths
        } else {
            None
        };
        if !analyzed.splade.is_empty() {
            self.splade
                .get_or_insert_with(Default::default)
                .insert_doc(doc_id, analyzed.splade_scale_bits, &analyzed.splade)
                .expect("valid SPLADE document impacts");
            self.entry_bytes += heap::impacts(&analyzed.splade);
        }
        for (ti, (term, tf, offsets)) in analyzed.terms.into_iter().enumerate() {
            let positions = clone_parallel_ordinals(&positions, ti, offsets.len(), "positions");
            let pos_lengths =
                clone_parallel_ordinals(&pos_lengths, ti, offsets.len(), "pos_lengths");
            let posting = Posting {
                doc_id,
                tf,
                offsets,
                positions,
                pos_lengths,
            };
            self.entry_bytes += heap::append(&mut self.postings, term, posting);
        }
    }
}

/// A part still being written is read forward.
impl crate::filter_bits::PartNumbers for Bm25Store {
    fn int_value(&self, column: usize, row: u32) -> Option<i64> {
        (column < self.integer_count())
            .then(|| self.integer_value(column, row))
            .flatten()
    }
    fn uint_value(&self, column: usize, row: u32) -> Option<u64> {
        (column < self.unsigned_integer_count())
            .then(|| self.unsigned_integer_value(column, row))
            .flatten()
    }
    fn f64_value(&self, column: usize, row: u32) -> Option<f64> {
        (column < self.numeric_count())
            .then(|| self.numeric_value(column, row))
            .flatten()
    }
}
