//! What a heap store takes in memory, counted as rows arrive.

use std::collections::BTreeMap;

use super::super::Posting;
use super::Bm25Store;
use crate::heap_size::{allocated, buffer, tree_entry, vec_bytes};

type Postings = BTreeMap<String, Vec<Posting>>;

/// One dictionary entry without its postings.
fn term_bytes(length: usize) -> u64 {
    allocated(length) + tree_entry(size_of::<(String, Vec<Posting>)>())
}

/// What one posting holds beyond its slot in the list.
fn posting_bytes(posting: &Posting) -> u64 {
    vec_bytes(&posting.offsets) + vec_bytes(&posting.positions) + vec_bytes(&posting.pos_lengths)
}

/// Append `posting` to `term`'s list; returns the heap bytes that took.
pub(super) fn append(postings: &mut Postings, term: String, posting: Posting) -> u64 {
    let term_bytes = term_bytes(term.capacity());
    let list = postings.entry(term).or_default();
    let first = if list.is_empty() { term_bytes } else { 0 };
    let held = vec_bytes(list);
    let own = posting_bytes(&posting);
    list.push(posting);
    first + own + (vec_bytes(list) - held)
}

/// What one document's SPLADE impacts take: a slot per impact, twice for a
/// list's spare room.
pub(super) fn impacts(impacts: &[(String, u16)]) -> u64 {
    buffer::<(u32, u16)>(2 * impacts.len())
}

impl Bm25Store {
    /// The heap bytes this store takes, from counts kept as rows arrive: no
    /// row is read. A store read back from a file counts its tables and the
    /// rows added since.
    pub fn heap_bytes(&self) -> u64 {
        let fields: u64 = self
            .fields
            .iter()
            .map(|field| {
                field.entry_bytes + vec_bytes(&field.doc_lengths) + vec_bytes(&field.doc_sentences)
            })
            .sum();
        fields
            + self.text_bytes
            + vec_bytes(&self.texts)
            + self.lineages.heap_bytes()
            + self.columns.heap_bytes()
            + self.sources.heap_bytes()
    }
}
