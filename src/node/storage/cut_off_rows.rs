//! The end of a copy whose primary was lost in the middle of a catch-up round.
//!
//! A round brings documents and then their vectors, and the feed of the primary's log
//! ends with the last whole row. So a document that waits for its vector on a copy is
//! always from a round that was cut off. Its client has the answer of the old primary
//! and brings the vector to nobody else.

use std::ops::Range;

use crate::node::vectors::check_sealed_rows_have_vectors;
use crate::node::*;

impl ShardState {
    /// The slots of the documents whose vectors a round did not bring any more. None on
    /// a shard whose documents have no vectors on the primary either.
    fn cut_off_rows(&self) -> Range<u64> {
        let have_vectors = self.waiting.vectors_follow || !self.holds_no_vectors();
        let documents = self.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        match self.waits_from() {
            Some(first) if have_vectors && check_sealed_rows_have_vectors(self).is_ok() => {
                first..u64::from(documents)
            }
            _ => 0..0,
        }
    }
}

impl NodeServiceImpl {
    /// The rest of the round that is being replayed has vectors for its documents.
    pub(in crate::node) fn note_vectors_follow(&self) {
        write_shard(&self.state).waiting.vectors_follow = true;
    }

    /// Delete the rows that a cut-off round left without vectors, so the shard ends with
    /// its last whole row. Nobody writes to it yet: it was a copy until now.
    pub(in crate::node) fn end_with_a_whole_row(
        &self,
        guard: &mut ShardState,
    ) -> Result<(), Status> {
        let rows = guard.cut_off_rows();
        if rows.is_empty() {
            return Ok(());
        }
        let offset = self.config.slot_offset;
        let ids: Vec<u64> = rows.map(|slot| offset + slot).collect();
        let deleted = self.delete_documents_locked(guard, &ids, None)?.deleted;
        // Before the first vector of a shard they get their stand-ins once one comes.
        if !guard.holds_no_vectors() {
            self.close_deleted_rows(guard, u64::MAX, None)?;
        }
        if let ([first, ..], [.., last]) = (&ids[..], &ids[..]) {
            eprintln!(
                "shard at {offset}: this copy is the primary now, and the one before was lost \
                 while it sent the rows {first} to {last}. The vectors of these documents did \
                 not come, so they are deleted now ({deleted}). A client that still brings a \
                 vector for one is told to send the document again"
            );
        }
        Ok(())
    }
}
