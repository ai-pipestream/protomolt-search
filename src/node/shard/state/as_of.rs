//! Reading the rows a shard held when an earlier call read it.

use crate::node::*;
use crate::stats_identity::stale_stats_epoch_status;

/// The version of a shard's rows a vector read names, on the shard whose
/// first row id is `slot_offset`.
#[derive(Clone, Copy)]
pub(in crate::node) struct AsOf<'a> {
    pub(in crate::node) rows: &'a crate::pb::RowsAsOf,
    pub(in crate::node) slot_offset: u64,
}

impl<'a> AsOf<'a> {
    pub(in crate::node) fn named(
        rows: Option<&'a crate::pb::RowsAsOf>,
        slot_offset: u64,
    ) -> Option<Self> {
        rows.map(|rows| Self { rows, slot_offset })
    }
}

/// The rows one read covers.
pub(in crate::node) struct RowsRead {
    /// The rows left out, a bit each; none when every row is read.
    pub(in crate::node) deleted: Option<Arc<Vec<u64>>>,
    /// The first document row past the read, when the shard holds rows past
    /// it.
    pub(in crate::node) end: Option<u32>,
    /// The first vector row past the read, when the shard holds rows past it.
    pub(in crate::node) vector_end: Option<u32>,
}

impl RowsRead {
    /// Whether the read covers every document row.
    pub(in crate::node) fn all(&self) -> bool {
        self.deleted.is_none() && self.end.is_none()
    }

    /// The document rows of the read, deleted ones included.
    pub(in crate::node) fn documents(&self, guard: &ShardState) -> usize {
        self.end.unwrap_or_else(|| guard.document_rows()) as usize
    }

    /// The rows of the read, of a document or of a vector.
    pub(in crate::node) fn rows(&self, guard: &ShardState) -> u64 {
        let vectors = self.vectors(guard.vector_rows() as usize);
        vectors.max(self.documents(guard)) as u64
    }

    /// The vector rows of the read among a shard's first `held` ones.
    pub(in crate::node) fn vectors(&self, held: usize) -> usize {
        self.vector_end.map_or(held, |end| held.min(end as usize))
    }

    /// Refuse a filtered read of vectors whose documents came after it: the
    /// filter would judge those rows by columns they did not have yet.
    pub(super) fn check_documents_beside(&self, vectors: usize) -> Result<(), Status> {
        match self.end {
            Some(end) if (end as usize) < self.vectors(vectors) => {
                Err(stale_stats_epoch_status(format!(
                    "documents were added since for vector rows from {end} on; refetch TermStats"
                )))
            }
            _ => Ok(()),
        }
    }

    pub(in crate::node) fn is_deleted(&self, slot: usize) -> bool {
        let word = self.deleted.as_ref().and_then(|words| words.get(slot / 64));
        word.is_some_and(|word| word >> (slot % 64) & 1 != 0)
    }
}

impl ShardState {
    /// The rows this state holds, for a later call to name.
    pub(in crate::node) fn rows_as_of(&self) -> Result<crate::pb::RowsAsOf, Status> {
        Ok(crate::pb::RowsAsOf {
            lifetime: self.stats_incarnation.bytes()?,
            revision: self.rows_history.revision(),
            documents: self.document_rows(),
            vectors: self.vector_rows(),
        })
    }

    /// As [`Self::data_version`], and empty for a read of an earlier version.
    pub(in crate::node) fn data_version_read(
        &self,
        as_of: Option<&crate::pb::RowsAsOf>,
    ) -> Result<Vec<u8>, Status> {
        match as_of {
            Some(named) if *named != self.rows_as_of()? => Ok(Vec::new()),
            _ => self.data_version(),
        }
    }

    pub(super) fn document_rows(&self) -> u32 {
        self.bm25.as_ref().map_or(0, |store| store.next_doc_id())
    }

    /// A shard that keeps the original vectors of a clustered collection has
    /// no index of its own.
    pub(in crate::node) fn vector_rows(&self) -> u32 {
        let indexed = self.index.as_ref().map_or(0, VectorIndex::len);
        let exact = self.exact_vectors.as_ref().map_or(0, ExactVectorStore::len);
        indexed.max(exact) as u32
    }

    /// Whether no row of the shard has a vector. `vector_rows` counts the
    /// rows of a sealed segment that holds documents only.
    pub(in crate::node) fn holds_no_vectors(&self) -> bool {
        match &self.index {
            Some(index) => index.vector_rows().iter().all(|(_, rows)| *rows == 0),
            None => self
                .exact_vectors
                .as_ref()
                .is_none_or(ExactVectorStore::is_empty),
        }
    }

    /// The rows a call reads that answers with the statistics version of what
    /// it read, and that version: the one `as_of` names under the claim it
    /// came with, or this state's.
    pub(in crate::node) fn rows_and_epoch(
        &self,
        as_of: Option<AsOf<'_>>,
        expected_epoch: u64,
        expected_incarnation: &[u8],
    ) -> Result<(RowsRead, u64), Status> {
        let slot_offset = as_of.map_or(0, |named| named.slot_offset);
        let named = as_of.map(|named| named.rows);
        let rows = self.rows_for(named, expected_epoch, expected_incarnation, slot_offset)?;
        self.check_claim(as_of, expected_epoch, expected_incarnation)?;
        Ok((rows, as_of.map_or(self.stats_epoch, |_| expected_epoch)))
    }

    /// Refuse a claim that is not of this state, or not one the version
    /// `as_of` names could have come with.
    pub(in crate::node) fn check_claim(
        &self,
        as_of: Option<AsOf<'_>>,
        expected_epoch: u64,
        expected_incarnation: &[u8],
    ) -> Result<(), Status> {
        let Some(AsOf { rows: named, .. }) = as_of else {
            return self.check_stats_epoch(expected_epoch, expected_incarnation);
        };
        self.check_lifetime(named)?;
        if expected_epoch == 0 || expected_incarnation != named.lifetime {
            return Err(Status::invalid_argument(
                "as_of needs the statistics claim it was given with",
            ));
        }
        if expected_epoch > self.stats_epoch {
            return Err(Status::invalid_argument(format!(
                "as_of came with epoch {expected_epoch}; this shard is at {}",
                self.stats_epoch
            )));
        }
        Ok(())
    }

    fn check_lifetime(&self, named: &crate::pb::RowsAsOf) -> Result<(), Status> {
        if named.lifetime == self.stats_incarnation.bytes()? {
            return Ok(());
        }
        Err(stale_stats_epoch_status(
            "the rows named are of another lifetime of this shard; refetch TermStats",
        ))
    }

    /// The rows this state holds, as a read covers them.
    pub(in crate::node) fn rows_now(&self) -> RowsRead {
        RowsRead {
            deleted: self.live_docs.words(),
            end: None,
            vector_end: None,
        }
    }

    /// The rows a scoring call reads: those of the version `as_of` names, or
    /// the current ones under the call's statistics claim. Must be called
    /// under the guard the scoring reads through. `slot_offset` is this
    /// shard's first document id.
    pub(in crate::node) fn rows_for(
        &self,
        as_of: Option<&crate::pb::RowsAsOf>,
        expected_epoch: u64,
        expected_incarnation: &[u8],
        slot_offset: u64,
    ) -> Result<RowsRead, Status> {
        let Some(as_of) = as_of else {
            self.check_stats_epoch(expected_epoch, expected_incarnation)?;
            return Ok(self.rows_now());
        };
        self.check_lifetime(as_of)?;
        let Some(mut retired) = self.rows_history.retired_since(as_of.revision) else {
            return Err(stale_stats_epoch_status(format!(
                "rows were numbered anew, or more were deleted than this shard remembers, since \
                 revision {}; refetch TermStats",
                as_of.revision
            )));
        };
        // Only now: a shard whose rows were numbered anew may hold fewer.
        let (held, vectors) = (self.document_rows(), self.vector_rows());
        if as_of.documents > held || as_of.vectors > vectors {
            return Err(Status::invalid_argument(format!(
                "as_of names {} document rows and {} vector rows; this shard holds {held} and \
                 {vectors}",
                as_of.documents, as_of.vectors
            )));
        }
        // Most reads find no row retired since, and copy nothing.
        let deleted = match retired.next() {
            None => self.live_docs.words(),
            Some(first) => {
                let slots = std::iter::once(first).chain(retired);
                let slots = slots.map(|id| (id - slot_offset) as usize);
                self.live_docs.without(slots).words()
            }
        };
        Ok(RowsRead {
            deleted,
            end: (as_of.documents < held).then_some(as_of.documents),
            vector_end: (as_of.vectors < vectors).then_some(as_of.vectors),
        })
    }
}
