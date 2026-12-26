//! Reading the rows a shard held when an earlier call read it.

use crate::node::*;
use crate::stats_identity::stale_stats_epoch_status;

/// The document rows one read covers.
pub(in crate::node) struct RowsRead {
    /// The rows left out, a bit each; none when every row is read.
    pub(in crate::node) deleted: Option<Arc<Vec<u64>>>,
    /// The first row past the read, when the shard holds rows past it.
    pub(in crate::node) end: Option<u32>,
}

impl RowsRead {
    pub(in crate::node) fn all(&self) -> bool {
        self.deleted.is_none() && self.end.is_none()
    }
}

impl ShardState {
    /// The document rows this state holds, for a later call to name.
    pub(in crate::node) fn rows_as_of(&self) -> Result<crate::pb::RowsAsOf, Status> {
        Ok(crate::pb::RowsAsOf {
            lifetime: self.stats_incarnation.bytes()?,
            revision: self.rows_history.revision(),
            documents: self.bm25.as_ref().map_or(0, |store| store.next_doc_id()),
        })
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
            return Ok(RowsRead {
                deleted: self.live_docs.words(),
                end: None,
            });
        };
        if as_of.lifetime != self.stats_incarnation.bytes()? {
            return Err(stale_stats_epoch_status(
                "the rows named are of another lifetime of this shard; refetch TermStats",
            ));
        }
        let Some(mut retired) = self.rows_history.retired_since(as_of.revision) else {
            return Err(stale_stats_epoch_status(format!(
                "rows were numbered anew, or more were deleted than this shard remembers, since \
                 revision {}; refetch TermStats",
                as_of.revision
            )));
        };
        // Only now: a shard whose rows were numbered anew may hold fewer.
        let held = self.bm25.as_ref().map_or(0, |store| store.next_doc_id());
        if as_of.documents > held {
            return Err(Status::invalid_argument(format!(
                "as_of names {} document rows; this shard holds {held}",
                as_of.documents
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
        })
    }
}
