//! A shard begins to lead: from then on it takes the rows of clients.

use super::*;

impl NodeServiceImpl {
    /// This is the primary copy, and clients write to it. A record of another
    /// log that is being applied is in the shard before this returns; any that
    /// comes after is refused. Whether the shard did not lead before.
    pub fn lead(&self) -> bool {
        if matches!(self.role(), Role::Leads(_)) {
            return false;
        }
        let mut shard = self.write_awaited();
        self.hold_a_log_that_took_over(&mut shard);
        self.begin_to_lead();
        true
    }

    /// [`Self::lead`], with what the shard held as it began to lead: its vector
    /// slots, document slots and deleted rows, as its health counts them. `None`
    /// when it led already. After a round `may_be_cut_off`, the shard ends with its
    /// last whole row before a client gets in; when that fails it does not lead.
    pub fn lead_holding(&self, may_be_cut_off: bool) -> Result<Option<(u64, u64, u64)>, Status> {
        if matches!(self.role(), Role::Leads(_)) {
            return Ok(None);
        }
        let mut guard = self.write_awaited();
        let (vectors, documents) = guard.vector_and_document_slots();
        let held = (vectors, documents, guard.deleted_with_the_log());
        if may_be_cut_off {
            // The deletes of rows that a lost primary left whole in no copy are no
            // client's, so the hold of the takeover does not keep them out. The
            // shard's lock stays held until the hold is set again, so no client
            // write comes in between, also when the deletes fail.
            if let Some(wal) = guard.wal.as_mut() {
                wal.plane_has_heard();
            }
            let ended = self.end_with_a_whole_row(&mut guard);
            self.hold_a_log_that_took_over(&mut guard);
            ended?;
        }
        self.hold_a_log_that_took_over(&mut guard);
        self.begin_to_lead();
        Ok(Some(held))
    }

    /// A log that took another in may have been reported quiet, also before a
    /// restart: it takes no record of a client before the plane has heard that it
    /// is no longer quiet (`WalWriter::hold_for_the_plane`). A shard under no plane
    /// was reported to nobody.
    pub(super) fn hold_a_log_that_took_over(&self, shard: &mut ShardState) {
        let under_a_plane = self.under_a_plane();
        if let Some(wal) = shard.wal.as_mut() {
            if under_a_plane && !wal.manifest().took_in.is_empty() {
                wal.hold_for_the_plane();
            }
        }
    }

    /// The caller holds the shard's lock.
    fn begin_to_lead(&self) {
        self.ingest_fence.send_modify(|fences| {
            fences.role = Role::Leads(next_turn());
            fences.primary_addr = None;
        });
    }
}
