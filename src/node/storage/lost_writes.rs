//! What a stop loses when the shard's files don't get it: new rows, and deletes of rows that
//! come back.

use std::collections::HashSet;
use std::path::Path;

use crate::node::*;

/// How many ids of deleted documents a message names.
const IDS_NAMED: usize = 20;

/// The confirmed writes that neither a segment nor the shard's log keeps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LostWrites {
    /// The last rows of the shard, and the id of the first of them.
    pub rows: u64,
    pub first_id: u64,
    /// The ids of the documents that were deleted or replaced and come back.
    pub deletes: Vec<u64>,
    /// Whether the next start is known to lack all these rows. If not, it can have some.
    pub is_sure: bool,
    /// The same of the deletes.
    pub deletes_are_sure: bool,
}

impl LostWrites {
    pub fn is_nothing(&self) -> bool {
        self.rows == 0 && self.deletes.is_empty()
    }

    /// What a stop says about them, a line for the rows and one for the deletes. `path` is
    /// the shard's.
    pub fn report(&self, path: &Path, why: &str) -> Vec<String> {
        let path = path.display();
        let up_to = |is_sure| if is_sure { "" } else { "up to " };
        let mut lines = Vec::new();
        if self.rows > 0 {
            let advice = match self.is_sure {
                true => "Send them again after the start",
                false => {
                    "The shard can't tell which of them the next start has: look there before \
                     you send any again, or it has them twice"
                }
            };
            let (rows, first, up_to) = (self.rows, self.first_id, up_to(self.is_sure));
            lines.push(format!(
                "ROWS LOST: {up_to}{rows} rows of {path}, from id {first} on: {why}. {advice}"
            ));
        }
        if !self.deletes.is_empty() {
            let (count, up_to) = (self.deletes.len(), up_to(self.deletes_are_sure));
            let ids: Vec<_> = self.deletes.iter().map(u64::to_string).collect();
            let ids = match ids.split_at_checked(IDS_NAMED) {
                Some((named, rest)) if !rest.is_empty() => {
                    format!("{} and {} more", named.join(", "), rest.len())
                }
                _ => ids.join(", "),
            };
            lines.push(format!(
                "DELETES LOST: {up_to}{count} documents of {path} that were deleted or replaced \
                 are back after the start: {why}. Delete them again then: {ids}"
            ));
        }
        lines
    }
}

impl NodeServiceImpl {
    /// What a stop without a last flush loses. What an earlier stop has kept in the log is
    /// not among it: its note stands, whether the shard has those rows back or not.
    pub fn writes_a_stop_loses(&self) -> LostWrites {
        self.lost_writes(&read_shard(&self.state))
    }

    pub(super) fn lost_writes(&self, guard: &ShardState) -> LostWrites {
        if self.config.index_path.is_none() {
            return LostWrites::default();
        }
        let log = guard.wal.as_ref();
        let is_sure = self.check_the_next_start(guard).is_ok()
            && log.is_none_or(WalWriter::is_sure_of_its_rows);
        let all = guard.rows_with_the_log();
        let sealed = all - self.rows_to_lose(guard);
        let held = match log {
            Some(log) if is_sure => sealed.max(log.noted_rows()).min(all),
            _ => sealed,
        };
        let offset = self.config.slot_offset;
        let missed = self.sealer.deletes_the_files_miss(guard);
        let (kept_through, maybe_more) = match log {
            Some(log) if is_sure => log.clock_of_the_next_start(sealed),
            _ => (0, !is_sure),
        };
        let deletes_are_sure = !maybe_more && missed.is_ok();
        // Without the files, all that are deleted can be back.
        let missed = missed.unwrap_or_else(|_| {
            let rows = 0..physical_rows(guard);
            rows.filter(|row| guard.live_docs.is_deleted(*row as usize))
                .collect()
        });
        let logged: Option<HashSet<u64>> = (log.filter(|_| is_sure))
            .map(|log| log.retired_after(kept_through).map(|(_, id)| id).collect());
        let deletes = (missed.into_iter())
            .filter(|row| *row < held)
            .map(|row| offset + row)
            .filter(|id| logged.as_ref().is_none_or(|logged| logged.contains(id)))
            .collect();
        LostWrites {
            rows: all - held,
            first_id: offset + held,
            deletes,
            is_sure,
            deletes_are_sure,
        }
    }
}
