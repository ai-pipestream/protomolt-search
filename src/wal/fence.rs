//! Which of this writer's flush markers is in force, and what was logged
//! after it.
//!
//! A flush marker becomes the shard's durable point only once it is
//! synced and the catalog seals the rows it names; until then a crash
//! reopens the shard at the marker before it. The node writes its
//! tombstone overlay to match: a delete logged after the marker in force
//! would be cut from the log by such a reopen, so it stays out of the
//! file.

use super::recover::Recovery;
use super::writer::WalWriter;
use crate::pb::wal::wal_record;

/// The writer's flush markers and the tombstones logged past the one in
/// force.
#[derive(Default)]
pub(super) struct FenceLedger {
    /// Clock of the marker in force; 0 before the first.
    in_force: u64,
    /// `(sealed_rows, clock)` of the last marker appended, until the node
    /// reports it synced and its rows sealed.
    pending: Option<(u64, u64)>,
    /// `(clock, row)` of every delete and replacement logged after the
    /// marker in force.
    unfenced: Vec<(u64, u64)>,
    /// Rows the log retired up to the point a reopen kept, for the node
    /// to retire again; see [`Recovery::tombstones`].
    recovered: Vec<u64>,
}

impl FenceLedger {
    /// The ledger of a generation reopened at `recovery`'s durable point.
    pub(super) fn reopened(recovery: Recovery) -> Self {
        Self {
            in_force: recovery.fence_clock,
            recovered: recovery.tombstones,
            ..Self::default()
        }
    }

    /// Note a record appended at `clock`.
    pub(super) fn record(&mut self, clock: u64, op: &wal_record::Op) {
        match op {
            wal_record::Op::Flush(marker) => self.pending = Some((marker.sealed_rows, clock)),
            wal_record::Op::DeleteDocument(delete) => self.unfenced.push((clock, delete.doc_id)),
            wal_record::Op::Replacement(replacement) => {
                self.unfenced.push((clock, replacement.old_doc_id))
            }
            _ => {}
        }
    }
}

impl WalWriter {
    /// The catalog seals `sealed_rows` rows and the last flush marker
    /// appended for that count is synced: it is the durable point now.
    /// A call for any other count changes nothing.
    pub fn flush_marker_in_force(&mut self, sealed_rows: u64) {
        let fence = &mut self.fence;
        if let Some((_, clock)) = fence.pending.filter(|(rows, _)| *rows == sealed_rows) {
            fence.in_force = clock;
            fence.pending = None;
            fence.unfenced.retain(|(logged, _)| *logged > clock);
        }
    }

    /// Clock of the flush marker in force: a crash now reopens the log
    /// with the records up to it.
    pub fn durable_clock(&self) -> u64 {
        self.fence.in_force
    }

    /// Clock of the last flush marker appended for `sealed_rows` that is
    /// not in force yet, if that is the last marker appended.
    pub fn pending_flush_marker(&self, sealed_rows: u64) -> Option<u64> {
        self.fence
            .pending
            .filter(|(rows, _)| *rows == sealed_rows)
            .map(|(_, clock)| clock)
    }

    /// The rows retired by deletes and replacements logged after `clock`
    /// and after the flush marker in force.
    pub fn rows_retired_after(&self, clock: u64) -> impl Iterator<Item = u64> + '_ {
        self.fence
            .unfenced
            .iter()
            .filter(move |(logged, _)| *logged > clock)
            .map(|(_, row)| *row)
    }

    /// The rows the reopened log retired up to its durable point, handed
    /// over once.
    pub fn take_recovered_tombstones(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.fence.recovered)
    }
}
