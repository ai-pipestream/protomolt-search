//! A log that took the shard over, and that its node may have reported as
//! quiet (`quiet_since`), takes no record that changes the shard before the
//! control plane has heard that it is no longer quiet. Otherwise the plane could
//! go by the quiet report, once the node is lost, and promote a copy that lacks
//! a row that a client was told of.
//!
//! The node ends the quiet before it tells the plane, so no report it sends
//! from then on says quiet, and lifts the hold once the plane has answered. A
//! log that leads after a restart is held too when it took another in: the
//! plane can still keep a quiet report of it from before.

use std::io;

use super::WalWriter;

/// What the plane has heard of the quiet of a log (`WalWriter::quiet_hold`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuietHold {
    /// No record that changes the shard goes in.
    held: bool,
    /// The log no longer says that it is quiet, whatever its records show.
    ended: bool,
    /// How many times the log was held: an answer of the plane lifts only the hold
    /// that asked it.
    times: u64,
}

/// Why a record was refused while the log is held.
pub(crate) const HELD_FOR_THE_PLANE: &str = "the control plane has not heard yet that this log \
     takes records again after its takeover, so it could still promote a copy that lacks this \
     one; nothing is stored. Try again";

impl QuietHold {
    pub(super) fn ended(&self) -> bool {
        self.ended
    }
}

impl WalWriter {
    /// Take no record that changes the shard until [`Self::plane_has_heard`], as
    /// a log that leads and may have been reported quiet.
    pub fn hold_for_the_plane(&mut self) {
        // A new hold only when none stands: setting it again while held asks
        // nothing new of the plane (`Self::took_in_anew` starts one as well).
        if !self.quiet_hold.held {
            self.quiet_hold.times += 1;
        }
        self.quiet_hold.held = true;
    }

    /// Whether the log takes no record that changes the shard now.
    pub fn holds_for_the_plane(&self) -> bool {
        self.quiet_hold.held
    }

    /// Which hold the log is under, if it is held.
    pub fn hold_number(&self) -> Option<u64> {
        self.quiet_hold.held.then_some(self.quiet_hold.times)
    }

    /// Say no more that the log is quiet: from now on its reports say that it
    /// may take records.
    pub fn end_quiet(&mut self) {
        self.quiet_hold.ended = true;
    }

    /// The plane has heard a report of the log with no quiet: records go in.
    pub fn plane_has_heard(&mut self) {
        self.quiet_hold.held = false;
    }

    /// As [`Self::plane_has_heard`], for the hold `number` alone: a later hold,
    /// set since the call went out, waits for a call of its own.
    pub fn plane_has_heard_of(&mut self, number: u64) {
        if self.quiet_hold.times == number {
            self.quiet_hold.held = false;
        }
    }

    /// The log follows another now, or serves under no plane: nothing to wait for.
    pub fn release_for_the_plane(&mut self) {
        self.quiet_hold.held = false;
    }

    /// Go on with the hold of `replaced`, the log that a compaction made this one
    /// from: the plane can keep a quiet report of that one, which the origin of
    /// this one names.
    pub fn take_quiet_hold(&mut self, replaced: &WalWriter) {
        self.quiet_hold = replaced.quiet_hold;
    }

    /// The log took others in at a new place, where it can be quiet again.
    pub(super) fn took_in_anew(&mut self) {
        self.quiet_hold.ended = false;
        // An answer to a call made before this place is not about it.
        self.quiet_hold.times += 1;
    }

    /// Refuse `op` while the log is held, unless it is a flush marker.
    pub(super) fn check_hold(&self, op: &crate::pb::wal::wal_record::Op) -> io::Result<()> {
        let changes = !matches!(op, crate::pb::wal::wal_record::Op::Flush(_));
        match self.quiet_hold.held && changes {
            // A refusal of the write for now, not trouble with the disk
            // (`Trouble::began` leaves it out).
            true => Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                HELD_FOR_THE_PLANE,
            )),
            false => Ok(()),
        }
    }
}
