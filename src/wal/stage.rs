//! A write in the log before it is in the shard.
//!
//! The records of one write go to their files, then the shard applies them, then they
//! count. So a log that can't take them has the write refused while nothing of it is
//! there, and a write that can't be applied leaves no record. All of it happens under the
//! shard's lock. Who reads the files without that lock reads up to a clock that a sync has
//! reached, and none runs while a write is staged.

use std::io;

use super::bucket::{BucketWriter, Place};
use super::calls::Change;
use super::fence::FenceMark;
use super::trouble::CannotLog;
use super::writer::WalWriter;
use crate::pb::wal::{wal_record, LoggedWriteCall};

/// The files that a write has gone to, each with its end before.
#[derive(Default)]
pub(super) struct Touched {
    files: Vec<(Option<u32>, Place)>,
    /// What the write changes about the calls, once it is applied.
    calls: Vec<Change>,
}

impl Touched {
    /// `bucket` is `None` for the marker file.
    pub(super) fn note(&mut self, bucket: Option<u32>, place: Place) {
        if !self.files.iter().any(|(noted, _)| *noted == bucket) {
            self.files.push((bucket, place));
        }
    }

    pub(super) fn note_call(&mut self, op: &wal_record::Op) {
        self.calls.extend(Change::by(op));
    }
}

/// The records of a write that is not applied yet, as the state of the log before them.
#[must_use = "the records stay in the log until they are committed or withdrawn"]
pub(crate) struct Staged {
    next_clock: u64,
    last_change: u64,
    last_crc: u32,
    records_appended: u64,
    holds_vectors: bool,
    dirty: bool,
    fence: FenceMark,
    next_call: Option<LoggedWriteCall>,
    touched: Touched,
}

impl Staged {
    pub(super) fn held_vectors(&self) -> bool {
        self.holds_vectors
    }
}

impl WalWriter {
    /// Write the records of one write to their files, each file once. After an error the
    /// log is as it was. A kernel that has taken the bytes has room for them, so nothing
    /// but a sync can fail later.
    pub(crate) fn stage(
        &mut self,
        ops: impl IntoIterator<Item = wal_record::Op>,
    ) -> io::Result<Staged> {
        self.check_takes_records()?;
        let mut staged = Staged {
            next_clock: self.next_clock,
            last_change: self.last_change,
            last_crc: self.last_crc,
            records_appended: self.records_appended,
            holds_vectors: self.holds_vectors,
            dirty: self.dirty,
            fence: self.fence.mark(),
            next_call: self.next_call.clone(),
            touched: Touched::default(),
        };
        self.touched = Some(Touched::default());
        // Records that were taken back and could not be cut have the clocks of the next ones.
        let owed = match self.owes_cut {
            true => self.catch_up(),
            false => self.settle_owed_state(),
        };
        let written = owed.and_then(|()| {
            ops.into_iter()
                .try_for_each(|op| self.append_routed(op, None))
        });
        staged.touched = self.touched.take().expect("set above");
        let written = written.and_then(|()| self.write_out(&staged.touched));
        let Err(error) = written else {
            return Ok(staged);
        };
        self.withdraw(staged);
        // A record that is wrong in itself, or held back until the plane has heard
        // of the log (`check_hold`), says nothing about the disk.
        if !matches!(
            error.kind(),
            io::ErrorKind::InvalidInput | io::ErrorKind::WouldBlock
        ) {
            self.trouble.began(&self.dir, "write to", &error);
        }
        Err(error)
    }

    /// The rows of an applied write are ones of their call.
    pub(super) fn count_calls(&mut self, staged: &Staged) {
        for change in &staged.touched.calls {
            self.calls.change(change);
        }
    }

    /// The shard has applied the write.
    pub(crate) fn commit(&mut self, staged: Staged) {
        self.count_calls(&staged);
        self.trouble.is_over(&self.dir);
    }

    /// The shard has not applied the write: its records go.
    pub(crate) fn withdraw(&mut self, staged: Staged) {
        self.next_clock = staged.next_clock;
        self.last_change = staged.last_change;
        self.last_crc = staged.last_crc;
        self.records_appended = staged.records_appended;
        self.holds_vectors = staged.holds_vectors;
        self.dirty = staged.dirty;
        self.fence.go_back(staged.fence);
        self.next_call = staged.next_call;
        for (bucket, place) in staged.touched.files {
            // A file that can't be cut now is cut before the log takes anything else, and
            // before a sync.
            if let Err(error) = self.file(bucket).go_back(place) {
                self.owes_cut = true;
                self.trouble.began(&self.dir, "cut back", &error);
            }
        }
    }

    fn file(&mut self, bucket: Option<u32>) -> &mut BucketWriter {
        match bucket {
            Some(bucket) => (self.buckets.get_mut(&bucket)).expect("a file with records is open"),
            None => &mut self.markers,
        }
    }

    fn write_out(&mut self, touched: &Touched) -> io::Result<()> {
        for (bucket, _) in &touched.files {
            self.file(*bucket).write_out()?;
        }
        Ok(())
    }

    /// Why the log takes no record at the moment; `None` while nothing is known to keep it.
    pub fn cannot_log(&self) -> Option<CannotLog> {
        self.trouble.now()
    }

    /// The shard has a row that the log could not take, so the log is given up.
    pub(crate) fn lacks_a_row(&self, why: &str) {
        self.trouble.distrust();
        self.trouble.is_lost(&self.dir, &io::Error::other(why));
    }

    pub(super) fn check_takes_records(&self) -> io::Result<()> {
        if !self.trouble.has_distrusted() {
            return Ok(());
        }
        let why = self.trouble.now().map_or_else(String::new, |it| it.cause);
        Err(io::Error::other(format!(
            "the log goes on once its files are written anew ({why})"
        )))
    }

    /// Do what earlier failures have left to do: cut files back, and say how the vectors
    /// are stored.
    pub(crate) fn catch_up(&mut self) -> io::Result<()> {
        self.settle_owed_state()?;
        self.markers.write_out()?;
        self.buckets
            .values_mut()
            .try_for_each(BucketWriter::write_out)?;
        self.owes_cut = false;
        Ok(())
    }
}
