//! One file of the log: its frames, where the next one goes, and whether its
//! last sync can be trusted.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, TryLockError};

use prost::Message;

#[cfg(test)]
use super::faults::{self, Step};
use super::frames::{write_frame, RecordScan};
use super::trouble::Trouble;
use crate::pb::wal::{wal_record, WalRecord};

/// How many bytes of frames wait in memory at most, for a writer that does not stage its
/// records ([`super::stage`]).
const BUFFERED: usize = 8 << 10;

/// A record file of a generation that takes frames at its end.
pub(super) struct BucketWriter {
    file: File,
    /// The frames that are not in the file yet.
    waiting: Vec<u8>,
    /// The length of what counts in the file: the next frame goes there.
    written: u64,
    /// Whether the file can hold more than that, after a write or a cut that failed.
    is_longer: bool,
    next_seq: u64,
    syncs: Arc<Syncs>,
}

/// Where a file ends, to go back to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Place {
    end: u64,
    next_seq: u64,
}

/// Whether a sync of a file has failed. The kernel may then have dropped what it could not
/// write and call the next sync of the same file a success, so nobody asks for another one:
/// the file has to be written anew ([`super::anew`]).
#[derive(Default)]
pub(super) struct Syncs {
    /// Held during a sync, so that none that begins beside a failing one ends well.
    has_failed: Mutex<bool>,
}

/// A file to sync without the shard's lock.
pub(super) struct ToSync {
    pub(super) file: File,
    pub(super) syncs: Arc<Syncs>,
}

impl Place {
    pub(super) fn end(self) -> u64 {
        self.end
    }
}

impl ToSync {
    pub(super) fn sync(&self, trouble: &Trouble) -> io::Result<()> {
        let mut has_failed = self.syncs.has_failed.lock().expect("sync lock");
        if *has_failed {
            trouble.distrust();
            return Err(io::Error::other(
                "an earlier sync of the file failed, and it is not written anew yet",
            ));
        }
        #[cfg(test)]
        let synced = faults::before(Step::Sync, &self.file).and_then(|()| self.file.sync_all());
        #[cfg(not(test))]
        let synced = self.file.sync_all();
        if synced.is_err() {
            *has_failed = true;
            trouble.distrust();
        }
        synced
    }
}

impl Syncs {
    /// Whether one has failed. One that is still running says it itself if it does, so
    /// nobody waits for the disk here.
    pub(super) fn have_failed(&self) -> bool {
        match self.has_failed.try_lock() {
            Ok(has_failed) => *has_failed,
            Err(TryLockError::WouldBlock) => false,
            Err(TryLockError::Poisoned(_)) => true,
        }
    }

    pub(super) fn distrust(&self) {
        *self.has_failed.lock().expect("sync lock") = true;
    }
}

impl BucketWriter {
    fn at(file: File, written: u64, next_seq: u64) -> Self {
        Self {
            file,
            waiting: Vec::new(),
            written,
            is_longer: false,
            next_seq,
            syncs: Arc::default(),
        }
    }

    pub(super) fn create(path: &Path) -> io::Result<Self> {
        #[cfg(test)]
        faults::before_open(path)?;
        Ok(Self::at(File::create(path)?, 0, 1))
    }

    pub(super) fn open_append(path: &Path, scan: &RecordScan) -> io::Result<Self> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.set_len(scan.valid_len)?;
        file.seek(SeekFrom::Start(scan.valid_len))?;
        Ok(Self::at(file, scan.valid_len, scan.last_seq + 1))
    }

    /// Returns the checksum in the record's frame.
    pub(super) fn append(&mut self, clock: u64, op: wal_record::Op) -> io::Result<u32> {
        let record = WalRecord {
            seq: self.next_seq,
            clock,
            op: Some(op),
        };
        let crc = write_frame(&mut self.waiting, &record.encode_to_vec())?;
        self.next_seq += 1;
        if self.waiting.len() > BUFFERED {
            self.write_out()?;
        }
        Ok(crc)
    }

    /// Hand every frame to the kernel. After a failure they all wait still, and the next
    /// try writes them to the same place.
    pub(super) fn write_out(&mut self) -> io::Result<()> {
        if self.is_longer {
            #[cfg(test)]
            faults::before(Step::Cut, &self.file)?;
            self.file.set_len(self.written)?;
            self.file.seek(SeekFrom::Start(self.written))?;
            self.is_longer = false;
        }
        if self.waiting.is_empty() {
            return Ok(());
        }
        self.is_longer = true;
        #[cfg(test)]
        faults::before_write(&mut self.file, &self.waiting)?;
        self.file.write_all(&self.waiting)?;
        self.is_longer = false;
        self.written += self.waiting.len() as u64;
        self.waiting.clear();
        Ok(())
    }

    /// Hand every frame to the kernel and return the file, whose sync makes them durable.
    pub(super) fn prepare_sync(&mut self) -> io::Result<ToSync> {
        self.write_out()?;
        Ok(ToSync {
            file: self.file.try_clone()?,
            syncs: Arc::clone(&self.syncs),
        })
    }

    pub(super) fn place(&self) -> Place {
        Place {
            end: self.written + self.waiting.len() as u64,
            next_seq: self.next_seq,
        }
    }

    /// Forget every frame behind `place`. If the file can't be cut now, the next
    /// [`Self::write_out`] does it before anything else.
    pub(super) fn go_back(&mut self, place: Place) -> io::Result<()> {
        self.next_seq = place.next_seq;
        match place.end.checked_sub(self.written) {
            Some(waiting) => self.waiting.truncate(waiting as usize),
            None => {
                self.waiting.clear();
                self.written = place.end;
                self.is_longer = true;
            }
        }
        match self.is_longer {
            true => self.write_out(),
            false => Ok(()),
        }
    }

    pub(super) fn records(&self) -> u64 {
        self.next_seq - 1
    }

    /// The length and the number of the records that are in the file.
    pub(super) fn holds(&self) -> io::Result<(u64, u64)> {
        match self.waiting.is_empty() {
            true => Ok((self.written, self.records())),
            false => Err(io::Error::other("records still wait for the file")),
        }
    }

    pub(super) fn syncs(&self) -> &Syncs {
        &self.syncs
    }

    /// Go on in `file`, which holds the same records.
    pub(super) fn go_on_in(&mut self, mut file: File) -> io::Result<()> {
        file.seek(SeekFrom::Start(self.written))?;
        self.file = file;
        self.is_longer = false;
        self.syncs = Arc::default();
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn swap_file(&mut self, file: File) {
        self.file = file;
    }
}
