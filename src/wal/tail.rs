//! Whole-generation reads in clock order and the incremental tail.

use std::io;
use std::path::{Path, PathBuf};

use prost::Message;

use super::frames::RecordReader;
use super::layout::{markers_path, parse_bucket_name};
use crate::pb::wal::WalRecord;

/// The record files of a generation: its marker file, when one is there,
/// and every bucket file. Only nothing at the marker file's path reads as
/// no marker file; a path that cannot be examined is returned as the
/// error, because a reader that skipped it would lose every marker and
/// binding it holds.
pub(super) fn generation_files(gen_dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let markers = markers_path(gen_dir);
    match std::fs::symlink_metadata(&markers) {
        Ok(_) => paths.push(markers),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    for entry in std::fs::read_dir(gen_dir)? {
        let entry = entry?;
        if parse_bucket_name(&entry.file_name().to_string_lossy()).is_some() {
            paths.push(entry.path());
        }
    }
    Ok(paths)
}

/// Read one fsynced generation as a single logical stream. Per-file sequence
/// validation still happens in [`RecordReader`]; the generation clock then
/// proves that merging the marker and bucket files lost, duplicated, or
/// reordered nothing.
pub fn read_clocked_records(gen_dir: &Path, after_clock: u64) -> io::Result<Vec<WalRecord>> {
    let mut records = Vec::new();
    for path in generation_files(gen_dir)? {
        let mut reader = RecordReader::open(&path)?;
        while let Some(record) = reader.next_record()? {
            records.push(record);
        }
    }
    records.sort_by_key(|record| record.clock);
    for (index, record) in records.iter().enumerate() {
        let expected = index as u64 + 1;
        if record.clock != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "WAL generation clock gap: expected {expected}, got {}",
                    record.clock
                ),
            ));
        }
    }
    Ok(records
        .into_iter()
        .filter(|record| record.clock > after_clock)
        .collect())
}

/// One file's position in a [`ClockedTail`]: the byte offset of the
/// first frame not yet consumed and the seq that frame must carry.
struct TailPosition {
    path: PathBuf,
    offset: u64,
    next_seq: u64,
    /// The record read ahead of the pass that will return it.
    ahead: Option<WalRecord>,
}

/// What a pass reads: the records after `applied`, up to `upto`.
#[derive(Clone, Copy)]
struct Window {
    applied: u64,
    upto: u64,
}

impl TailPosition {
    /// Read the next record of the window into `ahead`, unless one is there.
    /// At the end of the file, or behind the window, there is none, and the
    /// next pass looks again from there: what is there now may be half
    /// written, or a write that the shard is about to take back. The error
    /// of such a frame is returned; it counts only if the window lacks a
    /// clock.
    fn advance(&mut self, reader: &mut RecordReader, window: Window) -> Option<io::Error> {
        while self.ahead.is_none() {
            let record = match reader.next_record() {
                Ok(Some(record)) if record.clock <= window.upto => record,
                Ok(_) => return None,
                Err(error) => return Some(error),
            };
            self.offset = reader.offset();
            self.next_seq = record.seq + 1;
            if record.clock > window.applied {
                self.ahead = Some(record);
            }
        }
        None
    }
}

#[cfg(test)]
thread_local! {
    /// The most bytes of records that one read on this thread returned.
    pub(crate) static LARGEST_READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Incremental reader over one generation in clock order, for a tail loop
/// that must not re-read the whole log on every pass (mutation
/// tailing, compaction). Each read scans only the frames appended
/// since the last call, across every bucket file and the markers file
/// (bucket files appear lazily, so the directory is re-listed each pass),
/// and returns the records after `applied` in clock order.
///
/// Every file holds its records in clock order, so a read merges them and
/// keeps no more in memory than it returns and one record of each file. A
/// torn frame at a file's end (an append in flight, or a buffer that flushed
/// mid-frame) is left for the next pass, at the offset it began. The caller
/// fixes the end of a read at a point it has fsynced, so every clock in the
/// window is on disk and a gap is corruption, refused.
pub struct ClockedTail {
    gen_dir: PathBuf,
    files: Vec<TailPosition>,
    applied: u64,
}

impl ClockedTail {
    /// Start tailing `gen_dir` strictly after clock `applied`. Frames with
    /// clocks at or below it are read once and dropped; the first pass is
    /// therefore a full read of the generation, later passes are
    /// incremental.
    pub fn start(gen_dir: &Path, applied: u64) -> Self {
        Self {
            gen_dir: gen_dir.to_path_buf(),
            files: Vec::new(),
            applied,
        }
    }

    /// The clock the caller has consumed through.
    pub fn applied(&self) -> u64 {
        self.applied
    }

    fn refresh_files(&mut self) -> io::Result<()> {
        for path in generation_files(&self.gen_dir)? {
            if !self.files.iter().any(|held| held.path == path) {
                self.files.push(TailPosition {
                    path,
                    offset: 0,
                    next_seq: 1,
                    ahead: None,
                });
            }
        }
        Ok(())
    }

    /// Records with clocks in `(applied, upto]`, in clock order, and
    /// advance `applied` to `upto`. Refuses a clock the window should hold but the files do not.
    pub fn read_through(&mut self, upto: u64) -> io::Result<Vec<WalRecord>> {
        self.read_some(upto, u64::MAX)
    }

    /// The first of the records [`Self::read_through`] would return: enough
    /// to reach `bytes` of them in their encoded size, and `applied` moves to
    /// the last one. None are left once `applied` is `upto`.
    pub fn read_some(&mut self, upto: u64, bytes: u64) -> io::Result<Vec<WalRecord>> {
        if upto < self.applied {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "WAL tail asked to read through clock {upto}, below the applied clock {}",
                    self.applied
                ),
            ));
        }
        self.refresh_files()?;
        let mut readers = Vec::with_capacity(self.files.len());
        let mut next = std::collections::BTreeMap::new();
        let mut unread = None;
        let window = |applied| Window { applied, upto };
        for (file, held) in self.files.iter_mut().enumerate() {
            let mut reader = RecordReader::open_at(&held.path, held.offset, held.next_seq)?;
            unread = held.advance(&mut reader, window(self.applied)).or(unread);
            if let Some(record) = &held.ahead {
                next.insert(record.clock, file);
            }
            readers.push(reader);
        }
        let mut out = Vec::new();
        let mut taken = 0u64;
        while self.applied < upto && taken < bytes {
            let clock = self.applied + 1;
            let file = next.remove(&clock).ok_or_else(|| {
                unread.take().unwrap_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "WAL generation clock gap while tailing {}: clock {clock} is missing \
                         below the flushed watermark {upto}",
                            self.gen_dir.display()
                        ),
                    )
                })
            })?;
            let held = &mut self.files[file];
            let record = held.ahead.take().expect("listed above");
            self.applied = clock;
            taken = taken.saturating_add(record.encoded_len() as u64);
            out.push(record);
            unread = held.advance(&mut readers[file], window(clock)).or(unread);
            if let Some(record) = &held.ahead {
                next.insert(record.clock, file);
            }
        }
        #[cfg(test)]
        LARGEST_READ.with(|largest| largest.set(largest.get().max(taken)));
        Ok(out)
    }
}
