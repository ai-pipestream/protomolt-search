//! The files of one generation read as a single log, in clock order.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::OpenOptions;
use std::io;
use std::path::PathBuf;

use super::frames::RecordReader;
use crate::pb::wal::WalRecord;

/// How far into one file the merge has read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Position {
    pub(super) offset: u64,
    pub(super) records: u64,
}

/// One file of the generation, read in step with the others.
struct Cursor {
    path: PathBuf,
    reader: RecordReader,
    /// The file's next record, the offset its frame ends at and its
    /// checksum.
    held: Option<(WalRecord, u64, u32)>,
    taken: Position,
    /// Up to where the records that are taken need the file of sources.
    sources_end: u64,
    /// Why the file ends before its end: the record there can't be read.
    damage: Option<io::Error>,
    /// Whether the log is lost, so that a disk that doesn't read ends a file as well.
    is_lost: bool,
}

/// Whether `error` says that the bytes are not what was written. Any other can be gone with
/// the next try.
pub(super) fn is_damage(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound
    )
}

impl Cursor {
    fn open(path: PathBuf, taken: Position, is_lost: bool) -> io::Result<Self> {
        let mut cursor = Self {
            reader: RecordReader::open_at(&path, taken.offset, taken.records + 1)?,
            path,
            held: None,
            taken,
            sources_end: 0,
            damage: None,
            is_lost,
        };
        cursor.hold_next()?;
        Ok(cursor)
    }

    fn hold_next(&mut self) -> io::Result<()> {
        let next = match self.reader.next_record() {
            Err(error) if self.is_lost || is_damage(&error) => {
                self.damage = Some(error);
                None
            }
            next => next?,
        };
        self.held = next.map(|record| (record, self.reader.offset(), self.reader.last_crc()));
        Ok(())
    }

    fn held_clock(&self) -> Option<u64> {
        self.held.as_ref().map(|(record, ..)| record.clock)
    }

    fn take(&mut self) -> io::Result<(WalRecord, u32)> {
        let (record, end, crc) = self.held.take().expect("the merge takes a held record");
        self.taken = Position {
            offset: end,
            records: self.taken.records + 1,
        };
        self.sources_end = self.reader.sources_end();
        self.hold_next()?;
        Ok((record, crc))
    }

    /// Cut the file back to `kept` and sync it, so a later sync of the
    /// records appended after the cut cannot bring the cut ones back.
    /// Returns how many complete records went, read to the file's end.
    fn cut(&mut self, kept: Position) -> io::Result<u64> {
        while self.held.is_some() {
            self.take()?;
        }
        if std::fs::metadata(&self.path)?.len() > kept.offset {
            let file = OpenOptions::new().write(true).open(&self.path)?;
            file.set_len(kept.offset)?;
            file.sync_all()?;
        }
        Ok(self.taken.records - kept.records)
    }
}

/// Every file of a generation, read in clock order for as long as the
/// clocks run without a gap.
pub(super) struct Merge {
    cursors: Vec<Cursor>,
    order: BinaryHeap<Reverse<(u64, usize)>>,
    next_clock: u64,
    /// The checksum of the record read last.
    crc: u32,
}

impl Merge {
    /// Read on from `positions`, behind the record of clock `after`. A record that can't be
    /// read ends its file ([`Self::damage`]).
    pub(super) fn open(
        positions: impl IntoIterator<Item = (PathBuf, Position)>,
        after: u64,
    ) -> io::Result<Self> {
        let cursors = positions
            .into_iter()
            .map(|(path, taken)| Cursor::open(path, taken, false))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self::over(cursors, after))
    }

    /// Read a log that may be damaged from its start: each file up to the first record
    /// that can't be read.
    pub(super) fn open_damaged(files: Vec<PathBuf>) -> io::Result<Self> {
        let cursors = files
            .into_iter()
            .map(|path| Cursor::open(path, Position::default(), true))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self::over(cursors, 0))
    }

    /// Whether every record of the files has been read, and none of them is damaged. A
    /// record that a crash left half written at the end of a file is none.
    pub(super) fn is_at_the_end(&self) -> bool {
        self.order.is_empty() && self.damage().is_none()
    }

    /// The files with a record that can't be read, and why. The merge has every record of
    /// them before it, and none behind it.
    pub(super) fn damage(&self) -> Option<String> {
        let damaged = |cursor: &Cursor| {
            let error = cursor.damage.as_ref()?;
            Some(format!("{}: {error}", cursor.path.display()))
        };
        let damaged: Vec<_> = self.cursors.iter().filter_map(damaged).collect();
        (!damaged.is_empty()).then(|| damaged.join("; "))
    }

    /// Up to where the records read so far need the file of sources.
    pub(super) fn sources_end(&self) -> u64 {
        let ends = self.cursors.iter().map(|cursor| cursor.sources_end);
        ends.max().unwrap_or(0)
    }

    fn over(cursors: Vec<Cursor>, after: u64) -> Self {
        let order = cursors
            .iter()
            .enumerate()
            .filter_map(|(file, cursor)| Some(Reverse((cursor.held_clock()?, file))))
            .collect();
        Self {
            cursors,
            order,
            next_clock: after + 1,
            crc: 0,
        }
    }

    /// The next record up to clock `last`. `None` past it, and where a
    /// record is missing: what follows a gap describes rows that are not
    /// all on disk.
    pub(super) fn next_through(&mut self, last: u64) -> io::Result<Option<WalRecord>> {
        let Some(&Reverse((clock, file))) = self.order.peek() else {
            return Ok(None);
        };
        if clock != self.next_clock || clock > last {
            return Ok(None);
        }
        self.order.pop();
        let (record, crc) = self.cursors[file].take()?;
        if let Some(clock) = self.cursors[file].held_clock() {
            self.order.push(Reverse((clock, file)));
        }
        self.next_clock += 1;
        self.crc = crc;
        Ok(Some(record))
    }

    /// The clock of the record read last, and the checksum of its frame.
    pub(super) fn last(&self) -> (u64, u32) {
        (self.next_clock - 1, self.crc)
    }

    /// How far every file is read, in the order of the files.
    pub(super) fn positions(&self) -> Vec<Position> {
        self.cursors.iter().map(|cursor| cursor.taken).collect()
    }

    /// The files at `positions`, to open them there again.
    pub(super) fn files_at(&self, positions: &[Position]) -> Vec<(PathBuf, Position)> {
        let paths = self.cursors.iter().map(|cursor| cursor.path.clone());
        paths.zip(positions.iter().copied()).collect()
    }

    /// Whether a file has bytes behind its place in `kept`.
    pub(super) fn goes_beyond(&self, kept: &[Position]) -> io::Result<bool> {
        for (cursor, kept) in self.cursors.iter().zip(kept) {
            if std::fs::metadata(&cursor.path)?.len() > kept.offset {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Cut every file back to its place in `kept`. Returns how many
    /// complete records went.
    pub(super) fn cut(&mut self, kept: &[Position]) -> io::Result<u64> {
        let mut dropped = 0;
        for (cursor, kept) in self.cursors.iter_mut().zip(kept) {
            dropped += cursor.cut(*kept)?;
        }
        Ok(dropped)
    }
}
