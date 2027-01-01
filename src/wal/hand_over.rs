//! A log whose records did not reach the disk hands over to the next one while the shard
//! runs.
//!
//! The shard has every record of it in memory and takes no write. So it seals all its rows,
//! and a log over those rows takes the place. That one is written first, beside the
//! generations, for the rows that the catalog is going to have. A stop finds it there: if
//! the catalog has the rows, the open goes on in it, and otherwise in the old log.

use std::io;
use std::path::{Path, PathBuf};

use super::layout::{gen_dir, NewestGen};
use super::manifest::{read_manifest, EarlierLog};
use super::writer::WalWriter;
use crate::pb::wal::wal_record;

/// Where the next log is until its time comes.
fn next_dir(wal_dir: &Path) -> PathBuf {
    wal_dir.join("next")
}

/// Remove a next log that nothing is going to go on in.
fn remove_next(wal_dir: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(next_dir(wal_dir)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        Err(_) => Ok(()),
        Ok(()) => sync_dir(wal_dir),
    }
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    super::faults::before_folder_sync(dir)?;
    std::fs::File::open(dir)?.sync_all()
}

/// Move the synced `log` to `place`. False if a log is there already.
pub(super) fn put_in_place(log: &mut WalWriter, place: &Path) -> io::Result<bool> {
    match std::fs::rename(log.dir(), place) {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            return Ok(false)
        }
        moved => moved?,
    }
    sync_dir(place.parent().unwrap_or(Path::new(".")))?;
    log.relocate(place.to_path_buf())?;
    Ok(true)
}

/// What an open does about a next log that a stop has left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeftNext {
    None,
    /// It is in its place now, and the shard's log.
    Taken,
    /// The catalog has not the rows that it is over. The log before it is still the shard's.
    Early,
    /// It is of another time: nothing goes on in it, now or later.
    Old,
}

/// See to the log that was to follow `newest` in a shard whose catalog seals `sealed_rows`.
pub(super) fn take_left(
    wal_dir: &Path,
    newest: &NewestGen,
    sealed_rows: u64,
) -> io::Result<LeftNext> {
    let place = gen_dir(wal_dir, newest.generation + 1);
    let next = gen_dir(&next_dir(wal_dir), newest.generation + 1);
    if !next_dir(wal_dir).try_exists()? {
        return Ok(LeftNext::None);
    }
    if newest.is_lost || !next.try_exists()? {
        return Ok(LeftNext::Old);
    }
    let before = read_manifest(&newest.dir)?.log_id;
    // It was synced before the shard sealed anything, so one that can't be read is early.
    match read_manifest(&next) {
        Ok(it) if it.passed_through().iter().all(|log| log.log_id != before) => Ok(LeftNext::Old),
        Ok(manifest) if manifest.started_over() == sealed_rows => {
            std::fs::rename(&next, &place)?;
            sync_dir(wal_dir)?;
            let _ = remove_next(wal_dir);
            Ok(LeftNext::Taken)
        }
        _ => Ok(LeftNext::Early),
    }
}

/// The open has gone on in another log than the one that was left.
pub(super) fn forget_left(wal_dir: &Path) -> io::Result<()> {
    remove_next(wal_dir)
}

/// The log that follows a lost one, not in its place yet.
pub(crate) struct NextLog {
    log: WalWriter,
    /// The log that it follows.
    after: String,
    pub(crate) rows: u64,
}

impl NextLog {
    /// Whether `log` is the one that it follows.
    pub(crate) fn follows(&self, log: &WalWriter) -> bool {
        self.after == log.log_id()
    }

    /// Take the place of the lost log. The catalog has the rows. After an error it can be
    /// tried again.
    pub(crate) fn put_in_place(&mut self) -> io::Result<()> {
        let generation = self.log.generation();
        let wal_dir = self.log.dir().ancestors().nth(2).map(Path::to_path_buf);
        let wal_dir = wal_dir.ok_or_else(|| io::Error::other("the log is in no folder"))?;
        let place = gen_dir(&wal_dir, generation);
        let is_there =
            !self.log.dir().try_exists()? && read_manifest(&place)? == *self.log.manifest();
        if is_there {
            // An earlier try moved it and failed after that.
            sync_dir(&wal_dir)?;
            self.log.relocate(place)?;
        } else if !put_in_place(&mut self.log, &place)? {
            return Err(io::Error::other(format!("{} exists", place.display())));
        }
        super::newest::remember(&wal_dir, generation);
        let _ = remove_next(&wal_dir);
        Ok(())
    }

    /// The log, once it is in its place.
    pub(crate) fn into_log(self) -> WalWriter {
        self.log
    }
}

impl WalWriter {
    /// Write the log that follows this lost one, over all the rows that the shard has:
    /// `vectors` and `documents`, of which the catalog is going to seal every one. The shard
    /// takes no write from here on until the next log is in its place. It begins with `again`,
    /// what only this log has beside the rows: the binding of a shard without rows, and
    /// deletes. The write calls whose rows are here come with them.
    pub(crate) fn begin_next(
        &mut self,
        (vectors, documents): (u64, u64),
        again: Vec<wal_record::Op>,
    ) -> io::Result<NextLog> {
        let wal_dir = self.dir.parent().unwrap_or(Path::new(".")).to_path_buf();
        remove_next(&wal_dir)?;
        let rows = vectors.max(documents);
        let mut manifest = self.manifest.clone();
        manifest.generation += 1;
        manifest.preexisting_vectors = vectors;
        manifest.preexisting_documents = documents;
        let mut log = WalWriter::create(&next_dir(&wal_dir), manifest)?;
        let calls = self.calls.notes().into_iter();
        let calls = calls.map(wal_record::Op::WriteCall);
        log.say_again(again.into_iter().chain(calls).collect(), rows)?;
        log.take_recovered_tombstones();
        let end = self.high_watermark();
        let mut took_in = self.manifest.passed_through();
        took_in.push(EarlierLog {
            log_id: self.manifest.log_id.clone(),
            end_clock: end,
        });
        log.takes_over_from(self.origin_at(end), took_in)?;
        for dir in [&next_dir(&wal_dir), &wal_dir] {
            sync_dir(dir)?;
        }
        self.hands_over = true;
        Ok(NextLog {
            log,
            after: self.manifest.log_id.clone(),
            rows,
        })
    }

    /// Whether the shard seals its rows for the next log, so that this one needs no records
    /// of that any more.
    pub(crate) fn hands_over(&self) -> bool {
        self.hands_over
    }
}
