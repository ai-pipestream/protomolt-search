//! Keep the transaction description across an ambiguous marker removal.

use std::fs;
use std::io::{self, Seek, Write};
use std::path::{Path, PathBuf};

use super::marker_path;
use super::recovery::CommitMarker;
#[cfg(test)]
use super::recovery::{injected, CommitFault};
use crate::postings::fsync_parent;

/// The first byte of a settlement file while the disk has reported no error.
pub(super) const NO_ERROR_SO_FAR: u8 = b' ';
/// The byte that takes its place once the disk has.
pub(super) const DISK_ERROR: u8 = b'!';
/// What a power cut can leave in the place of each byte that was not on disk yet.
pub(super) const NEVER_WRITTEN: u8 = 0;

/// How far the removal of a marker has come.
#[derive(Debug, Default)]
pub(super) struct Settlement {
    state: State,
    /// The settlement file, open from its creation on, so that an error can be
    /// noted in it with nothing that has to be found or opened first.
    file: Option<fs::File>,
}

#[derive(Debug, Default)]
enum State {
    #[default]
    Pending,
    Unlinked,
    Uncertain(String),
}

pub(super) fn settlement_path(index: &Path) -> PathBuf {
    let mut name = marker_path(index).into_os_string();
    name.push(".settling");
    PathBuf::from(name)
}

/// Refuse while a settlement file is there. [`super::unsettled::settle`] is what an
/// open does about one.
pub(crate) fn refuse_unsettled(index: &Path) -> Result<(), String> {
    let path = settlement_path(index);
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "inspect compaction settlement {}: {error}",
            path.display()
        )),
        Ok(_) => Err(unresolved(&path, "nothing has settled it yet")),
    }
}

/// The refusal of a shard whose settlement file at `path` can't be settled.
pub(super) fn unresolved(path: &Path, why: &str) -> String {
    format!(
        "compaction settlement {} is unresolved: {why}; keep the shard offline and recover on \
         verified storage",
        path.display()
    )
}

/// The refusal of a start that `error` kept from settling the file at `path`. A disk
/// without room has lost nothing, and the next start with room goes on.
pub(super) fn stopped_by(path: &Path, error: &io::Error) -> String {
    match error.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => format!(
            "compaction settlement {} can't be settled: {error}; make room and start the \
             shard again",
            path.display()
        ),
        _ => unresolved(path, &error.to_string()),
    }
}

pub(super) fn retry_interrupted<T>(mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match operation() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

impl Settlement {
    pub(super) fn uncertainty(&self) -> Option<&str> {
        match &self.state {
            State::Uncertain(reason) => Some(reason),
            _ => None,
        }
    }

    /// Have the description of the transaction on disk a second time, in a file that
    /// says that the disk has reported no error.
    fn arm(&mut self, path: &Path, marker: &CommitMarker) -> io::Result<()> {
        let mut text = vec![NO_ERROR_SO_FAR];
        serde_json::to_writer_pretty(&mut text, marker)?;
        let file = self
            .file
            .insert(retry_interrupted(|| fs::File::create_new(path))?);
        file.write_all(&text)?;
        #[cfg(test)]
        crate::disk_watch::syncing(path);
        retry_interrupted(|| file.sync_all())?;
        retry_interrupted(|| fsync_parent(path))
    }

    /// Say in the settlement file that the disk reported an error: the next start
    /// can't learn it from the disk, which may confirm the same files later though
    /// it never wrote them. A disk that doesn't take this either is found by
    /// [`super::unsettled::settle`].
    fn note_the_error(&self) {
        if let Some(mut file) = self.file.as_ref() {
            let noted = file.rewind().and_then(|()| file.write_all(&[DISK_ERROR]));
            if let Err(error) = noted.and_then(|()| file.sync_all()) {
                eprintln!("compaction: noting a disk error beside the marker: {error}");
            }
        }
    }

    pub(super) fn finish(&mut self, index: &Path, marker: &CommitMarker) -> io::Result<()> {
        let path = marker_path(index);
        let guard = settlement_path(index);
        if let State::Uncertain(message) = &self.state {
            return Err(io::Error::other(message.clone()));
        }
        if matches!(self.state, State::Pending) {
            #[cfg(test)]
            injected(CommitFault::Removal)?;
            let armed = self.arm(&guard, marker);
            self.checked("prepare settlement", &guard, armed)?;
            self.checked(
                "unlink marker",
                &path,
                retry_interrupted(|| unlink_marker(&path)),
            )?;
            self.state = State::Unlinked;
        }
        // A test can interrupt before issuing the sync. An error returned
        // by the sync itself must survive a later clean syscall or reopen.
        #[cfg(test)]
        injected(CommitFault::DirectorySync)?;
        self.checked(
            "sync marker removal",
            &path,
            retry_interrupted(|| sync_marker_parent(&path)),
        )?;
        self.checked(
            "remove settlement",
            &guard,
            retry_interrupted(|| fs::remove_file(&guard)),
        )?;
        self.checked(
            "sync settlement removal",
            &guard,
            retry_interrupted(|| fsync_parent(&guard)),
        )
    }

    fn checked(&mut self, action: &str, path: &Path, result: io::Result<()>) -> io::Result<()> {
        result.map_err(|error| {
            let message = format!(
                "{action} {}: {error}; compaction settlement is uncertain. Keep the shard offline for storage recovery",
                path.display()
            );
            self.note_the_error();
            self.state = State::Uncertain(message.clone());
            io::Error::new(error.kind(), message)
        })
    }
}

fn unlink_marker(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    {
        injected(CommitFault::InterruptedUnlink)?;
        injected(CommitFault::UnlinkIo)?;
    }
    fs::remove_file(path)?;
    #[cfg(test)]
    injected(CommitFault::UnlinkLandedIo)?;
    Ok(())
}

pub(super) fn sync_marker_parent(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    injected(CommitFault::SyncIo)?;
    fsync_parent(path)
}
