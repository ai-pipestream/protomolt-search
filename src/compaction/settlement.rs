//! Keep the transaction description across an ambiguous marker removal.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::marker_path;
use super::recovery::CommitMarker;
#[cfg(test)]
use super::recovery::{injected, CommitFault};
use crate::postings::fsync_parent;

#[derive(Debug, Default)]
pub(super) enum Settlement {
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

/// A process restart cannot certify a namespace operation that reported a
/// storage error. Even a partial settlement file requires offline recovery.
pub(crate) fn refuse_unsettled(index: &Path) -> Result<(), String> {
    let path = settlement_path(index);
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("inspect compaction settlement {}: {error}", path.display())),
        Ok(_) => Err(format!(
            "compaction settlement {} is unresolved; keep the shard offline and recover on verified storage",
            path.display()
        )),
    }
}

fn retry_interrupted<T>(mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match operation() {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

fn arm(path: &Path, marker: &CommitMarker) -> io::Result<()> {
    let mut file = retry_interrupted(|| fs::File::create_new(path))?;
    file.write_all(&serde_json::to_vec_pretty(marker)?)?;
    retry_interrupted(|| file.sync_all())?;
    retry_interrupted(|| fsync_parent(path))
}

impl Settlement {
    pub(super) fn finish(&mut self, index: &Path, marker: &CommitMarker) -> io::Result<()> {
        let path = marker_path(index);
        let guard = settlement_path(index);
        if let Self::Uncertain(message) = self {
            return Err(io::Error::other(message.clone()));
        }
        if matches!(self, Self::Pending) {
            #[cfg(test)]
            injected(CommitFault::Removal)?;
            self.checked("prepare settlement", &guard, arm(&guard, marker))?;
            self.checked(
                "unlink marker",
                &path,
                retry_interrupted(|| unlink_marker(&path)),
            )?;
            *self = Self::Unlinked;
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
            *self = Self::Uncertain(message.clone());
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
