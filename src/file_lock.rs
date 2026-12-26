//! An exclusive whole-file lock with an owner.
use std::fs::{File, TryLockError};

/// An exclusive lock on a whole file, held until it is dropped.
///
/// The lock belongs to the open file, and closing a file lets it go only
/// when nothing else has that open file. Others can have it for a moment: a
/// child process between fork and exec, and any program that looks at this
/// process's open files, as `lsof` and process monitors do. The owner's drop
/// therefore releases the lock by name, so the next open succeeds at once
/// whoever else has the file. A process that dies runs no drop; the system
/// then releases the lock as it closes the process's files.
pub(crate) struct ExclusiveLock {
    file: File,
}

impl ExclusiveLock {
    /// Lock `file`, or fail at once when another open file has the lock.
    pub(crate) fn try_acquire(file: File) -> Result<Self, TryLockError> {
        file.try_lock()?;
        Ok(Self { file })
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for ExclusiveLock {
    fn drop(&mut self) {
        // The close that follows releases the lock when this call can't.
        let _ = self.file.unlock();
    }
}
