//! Directories of the shards under `--data-dir`.

use std::io::ErrorKind;
use std::path::Path;

pub(super) fn create_dir(dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|error| format!("create {}: {error}", dir.display()))
}

/// Create `dir` and what is missing above it, so that a power loss takes none
/// of them back.
pub(super) fn create_dir_durably(dir: &Path) -> Result<(), String> {
    if dir.as_os_str().is_empty() || dir.exists() {
        return Ok(());
    }
    if let Some(parent) = dir.parent() {
        create_dir_durably(parent)?;
    }
    create_dir(dir)?;
    crate::postings::fsync_parent(dir)
        .map_err(|error| format!("fsync the place of {}: {error}", dir.display()))
}

/// Whether nothing is at `path`, not even a link that leads nowhere.
pub(super) fn is_absent(path: &Path) -> bool {
    let entry = std::fs::symlink_metadata(path);
    matches!(entry, Err(error) if error.kind() == ErrorKind::NotFound)
}

/// The names of what is in `dir`, if there is one.
pub(super) fn names_in(dir: &Path) -> Result<Vec<String>, String> {
    let entries = match std::fs::read_dir(dir) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        entries => entries,
    };
    let names = entries.and_then(|entries| {
        let name = |entry: std::fs::DirEntry| entry.file_name().to_string_lossy().into_owned();
        entries.map(|entry| entry.map(name)).collect()
    });
    names.map_err(|error| format!("read {}: {error}", dir.display()))
}

/// Delete the directory at `dir`, if there is one.
pub(super) fn remove_dir(dir: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(format!("remove {}: {error}", dir.display()))
        }
        _ => Ok(()),
    }
}

/// Rename `from` to `to`, on one filesystem.
pub(super) fn move_to(from: &Path, to: &Path) -> Result<(), String> {
    std::fs::rename(from, to)
        .map_err(|error| format!("move {} to {}: {error}", from.display(), to.display()))
}

/// Leave the empty file `mark` for good.
pub(super) fn leave_mark(mark: &Path) -> Result<(), String> {
    if let Some(dir) = mark.parent() {
        create_dir_durably(dir)?;
    }
    std::fs::File::create(mark)
        .and_then(|_| crate::postings::fsync_parent(mark))
        .map_err(|error| format!("write {}: {error}", mark.display()))
}

/// Remove the file `mark` for good, if it is there.
pub(super) fn remove_mark(mark: &Path) -> Result<(), String> {
    let removed = std::fs::remove_file(mark);
    match removed.and_then(|()| crate::postings::fsync_parent(mark)) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(format!("remove {}: {error}", mark.display()))
        }
        _ => Ok(()),
    }
}
