//! Directories of the shards under `--data-dir`.

use std::io::ErrorKind;
use std::path::Path;

pub(super) fn create_dir(dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|error| format!("create {}: {error}", dir.display()))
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
