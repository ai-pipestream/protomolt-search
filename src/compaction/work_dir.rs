//! The directory a compaction builds in: whose it is, who works in it, and
//! clearing what a run that ended early left there.

use std::path::{Path, PathBuf};

use tonic::Status;

use crate::segments::StageClaim;

use super::default_work_dir;

/// The file in a work directory that names the shard whose compaction it is.
const OWNER: &str = "compaction-of";

/// The work directory of a running compaction. Every process on the machine
/// sees the claim, and it ends with the process that took it.
#[derive(Debug)]
pub(super) struct WorkDir {
    path: PathBuf,
    _claim: StageClaim,
}

/// The work directory a request asks for. One with something in it that no
/// compaction of this shard put there is refused.
pub(super) fn resolve(index_path: &Path, requested: &str) -> Result<PathBuf, Status> {
    let path = if requested.is_empty() {
        default_work_dir(index_path)
    } else {
        PathBuf::from(requested)
    };
    if path.exists() {
        check_ours(index_path, &path)?;
    }
    Ok(path)
}

/// Refuse a directory with something in it, unless it is this shard's: by its
/// name beside the index, or by the owner a run wrote into it.
fn check_ours(index_path: &Path, path: &Path) -> Result<(), Status> {
    let ours = path == default_work_dir(index_path)
        || std::fs::read(path.join(OWNER))
            .is_ok_and(|owner| owner == index_path.as_os_str().as_encoded_bytes());
    if ours || entries(path)?.is_empty() {
        return Ok(());
    }
    Err(Status::failed_precondition(format!(
        "compaction work directory {} is not empty, and nothing in it says that a compaction of \
         this shard left it; inspect and remove it",
        path.display()
    )))
}

fn entries(path: &Path) -> Result<Vec<std::fs::DirEntry>, Status> {
    std::fs::read_dir(path)
        .and_then(Iterator::collect)
        .map_err(|e| Status::internal(format!("read {}: {e}", path.display())))
}

impl WorkDir {
    /// Create the directory at `path`, or take over what an earlier run of
    /// this shard left there. The caller is the shard's one compaction, and
    /// has checked that no cutover of it is pending or waits for a rollback:
    /// nothing in the directory is needed then.
    pub(super) fn claim(index_path: &Path, path: &Path) -> Result<Self, Status> {
        std::fs::create_dir_all(path)
            .map_err(|e| Status::internal(format!("mkdir {}: {e}", path.display())))?;
        let claim = StageClaim::take(path)
            .map_err(Status::internal)?
            .ok_or_else(|| {
                Status::failed_precondition(format!(
                    "another compaction is at work in the work directory {}",
                    path.display()
                ))
            })?;
        // Again under the claim: another shard's run may have come and gone.
        check_ours(index_path, path)?;
        if clear(path)? {
            eprintln!(
                "compaction: cleared the work directory {}, left by a run that ended early",
                path.display()
            );
        }
        std::fs::write(path.join(OWNER), index_path.as_os_str().as_encoded_bytes())
            .map_err(|e| Status::internal(format!("write into {}: {e}", path.display())))?;
        Ok(Self {
            path: path.to_path_buf(),
            _claim: claim,
        })
    }

    /// Remove the directory at the end of the run. What a failure leaves, the
    /// next run clears.
    pub(super) fn remove(self) {
        let removed = clear(&self.path).and_then(|_| {
            std::fs::remove_dir_all(&self.path).map_err(|e| Status::internal(e.to_string()))
        });
        if let Err(error) = removed {
            eprintln!(
                "compaction: removing the work directory {} failed: {}; the next compaction of \
                 the shard clears it",
                self.path.display(),
                error.message()
            );
        }
    }
}

/// Empty the directory, except for the name of its owner: a clearing that is
/// cut short leaves a directory the next run still knows. Returns whether
/// there was anything in it.
fn clear(path: &Path) -> Result<bool, Status> {
    let mut left = entries(path)?;
    left.retain(|entry| entry.file_name() != OWNER);
    let any = !left.is_empty();
    for entry in left {
        let entry_path = entry.path();
        entry
            .file_type()
            .and_then(|kind| {
                if kind.is_dir() {
                    std::fs::remove_dir_all(&entry_path)
                } else {
                    std::fs::remove_file(&entry_path)
                }
            })
            .map_err(|e| Status::internal(format!("remove {}: {e}", entry_path.display())))?;
    }
    Ok(any)
}
