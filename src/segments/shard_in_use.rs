//! Whether another process on this host has a file of a shard open.
//!
//! A node takes no lock on its shard, so an offline tool looks at what the
//! other processes hold instead: every open file and every mapping whose
//! path starts with the shard's index path. A node on another host that
//! uses the same disk is not seen.

use std::path::Path;

/// Refuse when another process on this host has a file of the shard at
/// `index_path` open or mapped, or when that cannot be told.
pub(crate) fn refuse_if_in_use(index_path: &Path) -> Result<(), String> {
    let index = std::path::absolute(index_path)
        .map_err(|e| format!("resolve {}: {e}", index_path.display()))?;
    let prefix = index.to_string_lossy().into_owned();
    let owner = owner_of(&index)?;
    let processes = std::fs::read_dir("/proc").map_err(|e| {
        format!(
            "cannot list the processes of this host ({e}), so a node that holds the shard \
             would not be seen; run this on Linux"
        )
    })?;
    let me = std::process::id().to_string();
    for entry in processes.flatten() {
        let pid = entry.file_name().to_string_lossy().into_owned();
        if pid == me || !pid.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        match holds(&entry.path(), &prefix) {
            Ok(false) => {}
            Ok(true) => {
                return Err(format!(
                    "process {pid} ({}) has a file of the shard at {} open; stop it first",
                    command_of(&entry.path()),
                    index.display()
                ))
            }
            // A process that is gone, or one of another user than the
            // shard's owner, can't be holding it as a node of that owner.
            Err(_) if uid_of(&entry.path()) != Some(owner) => {}
            Err(error) => {
                return Err(format!(
                    "cannot see the files of process {pid}, which runs as the shard's owner \
                     ({error}); run this as that user or as root"
                ))
            }
        }
    }
    Ok(())
}

/// Whether the process at `proc_dir` has an open file or a mapping whose
/// path starts with `prefix`.
fn holds(proc_dir: &Path, prefix: &str) -> std::io::Result<bool> {
    for fd in std::fs::read_dir(proc_dir.join("fd"))? {
        let target = match std::fs::read_link(fd?.path()) {
            Ok(target) => target,
            // Closed between the listing and the read.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if target.to_string_lossy().starts_with(prefix) {
            return Ok(true);
        }
    }
    let maps = std::fs::read_to_string(proc_dir.join("maps"))?;
    Ok(maps
        .lines()
        .filter_map(|line| line.find('/').map(|at| &line[at..]))
        .any(|path| path.starts_with(prefix)))
}

#[cfg(unix)]
fn owner_of(index: &Path) -> Result<u32, String> {
    use std::os::unix::fs::MetadataExt;
    let of = |path: &Path| std::fs::metadata(path).map(|m| m.uid());
    of(index)
        .or_else(|_| of(&crate::node::segments_root(index)))
        .map_err(|e| format!("read the owner of {}: {e}", index.display()))
}

#[cfg(not(unix))]
fn owner_of(index: &Path) -> Result<u32, String> {
    Err(format!(
        "cannot tell whether a node holds {}; run this on Linux",
        index.display()
    ))
}

fn uid_of(proc_dir: &Path) -> Option<u32> {
    let status = std::fs::read_to_string(proc_dir.join("status")).ok()?;
    let line = status.lines().find(|line| line.starts_with("Uid:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn command_of(proc_dir: &Path) -> String {
    std::fs::read_to_string(proc_dir.join("comm"))
        .map(|name| name.trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}
