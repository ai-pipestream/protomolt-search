//! Telling the directory a running write stages from one a dead write left,
//! and removing the second.
//!
//! A write copies a segment into a private directory, renames that to the
//! segment's id, and only then publishes the manifest that names it. A
//! process that dies on the way leaves a directory behind, in the place the
//! next write of that id needs.

use std::fs::{File, TryLockError};

use super::*;

/// A write's hold on the directory it stages, from its creation until the
/// write has published it or given it up. It is a lock on the directory
/// itself, so it goes through the rename with it, every process on the
/// machine sees it, and it ends with the process that took it.
#[derive(Debug)]
pub(crate) struct StageClaim(File);

impl StageClaim {
    /// Claim the directory at `path`. `None` while another write holds it.
    pub(crate) fn take(path: &Path) -> Result<Option<Self>, String> {
        let directory = File::open(path);
        Self::of(directory, path).map_err(|error| format!("claim {}: {error}", path.display()))
    }

    /// Claim `directory`, opened at `path`. `None` when another write holds
    /// it, or has removed it since and made its own there.
    pub(super) fn of(
        directory: std::io::Result<File>,
        path: &Path,
    ) -> std::io::Result<Option<Self>> {
        let claim = Self(directory?);
        match claim.0.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error),
        }
        let there = same_directory(&claim.0.metadata()?, &std::fs::metadata(path)?);
        Ok(there.then_some(claim))
    }
}

#[cfg(unix)]
fn same_directory(held: &std::fs::Metadata, there: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    (held.dev(), held.ino()) == (there.dev(), there.ino())
}

/// Nothing here tells two directories apart, so none is claimed.
#[cfg(not(unix))]
fn same_directory(_: &std::fs::Metadata, _: &std::fs::Metadata) -> bool {
    false
}

impl Drop for StageClaim {
    fn drop(&mut self) {
        // By name: closing the file would leave the lock with any child
        // process that was forked and has not started its program yet.
        let _ = self.0.unlock();
    }
}

/// How the name of a compaction's output starts, and no other segment's. A
/// compaction holds no claim on its outputs while it catches up with the
/// shard, so a write under such a name would clear them as leftovers. Only
/// the shard's next compaction does ([`clear_compaction_leftovers`]).
pub(crate) const COMPACTED: &str = "cmp-";

/// The private directory a write of segment `id` stages it in.
pub(super) fn private_stage(id: &str, generation: u64) -> String {
    format!(".tmp-{id}-{}-{generation}", std::process::id())
}

/// Whether `name` is a [`private_stage`] of `id`, from any process.
fn is_private_stage(name: &str, id: &str) -> bool {
    name.strip_prefix(".tmp-")
        .and_then(|rest| rest.strip_prefix(id))
        .and_then(|rest| rest.strip_prefix('-'))
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(process, generation)| {
            process.parse::<u32>().is_ok() && generation.parse::<u64>().is_ok()
        })
}

/// Remove what dead writes left where segment `id` is about to be staged:
/// the directory under its id and its private ones. The caller holds the
/// catalog's update lock. A directory that a running write holds or that a
/// manifest names is an error and stays, and so does a compaction's output.
pub(super) fn clear_leftovers(root: &Path, id: &str) -> Result<(), String> {
    if id.starts_with(COMPACTED) {
        return Err(format!(
            "segment {id:?} has the name of a compaction's output"
        ));
    }
    let segments = root.join("segments");
    let failed = |error| format!("list {}: {error}", segments.display());
    for entry in std::fs::read_dir(&segments).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name();
        let theirs = |name: &str| name == id || is_private_stage(name, id);
        if name.to_str().is_some_and(theirs) {
            let directory = entry.file_type().map_err(failed)?.is_dir();
            clear(root, id, &entry.path(), directory)?;
        }
    }
    Ok(())
}

/// Remove what compactions that ended early left in the catalog at `root`:
/// outputs that no manifest names, and the private directories of outputs
/// they were still writing. The caller is the shard's one running compaction
/// and has staged nothing yet, so every such directory is a leftover.
pub(crate) fn clear_compaction_leftovers(root: &Path) -> Result<(), String> {
    let segments = root.join("segments");
    if !segments.exists() {
        return Ok(());
    }
    SegmentCatalog::with_generation_lock(root, || {
        let failed = |error| format!("list {}: {error}", segments.display());
        let mut left = Vec::new();
        for entry in std::fs::read_dir(&segments).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            if let Some(name) = entry.file_name().to_str() {
                let id = name.strip_prefix(".tmp-").unwrap_or(name);
                if id.starts_with(COMPACTED) {
                    let directory = entry.file_type().map_err(failed)?.is_dir();
                    left.push((name.to_string(), entry.path(), directory));
                }
            }
        }
        if left.is_empty() {
            return Ok(());
        }
        let mut named = std::collections::BTreeSet::new();
        for (_, manifest) in manifests(root)? {
            named.extend(manifest.segments.into_iter().map(|s| s.segment_id));
        }
        left.retain(|(name, ..)| !named.contains(name));
        for (name, path, directory) in left {
            clear(root, &name, &path, directory)?;
        }
        Ok(())
    })?
}

fn clear(root: &Path, id: &str, directory: &Path, is_directory: bool) -> Result<(), String> {
    let kept =
        |reason: String| format!("{} is in the way and stays: {reason}", directory.display());
    if !is_directory {
        return Err(kept("it is not a directory".into()));
    }
    let claim = StageClaim::take(directory)
        .map_err(&kept)?
        .ok_or_else(|| kept("another write is staging it".into()))?;
    // Read under the claim: a write that published the directory held it
    // until the manifest was in place.
    if let Some(manifest) = manifest_naming(root, id).map_err(&kept)? {
        return Err(kept(format!("{} names it", manifest.display())));
    }
    eprintln!(
        "segments: removing {}, left by a write that ended before it published segment {id:?}",
        directory.display()
    );
    std::fs::remove_dir_all(directory).map_err(|error| kept(format!("remove it: {error}")))?;
    drop(claim);
    Ok(())
}

/// The manifest that names segment `id`.
fn manifest_naming(root: &Path, id: &str) -> Result<Option<PathBuf>, String> {
    let names = |(path, manifest): (PathBuf, SegmentSetManifest)| {
        let named = manifest.segments.iter().any(|s| s.segment_id == id);
        named.then_some(path)
    };
    Ok(manifests(root)?.into_iter().find_map(names))
}

/// The manifests on disk: the catalog's own, and the copy a compaction
/// cutover keeps beside it for a rollback.
fn manifests(root: &Path) -> Result<Vec<(PathBuf, SegmentSetManifest)>, String> {
    let mut found = Vec::new();
    if let Some(manifest) = SegmentCatalog::read_manifest(root)? {
        found.push((SegmentCatalog::manifest_path(root), manifest));
    }
    let copy = crate::compaction::manifest_backup_path(root);
    let failed = |error: &dyn std::fmt::Display| format!("{}: {error}", copy.display());
    match std::fs::read(&copy) {
        Ok(bytes) => {
            let manifest =
                SegmentCatalog::parse_manifest(&bytes).map_err(|error| failed(&error))?;
            found.push((copy, manifest));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(failed(&error)),
    }
    Ok(found)
}
