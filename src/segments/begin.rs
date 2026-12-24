//! The manifest a catalog has before its first segment.
//!
//! The first write of a catalog puts an empty manifest in place before it
//! stages anything. So a catalog that holds a segment and no manifest has
//! lost it. Nothing else on disk tells which segments were published, and
//! none of them may count as a leftover.

use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

/// The name of the first segment a shard ever seals.
const FIRST_SEAL: &str = "seg-00000001";

/// Put an empty manifest in place if the catalog at `root` has none.
pub(super) fn begin_catalog(root: &Path) -> Result<(), String> {
    match SegmentCatalog::read_manifest(root)? {
        Some(_) => Ok(()),
        None => place_empty_manifest(root),
    }
}

/// The second half of [`begin_catalog`], which another process can overtake.
pub(super) fn place_empty_manifest(root: &Path) -> Result<(), String> {
    static CREATED: AtomicU64 = AtomicU64::new(0);
    let path = SegmentCatalog::manifest_path(root);
    let mut temp = path.as_os_str().to_owned();
    let created = CREATED.fetch_add(1, Ordering::Relaxed);
    temp.push(format!(".new-{}-{created}", std::process::id()));
    let temp = PathBuf::from(temp);
    let written = write_json(&temp, &SegmentSetManifest::default()).and_then(|()| {
        // A link never replaces what is there, as a rename would.
        match std::fs::hard_link(&temp, &path) {
            Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => {
                Err(format!("create {}: {error}", path.display()))
            }
            _ => Ok(()),
        }
    });
    let _ = std::fs::remove_file(&temp);
    written?;
    sync_directory(root)
}

/// Whether two reads of a manifest are of one generation. A catalog that
/// published nothing has none, or the empty one its first write began with.
pub(super) fn same_generation(
    one: Option<&SegmentSetManifest>,
    other: Option<&SegmentSetManifest>,
) -> bool {
    let empty = SegmentSetManifest::default();
    one.unwrap_or(&empty) == other.unwrap_or(&empty)
}

/// The segment directories of the catalog at `root`, by name. A private
/// stage (`.tmp-…`) belongs to a write that never published, and a plain
/// file is not a segment.
pub(crate) fn sealed_segments(root: &Path) -> Result<Vec<String>, String> {
    let segments = root.join("segments");
    let failed = |error: std::io::Error| format!("list {}: {error}", segments.display());
    let entries = match std::fs::read_dir(&segments) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(failed(error)),
    };
    let mut sealed = Vec::new();
    for entry in entries {
        let entry = entry.map_err(failed)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with(".tmp-") && entry.file_type().map_err(failed)?.is_dir() {
            sealed.push(name);
        }
    }
    sealed.sort();
    Ok(sealed)
}

/// What a reader that found no manifest at `root` goes by: none if the
/// catalog holds no segment, and a refusal if it does. Another process may
/// have begun the catalog in the meantime, so the segments are listed first
/// and the manifest is read again: any segment listed was staged after it.
pub(super) fn missing_manifest(root: &Path) -> Result<Option<SegmentSetManifest>, String> {
    let sealed = sealed_segments(root)?;
    let manifest = SegmentCatalog::manifest_on_disk(root)?;
    if manifest.is_none() && !sealed.is_empty() {
        return Err(format!(
            "{} is missing but the catalog holds segments {sealed:?}; restore the manifest from \
             a snapshot or a backup{}",
            SegmentCatalog::manifest_path(root).display(),
            unless_none_was_there(root, &sealed)
        ));
    }
    Ok(manifest)
}

/// Older versions staged a shard's first segment without a manifest, so one
/// that died there left none to restore. Any other segment tells that a
/// manifest was there, or that a source publication wrote it: its operator
/// is not told to put published segments aside.
fn unless_none_was_there(root: &Path, sealed: &[String]) -> String {
    if sealed != [FIRST_SEAL] {
        return String::new();
    }
    format!(
        ". If there is none because this shard never finished a flush or a seal, a write that \
         an older version began died here: copy the shard's files, move {} aside, start the \
         node and ingest again",
        root.join("segments").display()
    )
}
