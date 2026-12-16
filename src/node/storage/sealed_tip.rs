//! The rows a shard's catalog has sealed, read before its log opens.
//!
//! The log is cut back to this tip at open, so a tip read as 0 over a
//! shard that published rows destroys every sealed record. A catalog
//! with no manifest has sealed nothing only when nothing else on disk
//! says it did.

use std::path::Path;

use super::paths::{live_docs_sidecar_path, probe_path_exists, segments_root};
use crate::live_docs::LiveDocs;
use crate::segments::SegmentCatalog;

/// The rows the shard's catalog has sealed: the applied tip of its log,
/// read straight from the manifest so WAL reconciliation does not depend
/// on attachment order. A manifest that cannot be read is refused, and so
/// is a missing one beside a live-doc overlay that covers rows or sealed
/// segments past a first seal.
pub(in crate::node) fn sealed_row_tip(index_path: &Path) -> Result<u64, String> {
    let root = segments_root(index_path);
    match SegmentCatalog::read_manifest(&root)? {
        Some(manifest) => Ok(manifest
            .segments
            .iter()
            .map(|segment| segment.base_label.saturating_add(segment.rows))
            .max()
            .unwrap_or(0)),
        None => {
            refuse_rows_without_manifest(index_path)?;
            Ok(0)
        }
    }
}

/// The directory a first seal renames into place before it publishes the
/// manifest.
const FIRST_SEGMENT: &str = "seg-00000001";

/// Refuse a shard whose catalog has no manifest while its directory holds
/// what only a publication leaves: a live-doc overlay over sealed rows (a
/// flush writes the overlay after it publishes the manifest), or sealed
/// segment directories past a first seal. One state is left to open: the
/// first segment alone with no overlay rows. A crash between a first
/// seal's rename and its publication leaves exactly that, its flush was
/// never acknowledged, and the next seal names the unpublished segment.
pub(in crate::node) fn refuse_rows_without_manifest(index_path: &Path) -> Result<(), String> {
    let root = segments_root(index_path);
    let manifest = SegmentCatalog::manifest_path(&root);
    let overlay = live_docs_sidecar_path(index_path);
    if probe_path_exists(&overlay, "live-docs sidecar")? {
        let rows = LiveDocs::open(&overlay)
            .map_err(|error| format!("load {}: {error}", overlay.display()))?
            .persisted_rows();
        if rows > 0 {
            return Err(format!(
                "{} is missing but the live-doc overlay {} covers {rows} sealed rows; restore \
                 the manifest from a snapshot or a backup",
                manifest.display(),
                overlay.display()
            ));
        }
    }
    let sealed = sealed_segments(&root)?;
    if sealed.is_empty() || sealed == [FIRST_SEGMENT] {
        return Ok(());
    }
    Err(format!(
        "{} is missing but sealed segments {sealed:?} are there; restore the manifest from a \
         snapshot or a backup",
        manifest.display()
    ))
}

/// The sealed segment directories of the catalog at `root`, by name. A
/// private stage (`.tmp-…`) belongs to a build that never published, and
/// a plain file is not a segment.
pub(in crate::node) fn sealed_segments(root: &Path) -> Result<Vec<String>, String> {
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
