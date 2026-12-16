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
/// is a missing one beside sealed segments or a live-doc overlay that
/// covers rows.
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

/// Refuse a shard whose catalog has no manifest while its directory holds
/// what only a publication leaves: a sealed segment directory, or a
/// live-doc overlay over sealed rows (a flush writes the overlay after it
/// publishes the manifest). A crash between a first seal's rename and its
/// publication leaves a sealed directory too; the next seal already
/// refuses that state, so the open names it instead.
pub(in crate::node) fn refuse_rows_without_manifest(index_path: &Path) -> Result<(), String> {
    let root = segments_root(index_path);
    let manifest = SegmentCatalog::manifest_path(&root);
    if let Some(segment) = first_sealed_segment(&root.join("segments"))? {
        return Err(format!(
            "{} is missing but sealed segment {segment:?} is there; restore the manifest, or \
             remove the sealed segments to open an empty catalog",
            manifest.display()
        ));
    }
    let overlay = live_docs_sidecar_path(index_path);
    if probe_path_exists(&overlay, "live-docs sidecar")? {
        let rows = LiveDocs::open(&overlay)
            .map_err(|error| format!("load {}: {error}", overlay.display()))?
            .persisted_rows();
        if rows > 0 {
            return Err(format!(
                "{} is missing but the live-doc overlay {} covers {rows} sealed rows; restore \
                 the manifest",
                manifest.display(),
                overlay.display()
            ));
        }
    }
    Ok(())
}

/// The first sealed segment directory under `segments`, by name. A
/// private stage (`.tmp-…`) belongs to a build that never published.
fn first_sealed_segment(segments: &Path) -> Result<Option<String>, String> {
    let failed = |error: std::io::Error| format!("list {}: {error}", segments.display());
    let entries = match std::fs::read_dir(segments) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(failed(error)),
    };
    let mut sealed = Vec::new();
    for entry in entries {
        let name = entry.map_err(failed)?.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(".tmp-") {
            sealed.push(name.into_owned());
        }
    }
    sealed.sort();
    Ok(sealed.into_iter().next())
}
