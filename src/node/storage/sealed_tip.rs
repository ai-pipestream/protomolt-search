//! The rows a shard's catalog has sealed, read before its log opens.
//!
//! The log is cut back at open to its last durable point for this count,
//! so a count read as 0 over a shard that published rows destroys every
//! sealed record. A catalog with no manifest has sealed nothing only when
//! nothing else on disk proves it did.

use std::path::Path;

use super::paths::{live_docs_sidecar_path, probe_path_exists, segments_root};
use crate::live_docs::LiveDocs;
use crate::segments::SegmentCatalog;

/// The rows the shard's catalog has sealed: the count its log's last
/// durable point names, read straight from the manifest so WAL
/// reconciliation does not depend on attachment order. A manifest that
/// cannot be read is refused, and so is a missing one beside a live-doc
/// overlay that covers sealed rows.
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

/// Refuse a shard whose catalog has no manifest while its live-doc
/// overlay covers sealed rows: a flush writes the overlay after it
/// publishes the manifest, so that pair is a manifest that was lost, or the
/// whole catalog with it. One lost beside its segments is refused by
/// [`SegmentCatalog::read_manifest`].
pub(in crate::node) fn refuse_rows_without_manifest(index_path: &Path) -> Result<(), String> {
    let overlay = live_docs_sidecar_path(index_path);
    if !probe_path_exists(&overlay, "live-docs sidecar")? {
        return Ok(());
    }
    let rows = LiveDocs::open(&overlay)
        .map_err(|error| format!("load {}: {error}", overlay.display()))?
        .persisted_rows();
    if rows == 0 {
        return Ok(());
    }
    Err(format!(
        "{} is missing but the live-doc overlay {} covers {rows} sealed rows; restore the \
         manifest from a snapshot or a backup",
        SegmentCatalog::manifest_path(&segments_root(index_path)).display(),
        overlay.display()
    ))
}
