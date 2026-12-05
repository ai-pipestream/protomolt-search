//! What a rollback does with the cutover's manifest copy, depending on
//! whether the catalog has a manifest on disk.

use super::super::recovery::{write_marker, CommitMarker};
use super::walless_fixture::temp_shard_dir;
use super::*;
use crate::segments::SegmentSetManifest;

/// An interrupted cutover's marker and manifest copy (`copy`) over a catalog
/// root whose manifest is `on_disk`; returns the index path.
fn interrupted(
    label: &str,
    copy: &SegmentSetManifest,
    on_disk: Option<&SegmentSetManifest>,
) -> PathBuf {
    let index_path = temp_shard_dir(label).join("shard.tv");
    let root = crate::node::segments_root(&index_path);
    std::fs::create_dir_all(&root).unwrap();
    crate::segments::write_manifest_file(&manifest_backup_path(&root), copy).unwrap();
    if let Some(on_disk) = on_disk {
        crate::segments::write_manifest_file(&SegmentCatalog::manifest_path(&root), on_disk)
            .unwrap();
    }
    let marker = CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 0,
        walless: true,
        work_dir: default_work_dir(&index_path),
        staged_segments: Vec::new(),
        replaced_segments: Vec::new(),
        live_docs_kept: false,
    };
    write_marker(&index_path, &marker).unwrap();
    index_path
}

/// The default copy the cutover takes of a missing manifest: the catalog
/// had none, so the rollback leaves none.
#[test]
fn a_default_copy_over_a_catalog_without_a_manifest_is_removed() {
    let copy = SegmentSetManifest::default();
    let index_path = interrupted("rollback-default-copy", &copy, None);
    let root = crate::node::segments_root(&index_path);
    recover_interrupted(&index_path);
    assert!(!marker_path(&index_path).exists());
    assert!(!manifest_backup_path(&root).exists());
    assert!(!SegmentCatalog::manifest_path(&root).exists());
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A copy of a published manifest while none is on disk is not a state the
/// cutover produces. The rollback restores the copy rather than conclude the
/// catalog was empty, which would hide its segments and, with a WAL, cut the
/// log back to no rows at the open.
#[test]
fn a_published_copy_over_a_catalog_without_a_manifest_is_restored() {
    let copy = SegmentSetManifest {
        epoch: 7,
        ..SegmentSetManifest::default()
    };
    let index_path = interrupted("rollback-published-copy", &copy, None);
    let root = crate::node::segments_root(&index_path);
    recover_interrupted(&index_path);
    assert!(!marker_path(&index_path).exists());
    assert!(!manifest_backup_path(&root).exists());
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), Some(copy));
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A default copy under a manifest the cutover published (an open after a
/// crash past the publication over a catalog that had none) is restored as
/// every copy is: the published manifest names the staged outputs the
/// rollback removes.
#[test]
fn a_default_copy_under_a_published_manifest_is_restored() {
    let copy = SegmentSetManifest::default();
    let published = SegmentSetManifest {
        epoch: 1,
        ..SegmentSetManifest::default()
    };
    let index_path = interrupted("rollback-over-publication", &copy, Some(&published));
    let root = crate::node::segments_root(&index_path);
    recover_interrupted(&index_path);
    assert!(!marker_path(&index_path).exists());
    assert!(!manifest_backup_path(&root).exists());
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), Some(copy));
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A rollback cut short after any of its steps over a catalog that had no
/// manifest keeps the copy until the marker is gone, so the next open finds
/// it again and finishes, still without a manifest.
#[test]
fn a_default_copy_outlives_a_rollback_cut_short_after_any_step() {
    use crate::compaction::rollback::INTERRUPT_ROLLBACK;
    let copy = SegmentSetManifest::default();
    let mut steps = 1;
    loop {
        let label = format!("rollback-default-copy-cut-{steps}");
        let index_path = interrupted(&label, &copy, None);
        let root = crate::node::segments_root(&index_path);
        INTERRUPT_ROLLBACK.with(|left| left.set(Some(steps)));
        let cut_short = std::panic::catch_unwind(|| recover_interrupted(&index_path)).is_err();
        INTERRUPT_ROLLBACK.with(|left| left.set(None));
        // The marker goes in the last step; the copy, after it.
        assert_eq!(marker_path(&index_path).exists(), cut_short && steps < 4);
        assert_eq!(manifest_backup_path(&root).exists(), cut_short);
        assert!(!SegmentCatalog::manifest_path(&root).exists());

        recover_interrupted(&index_path);
        assert!(!marker_path(&index_path).exists());
        assert!(!manifest_backup_path(&root).exists());
        assert!(!SegmentCatalog::manifest_path(&root).exists());
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
        if !cut_short {
            // Restoring the manifest, removing unpublished segments,
            // restoring the sidecar and removing the marker.
            assert_eq!(steps, 5, "a rollback without a WAL has four steps");
            break;
        }
        steps += 1;
    }
}
