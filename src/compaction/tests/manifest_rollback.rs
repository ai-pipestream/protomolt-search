//! What a rollback does with the live manifest: the marker says whether the
//! cutover kept a copy to write back or found no manifest to keep.

use super::super::recovery::{keep_manifest, write_marker, CommitMarker};
use super::walless_fixture::temp_shard_dir;
use super::*;
use crate::segments::SegmentSetManifest;

fn at_epoch(epoch: u64) -> SegmentSetManifest {
    SegmentSetManifest {
        epoch,
        ..SegmentSetManifest::default()
    }
}

/// The output the interrupted cutover staged under the catalog.
const STAGED: &str = "cmp-000001-0000";

/// An interrupted WAL cutover over a catalog root whose manifest is
/// `on_disk`: its marker, its staged output, the log generation it wrote,
/// and the manifest copy it kept, if it kept one. Returns the index path.
fn interrupted(
    label: &str,
    kept: Option<&SegmentSetManifest>,
    on_disk: Option<&SegmentSetManifest>,
) -> PathBuf {
    let index_path = temp_shard_dir(label).join("shard.tv");
    let root = crate::node::segments_root(&index_path);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(wal::gen_dir(&wal::wal_dir(&index_path), 1)).unwrap();
    if let Some(kept) = kept {
        crate::segments::write_manifest_file(&manifest_backup_path(&root), kept).unwrap();
    }
    if let Some(on_disk) = on_disk {
        crate::segments::write_manifest_file(&SegmentCatalog::manifest_path(&root), on_disk)
            .unwrap();
    }
    std::fs::create_dir_all(SegmentCatalog::segment_dir(&root, STAGED)).unwrap();
    let marker = CommitMarker {
        format: MARKER_FORMAT,
        old_wal_generation: 0,
        new_wal_generation: 1,
        walless: false,
        work_dir: default_work_dir(&index_path),
        staged_segments: vec![STAGED.into()],
        replaced_segments: Vec::new(),
        live_docs_kept: false,
        manifest_kept: kept.is_some(),
    };
    write_marker(&index_path, &marker).unwrap();
    index_path
}

/// The rollback ended: no marker, copy, staged output or rewritten log
/// generation is left, and the live manifest is `expected`.
fn assert_rolled_back_to(index_path: &Path, expected: Option<&SegmentSetManifest>) {
    let root = crate::node::segments_root(index_path);
    assert!(!marker_path(index_path).exists());
    assert!(!manifest_backup_path(&root).exists());
    assert!(!SegmentCatalog::segment_dir(&root, STAGED).exists());
    assert!(!wal::gen_dir(&wal::wal_dir(index_path), 1).exists());
    assert_eq!(
        SegmentCatalog::read_manifest(&root).unwrap().as_ref(),
        expected
    );
}

/// The cutover copies a manifest that is there and writes nothing for a
/// catalog that has published none.
#[test]
fn keeping_copies_only_a_manifest_that_is_there() {
    let root = temp_shard_dir("keep-manifest").join("shard.tv.segments");
    std::fs::create_dir_all(&root).unwrap();
    assert_eq!(keep_manifest(&root).unwrap(), None);
    assert!(!manifest_backup_path(&root).exists());

    let published = at_epoch(3);
    crate::segments::write_manifest_file(&SegmentCatalog::manifest_path(&root), &published)
        .unwrap();
    assert_eq!(keep_manifest(&root).unwrap().as_ref(), Some(&published));
    let copy = std::fs::read(manifest_backup_path(&root)).unwrap();
    assert_eq!(SegmentCatalog::parse_manifest(&copy).unwrap(), published);
    std::fs::remove_dir_all(root.parent().unwrap()).unwrap();
}

/// A manifest the cutover cannot read is not taken for none, which would let
/// the rollback remove it and every segment: the cutover refuses before it
/// writes a copy or a marker.
#[cfg(unix)]
#[test]
fn a_manifest_that_cannot_be_read_is_not_taken_for_none() {
    let root = temp_shard_dir("keep-unreadable").join("shard.tv.segments");
    std::fs::create_dir_all(&root).unwrap();
    // A link to itself fails every read with something other than "not
    // found", where a check for existence answers "absent".
    let live = SegmentCatalog::manifest_path(&root);
    std::os::unix::fs::symlink(&live, &live).unwrap();
    assert!(!live.exists());
    let refusal = keep_manifest(&root).unwrap_err();
    assert!(refusal.contains("read segment set"), "{refusal}");
    assert!(!manifest_backup_path(&root).exists());
    std::fs::remove_dir_all(root.parent().unwrap()).unwrap();
}

/// A manifest that does not parse is not taken for none either: the cutover
/// refuses, naming it, before it writes a copy or a marker.
#[test]
fn a_manifest_that_does_not_parse_is_not_taken_for_none() {
    let root = temp_shard_dir("keep-torn").join("shard.tv.segments");
    std::fs::create_dir_all(&root).unwrap();
    let live = SegmentCatalog::manifest_path(&root);
    std::fs::write(&live, b"{ torn").unwrap();
    let refusal = keep_manifest(&root).unwrap_err();
    assert!(
        refusal.contains(&live.display().to_string()) && refusal.contains("parse segment set"),
        "{refusal}"
    );
    assert!(!manifest_backup_path(&root).exists());
    std::fs::remove_dir_all(root.parent().unwrap()).unwrap();
}

/// The cutover found no manifest and published its own before it failed.
/// The rollback removes that one: the catalog returns to having published
/// nothing, which is what the serving catalog still expects on disk.
#[test]
fn a_manifest_published_over_a_catalog_that_had_none_is_removed() {
    let index_path = interrupted("rollback-published-over-none", None, Some(&at_epoch(1)));
    recover_interrupted(&index_path).unwrap();
    assert_rolled_back_to(&index_path, None);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// The cutover found no manifest and failed before it published one: the
/// rollback has none to remove and leaves none.
#[test]
fn a_catalog_that_had_no_manifest_and_got_none_is_left_without_one() {
    let index_path = interrupted("rollback-none-over-none", None, None);
    recover_interrupted(&index_path).unwrap();
    assert_rolled_back_to(&index_path, None);
    std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
}

/// A kept copy is written back whatever it holds and whatever is on disk.
/// A copy equal to the default manifest stands for a catalog that had
/// published exactly that, not for one that had published nothing: the
/// marker tells the two apart, the copy's content does not. A copy with no
/// manifest on disk is not a state the cutover produces, and is restored
/// rather than read as an empty catalog, which with a WAL would cut the log
/// back to no rows at the open.
#[test]
fn a_kept_copy_is_restored_whatever_it_holds() {
    for kept in [SegmentSetManifest::default(), at_epoch(7)] {
        for on_disk in [None, Some(at_epoch(9))] {
            let index_path = interrupted("rollback-kept-copy", Some(&kept), on_disk.as_ref());
            recover_interrupted(&index_path).unwrap();
            assert_rolled_back_to(&index_path, Some(&kept));
            std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
        }
    }
}

/// A rollback to no manifest cut short after any of its steps runs again at
/// the next open and ends in the same place: the manifest goes in the first
/// step and stays gone, and the marker, which says there was none, stays
/// until the last. The staged output and the log generation go on the way.
#[test]
fn a_rollback_to_no_manifest_cut_short_after_any_step_runs_again() {
    use crate::compaction::rollback::INTERRUPT_ROLLBACK;
    let mut steps = 1;
    loop {
        let label = format!("rollback-to-none-cut-{steps}");
        let index_path = interrupted(&label, None, Some(&at_epoch(1)));
        let root = crate::node::segments_root(&index_path);
        INTERRUPT_ROLLBACK.with(|left| left.set(Some(steps)));
        let cut_short =
            std::panic::catch_unwind(|| recover_interrupted(&index_path).unwrap()).is_err();
        INTERRUPT_ROLLBACK.with(|left| left.set(None));
        assert_eq!(marker_path(&index_path).exists(), cut_short && steps < 5);
        assert!(!SegmentCatalog::manifest_path(&root).exists());

        recover_interrupted(&index_path).unwrap();
        assert_rolled_back_to(&index_path, None);
        std::fs::remove_dir_all(index_path.parent().unwrap()).unwrap();
        if !cut_short {
            // Removing the manifest, removing unpublished segments,
            // restoring the sidecar, removing the log generation and
            // removing the marker.
            assert_eq!(steps, 6, "a rollback with a WAL has five steps");
            break;
        }
        steps += 1;
    }
}
