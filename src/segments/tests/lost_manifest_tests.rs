//! A catalog without a manifest: new when it has no segment, and one that
//! lost its manifest when it has.

use super::super::begin::{missing_manifest, place_empty_manifest};
use super::super::write_steps::{copied_at_each_step, Step};
use super::leftover_tests::{leave, untouched, WRITES};
use super::*;

/// A catalog that published `count` segments of two rows, and its manifest.
fn catalog_with_segments(data: &Fixture, count: u64) -> (PathBuf, SegmentCatalog, PathBuf) {
    let root = data.root.join("catalog");
    let catalog = SegmentCatalog::open(&root).unwrap();
    for generation in 1..=count {
        let id = format!("seg-{generation:08}");
        let source = source_generation(data, &id, (generation - 1) * 2, generation);
        catalog.append(source).unwrap();
    }
    let manifest = SegmentCatalog::manifest_path(&root);
    (root, catalog, manifest)
}

/// Whether the refusal says to go on without the segments, as only a shard
/// that never had a manifest may.
fn advises_moving(refusal: &str, root: &Path) -> bool {
    refusal.contains(&format!("move {} aside", root.join("segments").display()))
}

/// Every step the first write of a catalog can die behind: the catalog
/// opens, and the write runs again and leaves nothing else.
#[test]
fn a_first_write_that_died_at_any_step_runs_again() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("first-{name}"), &["one", "two"]);
        let root = data.root.join("catalog");
        let catalog = SegmentCatalog::open(&root).unwrap();
        let (written, copies) =
            copied_at_each_step(&root, || write(&catalog, source(&data, "s0", 0)));
        written.unwrap();
        for (step, root) in copies {
            let catalog = SegmentCatalog::open(&root).unwrap();
            if step == Step::ManifestRenamed {
                assert_eq!(ids(&catalog.snapshot()), [0, 1], "{name}");
                continue;
            }
            assert!(catalog.snapshot().is_empty(), "{name}, {step:?}");
            let again = write(&catalog, source(&data, "s0", 0)).unwrap();
            assert_eq!(ids(&again), [0, 1], "{name}, {step:?}");
            let there: Vec<_> = std::fs::read_dir(root.join("segments"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            assert_eq!(there, ["s0"], "{name}, {step:?}");
        }
    }
}

/// A lost manifest is not a write that died. No open and no write takes the
/// segments for leftovers, and with the manifest back every row is there.
#[test]
fn published_segments_whose_manifest_is_lost_are_kept() {
    for (name, write) in WRITES {
        for count in [1, 2] {
            let data = publication_fixture(&format!("lost-{name}-{count}"), &["one", "two"]);
            let (root, held, manifest) = catalog_with_segments(&data, count);
            let kept = std::fs::read(&manifest).unwrap();
            std::fs::remove_file(&manifest).unwrap();
            let refusals = [
                write(&held, source(&data, "seg-00000001", 0)).map(|_| ()),
                write(&held, source(&data, "seg-00000009", 0)).map(|_| ()),
                SegmentCatalog::open(&root).map(|_| ()),
                OpenedSegmentSet::open(&root).map(|_| ()),
                clear_leftovers(&root, "seg-00000001"),
                begin_catalog(&root),
            ];
            for refusal in refusals {
                let refusal = refusal.unwrap_err();
                let named = format!("{} is missing", manifest.display());
                assert!(refusal.contains(&named), "{name}: {refusal}");
                assert!(refusal.contains("seg-00000001"), "{name}: {refusal}");
                // Two segments: a manifest was there, whatever became of it.
                assert_eq!(advises_moving(&refusal, &root), count == 1, "{refusal}");
            }
            assert!(!manifest.exists(), "{name}: no other took its place");
            std::fs::write(&manifest, &kept).unwrap();
            let all: Vec<u64> = (0..count * 2).collect();
            assert_eq!(ids(&OpenedSegmentSet::open(root).unwrap()), all, "{name}");
        }
    }
}

/// A segment that is not a shard's first seal may hold published rows: the
/// refusal asks for the manifest and nothing else.
#[test]
fn only_a_first_seal_is_said_to_have_no_manifest() {
    for id in ["seg-00000002", "source-0-1-0", "cmp-000001-0000"] {
        let data = publication_fixture(&format!("lost-{id}"), &["one", "two"]);
        let root = data.root.join("catalog");
        std::fs::create_dir_all(SegmentCatalog::segment_dir(&root, id)).unwrap();
        let refusal = SegmentCatalog::read_manifest(&root).unwrap_err();
        assert!(refusal.contains("restore the manifest"), "{refusal}");
        assert!(!advises_moving(&refusal, &root), "{refusal}");
    }
}

/// A private stage was never published and a file is no segment: neither
/// tells of a lost manifest.
#[test]
fn a_private_stage_is_no_sign_of_a_lost_manifest() {
    let data = publication_fixture("lost-none", &["one", "two"]);
    let root = data.root.join("catalog");
    std::fs::create_dir_all(root.join("segments").join(private_stage("s0", 1))).unwrap();
    std::fs::write(root.join("segments").join("s0"), b"").unwrap();
    assert_eq!(SegmentCatalog::read_manifest(&root).unwrap(), None);
}

/// Two processes can begin one catalog at once. The slower one does not
/// replace what the other has published by then.
#[test]
fn an_empty_manifest_replaces_no_other() {
    let data = publication_fixture("begin-late", &["one", "two"]);
    let (root, _, manifest) = catalog_with_segments(&data, 1);
    let published = std::fs::read(&manifest).unwrap();
    place_empty_manifest(&root).unwrap();
    assert_eq!(std::fs::read(&manifest).unwrap(), published);
    let there = std::fs::read_dir(&root).unwrap().count();
    assert_eq!(there, 2, "the manifest and the segments");
}

/// A reader found no manifest, and another process published one with its
/// first segment before the reader looked for segments.
#[test]
fn a_manifest_published_behind_a_reader_is_not_a_lost_one() {
    let data = publication_fixture("begin-behind", &["one", "two"]);
    let (root, catalog, _) = catalog_with_segments(&data, 1);
    let found = missing_manifest(&root).unwrap().unwrap();
    assert_eq!(&found, catalog.snapshot().manifest());
}

/// A write that only began the catalog published nothing: a handle from
/// before it goes on.
#[test]
fn a_catalog_begun_by_another_is_the_same_generation() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("begun-{name}"), &["one", "two"]);
        let root = data.root.join("catalog");
        let before = SegmentCatalog::open(&root).unwrap();
        begin_catalog(&root).unwrap();
        before.check_current_generation().unwrap();
        let written = write(&before, source(&data, "s0", 0)).unwrap();
        assert_eq!(ids(&written), [0, 1], "{name}");
    }
}

/// A manifest copy that is there and cannot be read may name the directory.
#[test]
fn a_manifest_copy_that_cannot_be_opened_keeps_the_directory() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("copy-io-{name}"), &["one", "two"]);
        let (root, catalog, _) = catalog_with_segments(&data, 1);
        let left = leave(&root, "s1");
        std::fs::create_dir(crate::compaction::manifest_backup_path(&root)).unwrap();
        let refusal = write(&catalog, source(&data, "s1", 2)).unwrap_err();
        assert!(refusal.contains("pre-compact: "), "{refusal}");
        untouched(&left);
    }
}

/// A compaction lets go of its outputs before it publishes them. Their
/// names are its own: no other write takes one, and it takes no other.
#[test]
fn a_compactions_names_and_a_writes_names_never_meet() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("names-{name}"), &["one", "two"]);
        let (root, catalog, _) = catalog_with_segments(&data, 1);
        let output = source_generation(&data, "cmp-000001-0000", 2, 2);
        stage_segments(&root, vec![output]).unwrap();
        let staged = SegmentCatalog::segment_dir(&root, "cmp-000001-0000");
        assert!(StageClaim::take(&staged).unwrap().is_some(), "let go");
        let refusal = write(&catalog, source(&data, "cmp-000001-0000", 2)).unwrap_err();
        assert!(
            refusal.contains("has the name of a compaction's output"),
            "{refusal}"
        );
        assert!(staged.join(SEGMENT_META_FILE).exists(), "{name}");

        let refusal = stage_segments(&root, vec![source(&data, "seg-00000002", 2)]).unwrap_err();
        assert!(refusal.contains("\"seg-00000002\""), "{refusal}");
        assert!(!SegmentCatalog::segment_dir(&root, "seg-00000002").exists());
    }
}
