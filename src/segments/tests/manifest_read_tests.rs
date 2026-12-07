//! Reading a catalog's set manifest: only a missing one reads as none.

use super::*;

fn temp_root(label: &str) -> PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!(
        "segment-manifest-read-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// Every way to read the manifest refuses, naming it and saying `what`.
fn assert_every_read_refuses(root: &Path, what: &str) {
    let path = SegmentCatalog::manifest_path(root).display().to_string();
    for refusal in [
        SegmentCatalog::read_manifest(root).map(|_| ()).unwrap_err(),
        OpenedSegmentSet::open(root).map(|_| ()).unwrap_err(),
        SegmentCatalog::open(root).map(|_| ()).unwrap_err(),
    ] {
        assert!(
            refusal.contains(&path) && refusal.contains(what),
            "{refusal}"
        );
    }
}

/// A missing manifest is a catalog that has published nothing. One that is
/// there but cannot be read refuses every read, where a check for existence
/// would have answered "absent": a link to itself fails every read with
/// something other than "not found", and a link to a missing target fails
/// with "not found" though the path holds the link.
#[cfg(unix)]
#[test]
fn only_a_missing_manifest_reads_as_none() {
    let root = temp_root("unreadable");
    assert!(SegmentCatalog::read_manifest(&root).unwrap().is_none());
    assert_eq!(OpenedSegmentSet::open(&root).unwrap().len(), 0);
    let path = SegmentCatalog::manifest_path(&root);
    std::os::unix::fs::symlink(&path, &path).unwrap();
    assert!(!path.exists());
    assert_every_read_refuses(&root, "read segment set");
    std::fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink(root.join("missing.json"), &path).unwrap();
    assert!(!path.exists());
    assert_every_read_refuses(&root, "a link to a missing target");
    std::fs::remove_dir_all(&root).unwrap();
}

/// A catalog root that is a link to a directory that is not there is a
/// catalog that is there all the same: every read refuses, naming the root.
#[cfg(unix)]
#[test]
fn a_root_linked_to_a_missing_directory_refuses_every_read() {
    let parent = temp_root("root-link");
    let root = parent.join("catalog");
    std::os::unix::fs::symlink(parent.join("missing"), &root).unwrap();
    let reads = [
        SegmentCatalog::read_manifest(&root)
            .map(|_| ())
            .unwrap_err(),
        OpenedSegmentSet::open(&root).map(|_| ()).unwrap_err(),
    ];
    for refusal in reads {
        assert!(refusal.contains(&root.display().to_string()), "{refusal}");
        assert!(refusal.contains("a link to a missing target"), "{refusal}");
    }
    // The catalog open makes its root before it reads, so it refuses at the
    // mkdir, naming the root as well.
    let refusal = SegmentCatalog::open(&root).map(|_| ()).unwrap_err();
    assert!(refusal.contains(&root.display().to_string()), "{refusal}");
    std::fs::remove_dir_all(&parent).unwrap();
}

/// A catalog root that is a link to a directory that is there is the
/// catalog in that directory: with no manifest in it, nothing is published.
#[cfg(unix)]
#[test]
fn a_root_linked_to_a_directory_that_is_there_reads_its_catalog() {
    let parent = temp_root("root-link-there");
    let root = parent.join("catalog");
    std::fs::create_dir_all(parent.join("volume")).unwrap();
    std::os::unix::fs::symlink(parent.join("volume"), &root).unwrap();
    assert!(SegmentCatalog::read_manifest(&root).unwrap().is_none());
    assert_eq!(OpenedSegmentSet::open(&root).unwrap().len(), 0);
    SegmentCatalog::open(&root).unwrap();
    std::fs::remove_dir_all(&parent).unwrap();
}

/// A manifest that does not parse refuses every read too, naming it.
#[test]
fn a_manifest_that_does_not_parse_refuses_every_read() {
    let root = temp_root("torn");
    std::fs::write(SegmentCatalog::manifest_path(&root), b"{ torn").unwrap();
    assert_every_read_refuses(&root, "parse segment set");
    std::fs::remove_dir_all(&root).unwrap();
}
