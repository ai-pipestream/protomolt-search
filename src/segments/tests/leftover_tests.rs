//! What a write that died leaves where the next write of the same segment
//! goes: cleared when nothing refers to it, kept and named otherwise.

use super::super::write_steps::{watched, Step};
use super::*;

/// A catalog with one published segment, `s0`, over two rows.
fn catalog_with_one_segment(data: &Fixture) -> (PathBuf, SegmentCatalog) {
    let root = data.root.join("catalog");
    let catalog = SegmentCatalog::open(&root).unwrap();
    catalog.append(source(data, "s0", 0)).unwrap();
    (root, catalog)
}

/// Leave the directory `name` under `segments/`, holding one file.
pub(super) fn leave(root: &Path, name: &str) -> PathBuf {
    let left = root.join("segments").join(name);
    std::fs::create_dir(&left).unwrap();
    std::fs::write(left.join("documents.bm25"), b"cut short").unwrap();
    left
}

pub(super) fn untouched(left: &Path) {
    let bytes = std::fs::read(left.join("documents.bm25")).unwrap();
    assert_eq!(bytes, b"cut short", "{}", left.display());
}

pub(super) type Write =
    fn(&SegmentCatalog, SegmentSource<'_>) -> Result<Arc<OpenedSegmentSet>, String>;

/// The two writes that publish a segment under an id they will use again
/// after a restart: a sealed tail, and an update of sealed rows.
pub(super) const WRITES: [(&str, Write); 2] = [
    ("append", |catalog, source| catalog.append(source)),
    ("update", |catalog, source| {
        let epoch = catalog.snapshot().epoch();
        catalog.commit_rows(epoch, &[], vec![source])
    }),
];

#[test]
fn a_write_clears_what_a_dead_write_of_its_segment_left() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("leftover-{name}"), &["one", "two"]);
        let (root, catalog) = catalog_with_one_segment(&data);
        // One write of `s1` died after its rename, one before it in a process with
        // this id, as each restart of a container has, and one in another.
        let left = [
            leave(&root, "s1"),
            leave(&root, &private_stage("s1", 1)),
            leave(&root, ".tmp-s1-4294967295-1"),
        ];
        // Not of `s1`: other segments, and other segments' stages.
        let others = [
            "s10",
            "s1-7",
            ".tmp-s10-1-1",
            ".tmp-s1-7-1-1",
            ".tmp-s1-x-1",
            ".tmp-s1-1",
        ]
        .map(|other| leave(&root, other));

        let published = write(&catalog, source(&data, "s1", 2)).unwrap();
        assert_eq!(ids(&published), [0, 1, 2, 3], "{name}");
        assert_eq!(
            ids(&OpenedSegmentSet::open(root.clone()).unwrap()),
            [0, 1, 2, 3]
        );
        assert!(
            left[0].join(SEGMENT_META_FILE).exists(),
            "{name}: staged anew"
        );
        assert!(!left[1].exists() && !left[2].exists(), "{name}");
        others.iter().for_each(|other| untouched(other));
    }
}

#[test]
fn a_directory_another_write_is_staging_refuses_and_stays() {
    for (name, write) in WRITES {
        for staged in ["s1", ".tmp-s1-4294967295-1"] {
            let data =
                publication_fixture(&format!("held-{name}-{}", staged.len()), &["one", "two"]);
            let (root, catalog) = catalog_with_one_segment(&data);
            let left = leave(&root, staged);
            let running = StageClaim::take(&left).unwrap().unwrap();
            let refusal = write(&catalog, source(&data, "s1", 2)).unwrap_err();
            assert!(refusal.contains("another write is staging it"), "{refusal}");
            assert!(refusal.contains(&left.display().to_string()), "{refusal}");
            untouched(&left);
            assert_eq!(catalog.snapshot().epoch(), 1);
            // The write ends, here or with its process.
            drop(running);
            assert_eq!(write(&catalog, source(&data, "s1", 2)).unwrap().epoch(), 2);
        }
    }
}

#[test]
fn a_directory_the_kept_manifest_copy_names_refuses_and_stays() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("copy-{name}"), &["one", "two"]);
        let (root, catalog) = catalog_with_one_segment(&data);
        let left = leave(&root, "s1");
        let copy = crate::compaction::manifest_backup_path(&root);
        let mut manifest = catalog.snapshot().manifest().clone();
        manifest.segments[0].segment_id = "s1".into();
        write_manifest_file(&copy, &manifest).unwrap();
        let refusal = write(&catalog, source(&data, "s1", 2)).unwrap_err();
        assert!(refusal.contains("pre-compact names it"), "{refusal}");
        untouched(&left);
        // One that cannot be read may name it.
        std::fs::write(&copy, b"broken").unwrap();
        let refusal = write(&catalog, source(&data, "s1", 2)).unwrap_err();
        assert!(refusal.contains("pre-compact: "), "{refusal}");
        untouched(&left);
        // The copy a cutover keeps names earlier segments.
        write_manifest_file(&copy, catalog.snapshot().manifest()).unwrap();
        assert_eq!(write(&catalog, source(&data, "s1", 2)).unwrap().epoch(), 2);
    }
}

#[test]
fn a_file_or_a_link_in_a_segments_place_refuses_and_stays() {
    let data = publication_fixture("not-a-directory", &["one", "two"]);
    let (root, catalog) = catalog_with_one_segment(&data);
    let place = SegmentCatalog::segment_dir(&root, "s1");
    std::fs::write(&place, b"a file").unwrap();
    let refusal = catalog.append(source(&data, "s1", 2)).unwrap_err();
    assert!(refusal.contains("is not a directory"), "{refusal}");
    assert_eq!(std::fs::read(&place).unwrap(), b"a file");
    std::fs::remove_file(&place).unwrap();

    let elsewhere = data.root.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    std::fs::write(elsewhere.join("documents.bm25"), b"cut short").unwrap();
    std::os::unix::fs::symlink(&elsewhere, &place).unwrap();
    let refusal = catalog.append(source(&data, "s1", 2)).unwrap_err();
    assert!(refusal.contains("is not a directory"), "{refusal}");
    untouched(&place);
}

/// A manifest another handle published names the directory: the handle that
/// is behind is refused before it clears anything.
#[test]
fn a_catalog_behind_the_manifest_on_disk_clears_nothing() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("behind-{name}"), &["one", "two"]);
        let (root, behind) = catalog_with_one_segment(&data);
        let ahead = SegmentCatalog::open(&root).unwrap();
        ahead.append(source(&data, "s1", 2)).unwrap();
        let refusal = write(&behind, source(&data, "s1", 2)).unwrap_err();
        assert!(refusal.contains("catalog generation changed"), "{refusal}");
        assert_eq!(ids(&OpenedSegmentSet::open(root).unwrap()), [0, 1, 2, 3]);
    }
}

#[test]
fn a_write_holds_its_directory_until_the_manifest_names_it() {
    for (name, write) in WRITES {
        let data = publication_fixture(&format!("claimed-{name}"), &["one", "two"]);
        let (root, catalog) = catalog_with_one_segment(&data);
        let private = root.join("segments").join(private_stage("s1", 1));
        let place = SegmentCatalog::segment_dir(&root, "s1");
        let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let (steps, at) = (seen.clone(), place.clone());
        let written = watched(
            move |step| {
                let staged = if private.exists() { &private } else { &at };
                let held = StageClaim::take(staged).unwrap().is_none();
                steps.borrow_mut().push((step, held));
            },
            || write(&catalog, source(&data, "s1", 2)),
        );
        written.unwrap();
        assert_eq!(*seen.borrow(), Step::ALL.map(|step| (step, true)), "{name}");
        assert!(
            StageClaim::take(&place).unwrap().is_some(),
            "{name}: let go"
        );
    }
}

/// A compaction of sealed segments holds its outputs the same way.
#[test]
fn a_compaction_holds_its_output_until_the_manifest_names_it() {
    let data = publication_fixture("claimed-compaction", &["one", "two"]);
    let (root, catalog) = catalog_with_one_segment(&data);
    let place = SegmentCatalog::segment_dir(&root, "s1");
    let seen = std::rc::Rc::new(std::cell::Cell::new(None));
    let (held, at) = (seen.clone(), place.clone());
    let output = source_generation(&data, "s1", 0, 2);
    let replaced = watched(
        move |step| {
            if step == Step::ManifestWritten {
                held.set(Some(StageClaim::take(&at).unwrap().is_none()));
            }
        },
        || catalog.replace_for_compaction(&["s0".into()], output),
    );
    assert_eq!(ids(&replaced.unwrap()), [0, 1]);
    assert_eq!(seen.get(), Some(true));
    assert!(StageClaim::take(&place).unwrap().is_some());
}

/// Whoever asks, a directory the manifest on disk names is not cleared.
#[test]
fn a_published_segment_is_never_cleared() {
    let data = publication_fixture("published-kept", &["one", "two"]);
    let (root, _) = catalog_with_one_segment(&data);
    let refusal = clear_leftovers(&root, "s0").unwrap_err();
    assert!(refusal.contains("segments.json names it"), "{refusal}");
    assert_eq!(ids(&OpenedSegmentSet::open(root).unwrap()), [0, 1]);
}

/// Between the open and the lock, another write can clear the directory and
/// make its own at the same path: the lock is then on neither's stage.
#[test]
fn a_directory_replaced_before_it_was_locked_is_not_claimed() {
    let data = publication_fixture("claim-replaced", &["one", "two"]);
    let (root, _) = catalog_with_one_segment(&data);
    let left = leave(&root, "s1");
    let opened = std::fs::File::open(&left);
    std::fs::remove_dir_all(&left).unwrap();
    std::fs::create_dir(&left).unwrap();
    assert!(StageClaim::of(opened, &left).unwrap().is_none());
    assert!(StageClaim::take(&left).unwrap().is_some());
}

/// A child process forked while the directory was claimed has the same open
/// file until it starts its program. The claim ends all the same.
#[cfg(target_os = "linux")]
#[test]
fn a_claim_ends_although_a_copy_of_its_descriptor_stays_open() {
    use std::os::fd::{BorrowedFd, RawFd};
    let data = publication_fixture("claim-inherited", &["one", "two"]);
    let (root, _) = catalog_with_one_segment(&data);
    let left = leave(&root, "s1").canonicalize().unwrap();
    let claim = StageClaim::take(&left).unwrap().unwrap();
    let ours = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|link| std::fs::read_link(link).is_ok_and(|at| at == left))
        .unwrap();
    let number: RawFd = ours.file_name().unwrap().to_str().unwrap().parse().unwrap();
    // SAFETY: `claim` holds this descriptor open across the borrow.
    let inherited = unsafe { BorrowedFd::borrow_raw(number) }
        .try_clone_to_owned()
        .unwrap();
    drop(claim);
    assert!(StageClaim::take(&left).unwrap().is_some());
    drop(inherited);
}
