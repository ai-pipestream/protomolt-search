//! The temporary file of a policy save: a name of the save's own, never one
//! already on disk, and renamed over the destination.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Barrier;

use super::tests::{document, point};
use super::{unique_sibling, DenseExecutionPolicy};

/// A new directory for `test`. This process's id and the time of the call
/// keep it apart from every other run's, finished or not.
pub(super) fn scratch(test: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("dense-policy-{test}-{}-{nanos}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    std::fs::create_dir(&dir).unwrap();
    dir
}

fn policy(candidates: u32) -> DenseExecutionPolicy {
    DenseExecutionPolicy::from_document(document(vec![point(10, candidates, 990_000)])).unwrap()
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn a_save_refuses_a_temporary_name_already_on_disk_and_touches_nothing() {
    let dir = scratch("save-taken");
    let path = dir.join("policy.binpb");
    let saved = policy(40);
    saved.save(&path).unwrap();

    let taken = unique_sibling(&path).unwrap();
    std::fs::write(&taken, b"keep-leftover").unwrap();
    let next = policy(41);
    assert!(next.save_through(&path, &taken).is_err());
    assert_eq!(std::fs::read(&taken).unwrap(), b"keep-leftover");
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), saved.fingerprint());
    let leftover = taken.file_name().unwrap().to_str().unwrap();
    assert_eq!(names_in(&dir), [leftover, "policy.binpb"]);

    // Only the taken name refused it: through a free one the same save lands.
    next.save_through(&path, &unique_sibling(&path).unwrap())
        .unwrap();
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), next.fingerprint());
    assert_eq!(names_in(&dir), [leftover, "policy.binpb"]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Saves that overlap must not share a temporary file, in one process or in
/// two, and the rename into place must stay inside one directory.
#[test]
fn every_temporary_name_is_drawn_once_and_sits_beside_its_destination() {
    const THREADS: usize = 8;
    const DRAWS: usize = 64;
    let path = Path::new("policies").join("policy.binpb");
    let drawn: Vec<PathBuf> = std::thread::scope(|scope| {
        let draws: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    (0..DRAWS)
                        .map(|_| unique_sibling(&path).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        draws
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect()
    });
    assert_eq!(drawn.len(), THREADS * DRAWS);
    assert_eq!(drawn.iter().collect::<HashSet<_>>().len(), drawn.len());
    let own = format!(".policy.binpb.tmp.{}.", std::process::id());
    for name in &drawn {
        assert_eq!(name.parent(), path.parent());
        let file = name.file_name().unwrap().to_str().unwrap();
        assert!(file.starts_with(&own), "{file}");
    }
}

/// The name the next `unique_sibling(path)` in this process returns, as long
/// as nothing else draws before it.
fn next_sibling(path: &Path) -> PathBuf {
    let drawn = unique_sibling(path).unwrap();
    let name = drawn.file_name().unwrap().to_str().unwrap();
    let (stem, seq) = name.rsplit_once('.').unwrap();
    drawn.with_file_name(format!("{stem}.{}", seq.parse::<u64>().unwrap() + 1))
}

/// `save` draws its temporary name itself and refuses when that name is
/// taken. Which name it draws is known only where nothing else saves, so the
/// check runs in a process of its own.
#[test]
fn a_save_refuses_when_the_name_it_draws_is_taken() {
    if crate::test_support::reexecuted_alone(
        "PSEARCH_TEST_ISOLATED_POLICY_SAVE",
        "dense_policy::save_tests::a_save_refuses_when_the_name_it_draws_is_taken",
        "policy save",
    ) {
        return;
    }
    let dir = scratch("save-draws-taken");
    let path = dir.join("policy.binpb");
    let saved = policy(40);
    saved.save(&path).unwrap();

    let taken = next_sibling(&path);
    std::fs::write(&taken, b"keep-leftover").unwrap();
    let next = policy(41);
    assert!(next.save(&path).is_err());
    assert_eq!(std::fs::read(&taken).unwrap(), b"keep-leftover");
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), saved.fingerprint());

    // The name after the taken one is free.
    next.save(&path).unwrap();
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), next.fingerprint());
    let leftover = taken.file_name().unwrap().to_str().unwrap();
    assert_eq!(names_in(&dir), [leftover, "policy.binpb"]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A reader holding the earlier file keeps a whole policy: a save puts a new
/// file in its place and writes nothing into the old one.
#[test]
fn a_save_replaces_the_destination_instead_of_writing_into_it() {
    let dir = scratch("save-replaces");
    let path = dir.join("policy.binpb");
    let earlier = policy(40);
    earlier.save(&path).unwrap();
    let held = dir.join("held.binpb");
    std::fs::hard_link(&path, &held).unwrap();

    let next = policy(41);
    next.save(&path).unwrap();
    let kept = DenseExecutionPolicy::load(&held).unwrap();
    assert_eq!(kept.fingerprint(), earlier.fingerprint());
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), next.fingerprint());
    assert_eq!(names_in(&dir), ["held.binpb", "policy.binpb"]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn overlapping_saves_to_one_path_all_land_and_leave_one_whole_policy() {
    const ROUNDS: usize = 8;
    let dir = scratch("save-overlap");
    let path = dir.join("policy.binpb");
    let policies: Vec<DenseExecutionPolicy> = (0..8).map(|i| policy(40 + i)).collect();
    let start = Barrier::new(policies.len());
    std::thread::scope(|scope| {
        for policy in &policies {
            let (start, path) = (&start, &path);
            scope.spawn(move || {
                start.wait();
                for _ in 0..ROUNDS {
                    policy.save(path).unwrap();
                }
            });
        }
    });
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert!(policies
        .iter()
        .any(|policy| policy.fingerprint() == on_disk.fingerprint()));
    assert_eq!(names_in(&dir), ["policy.binpb"]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A path that names no file has no temporary sibling: the save refuses,
/// naming the path, and writes nothing.
#[test]
fn a_save_to_a_path_that_names_no_file_refuses() {
    let dir = scratch("save-no-file");
    let path = dir.join("..");
    let refusal = policy(64).save(&path).unwrap_err();
    assert!(refusal.contains("the path names no file"), "{refusal}");
    assert!(refusal.contains(&path.display().to_string()), "{refusal}");
    assert!(names_in(&dir).is_empty(), "a refused save writes nothing");
    std::fs::remove_dir(&dir).unwrap();
}
