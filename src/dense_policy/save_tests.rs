//! The temporary file of a policy save: a name of the save's own, and
//! never one already on disk.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Barrier;

use super::tests::{document, point};
use super::{unique_sibling, DenseExecutionPolicy};

fn scratch(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("dense-policy-{test}-{}", std::process::id()));
    // A run this process id had before may have left files here.
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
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

    let taken = unique_sibling(&path);
    std::fs::write(&taken, b"keep-leftover").unwrap();
    let next = policy(41);
    assert!(next.save_through(&path, &taken).is_err());
    assert_eq!(std::fs::read(&taken).unwrap(), b"keep-leftover");
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), saved.fingerprint());
    let leftover = taken.file_name().unwrap().to_str().unwrap();
    assert_eq!(names_in(&dir), [leftover, "policy.binpb"]);

    // Only the taken name refused it: through a free one the same save lands.
    next.save_through(&path, &unique_sibling(&path)).unwrap();
    let on_disk = DenseExecutionPolicy::load(&path).unwrap();
    assert_eq!(on_disk.fingerprint(), next.fingerprint());
    assert_eq!(names_in(&dir), [leftover, "policy.binpb"]);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Saves that overlap must not share a temporary file, and the rename into
/// place must stay inside one directory.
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
                        .map(|_| unique_sibling(&path))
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
    for name in &drawn {
        assert_eq!(name.parent(), path.parent());
        let file = name.file_name().unwrap().to_str().unwrap();
        assert!(file.starts_with(".policy.binpb.tmp."), "{file}");
    }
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
