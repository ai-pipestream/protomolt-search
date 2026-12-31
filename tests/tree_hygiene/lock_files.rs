//! The lock files of the tree hold one revision of a git repository. A new pin in a
//! manifest reaches a lock file that takes it through a path only when somebody
//! regenerates that one, and a build without `--locked` hides that it was forgotten.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::{collect, relative, ROOTS};

/// A lock file by its path, and its text.
type LockFile = (String, String);

fn is_lock_file(path: &Path) -> bool {
    path.file_name().is_some_and(|name| name == "Cargo.lock")
}

fn lock_files() -> Vec<LockFile> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut paths = vec![root.join("Cargo.lock")];
    for dir in ROOTS {
        collect(&root.join(dir), is_lock_file, &mut paths);
    }
    let read = |path: &PathBuf| std::fs::read_to_string(path).unwrap();
    let files = paths.iter().map(|path| (relative(&root, path), read(path)));
    files.collect()
}

/// The repositories that are locked at more than one revision, each with the lock files of
/// every revision. A repository is named as the lock file names it.
fn at_odds(files: &[LockFile]) -> Vec<String> {
    let mut locked: BTreeMap<&str, BTreeMap<&str, Vec<&str>>> = BTreeMap::new();
    for (path, text) in files {
        for line in text.lines() {
            let source = line.strip_prefix("source = \"git+");
            let source = source.and_then(|it| it.strip_suffix('"'));
            let Some((from, revision)) = source.and_then(|it| it.split_once('#')) else {
                continue;
            };
            let repository = from.split_once('?').map_or(from, |(url, _)| url);
            let holders = locked.entry(repository).or_default();
            let holders = holders.entry(revision).or_default();
            if holders.last() != Some(&path.as_str()) {
                holders.push(path);
            }
        }
    }
    let at_odds = locked.iter().filter(|(_, revisions)| revisions.len() > 1);
    let told = at_odds.map(|(repository, revisions)| format!("{repository}: {revisions:?}"));
    told.collect()
}

#[test]
fn every_lock_file_holds_the_same_revision_of_a_repository() {
    let files = lock_files();
    assert!(files.len() > 1, "only the lock file of the package is here");
    let at_odds = at_odds(&files);
    assert!(
        at_odds.is_empty(),
        "lock files hold different revisions of a repository; regenerate the old ones with \
         `cargo metadata --manifest-path <directory>/Cargo.toml`:\n  {}",
        at_odds.join("\n  ")
    );
}

#[test]
fn a_forgotten_lock_file_is_named() {
    let lock = |path: &str, pinned: &str, followed: &str| {
        let text = format!(
            "name = \"a\"\nsource = \"git+https://host/a.git?rev={pinned}#{pinned}\"\n\
             name = \"b\"\nsource = \"git+https://host/b.git?branch=main#{followed}\"\n\
             name = \"c\"\nsource = \"registry+https://host/index\"\n"
        );
        (path.to_string(), text)
    };
    let new = lock("Cargo.lock", "22", "7");
    assert_eq!(
        at_odds(&[new.clone(), lock("x/Cargo.lock", "22", "7")]),
        [""; 0]
    );
    let named = at_odds(&[new, lock("x/Cargo.lock", "11", "7")]);
    assert_eq!(
        named,
        [r#"https://host/a.git: {"11": ["x/Cargo.lock"], "22": ["Cargo.lock"]}"#]
    );
}
