//! Tests of the git side of the merge-base rule, each in a throwaway
//! repository under the system temporary directory.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::merge_base::{
    changed_rust_files, compare_with_base, git_command, moved_docs, named_revision,
};

const DOC: &str = "/// Compute both raw legs for a hybrid query.\n";
const OWNER: &str = "fn compute_legs() {}\n\nfn tail() -> usize {\n    7\n}\n";

pub(crate) struct Repo {
    pub(crate) dir: PathBuf,
}

impl Repo {
    /// A repository on `main` whose first commit holds `src/legs.rs` with a
    /// documented item, `src/other.rs` and `tests/outside.rs`.
    pub(crate) fn new(name: &str) -> Self {
        let repo = Self::empty(name);
        repo.git(&["-c", "init.defaultBranch=main", "init", "-q"]);
        repo.write("src/legs.rs", &format!("{DOC}{OWNER}"));
        repo.write("src/other.rs", "fn other() {}\n");
        repo.write("tests/outside.rs", "fn outside() {}\n");
        repo.commit("first");
        repo
    }

    pub(crate) fn empty(name: &str) -> Self {
        let unique = format!("code-hygiene-{}-{name}", std::process::id());
        let dir = std::env::temp_dir().join(unique);
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create the test directory");
        Self { dir }
    }

    pub(crate) fn git(&self, args: &[&str]) -> String {
        let identity = [
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
        ];
        let run = git_command(&self.dir)
            .args(identity)
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .output()
            .expect("run git");
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(run.status.success(), "git {args:?} failed: {stderr}");
        String::from_utf8_lossy(&run.stdout).trim().to_string()
    }

    pub(crate) fn write(&self, rel: &str, text: &str) {
        let path = self.dir.join(rel);
        fs::create_dir_all(path.parent().expect("a file path")).expect("create the parent");
        fs::write(path, text).expect("write the file");
    }

    /// Commit everything and return the new commit.
    pub(crate) fn commit(&self, message: &str) -> String {
        self.git(&["add", "-A"]);
        self.git(&["commit", "-q", "-m", message]);
        self.git(&["rev-parse", "HEAD"])
    }

    fn splice(&self) {
        let spliced = format!("{DOC}const SPLICED: usize = 1;\n\n{OWNER}");
        self.write("src/legs.rs", &spliced);
    }
}

impl Drop for Repo {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn changed_paths(dir: &Path, given: Option<&str>) -> (String, Vec<String>) {
    let comparison = compare_with_base(dir, given, true)
        .expect("a base")
        .expect("a checkout");
    let paths = comparison.files.iter().map(|file| file.path.clone());
    (comparison.base.clone(), paths.collect())
}

#[test]
fn a_branch_is_compared_with_its_fork_from_main_down_to_the_working_tree() {
    let repo = Repo::new("fork");
    let fork = repo.git(&["rev-parse", "HEAD"]);
    repo.write("src/other.rs", "fn other() {}\nfn more() {}\n");
    repo.commit("main moves on");
    repo.git(&["checkout", "-q", "-b", "topic", &fork]);
    repo.write("tests/outside.rs", "fn outside() {}\nfn more() {}\n");
    repo.write("src/new.rs", "fn new() {}\n");
    repo.write("src/notes.txt", "notes\n");
    repo.commit("outside the roots, a new file and no Rust");
    assert_eq!(changed_paths(&repo.dir, None), (fork.clone(), vec![]));

    repo.splice();
    let comparison = compare_with_base(&repo.dir, None, false).unwrap().unwrap();
    assert_eq!(comparison.files.len(), 1, "an uncommitted edit is compared");
    assert_eq!(comparison.files[0].base_src, format!("{DOC}{OWNER}"));
    let found = moved_docs(&repo.dir, &comparison);
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].starts_with("src/legs.rs:4: `compute_legs` had"));

    repo.commit("splice");
    assert_eq!(
        changed_paths(&repo.dir, None),
        (fork, vec!["src/legs.rs".to_string()])
    );
}

#[test]
fn on_main_the_base_is_the_first_parent_or_the_named_revision() {
    let repo = Repo::new("main");
    let first = repo.git(&["rev-parse", "HEAD"]);
    repo.write("src/other.rs", "fn other() {}\nfn more() {}\n");
    let second = repo.commit("second");
    repo.splice();
    repo.commit("third");
    let legs = vec!["src/legs.rs".to_string()];
    assert_eq!(changed_paths(&repo.dir, None), (second, legs));

    let (base, mut paths) = changed_paths(&repo.dir, Some(&first));
    paths.sort();
    assert_eq!(base, first);
    assert_eq!(paths, ["src/legs.rs", "src/other.rs"]);

    for not_a_commit in ["no-such-revision", "HEAD^{tree}"] {
        let named = compare_with_base(&repo.dir, Some(not_a_commit), false);
        let wanted = format!("CODE_HYGIENE_BASE={not_a_commit} is not a commit");
        assert!(named.is_err_and(|why| why.contains(&wanted)));
    }

    assert_eq!(named_revision("main"), Some("main"));
    assert_eq!(named_revision("0a0"), Some("0a0"));
    assert_eq!(named_revision(""), None);
    assert_eq!(named_revision(&"0".repeat(40)), None);
}

#[test]
fn a_renamed_file_is_compared_with_its_old_path() {
    let repo = Repo::new("rename");
    repo.git(&["config", "diff.renames", "false"]);
    repo.git(&["checkout", "-q", "-b", "topic"]);
    repo.git(&["mv", "src/legs.rs", "src/hybrid.rs"]);
    let spliced = format!("{DOC}const SPLICED: usize = 1;\n\n{OWNER}");
    repo.write("src/hybrid.rs", &spliced);
    repo.commit("rename and splice");
    let comparison = compare_with_base(&repo.dir, None, false).unwrap().unwrap();
    let found = moved_docs(&repo.dir, &comparison);
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].starts_with("src/hybrid.rs:4: `compute_legs` had"));
}

#[test]
fn a_package_below_the_top_of_its_checkout_is_compared_by_its_own_paths() {
    let repo = Repo::new("nested");
    let doc = "/// Walk the legs of the package.\n";
    repo.write("pkg/src/legs.rs", &format!("{doc}{OWNER}"));
    repo.commit("a package in a subdirectory");
    repo.git(&["checkout", "-q", "-b", "topic"]);
    let spliced = format!("{doc}const SPLICED: usize = 1;\n{OWNER}");
    repo.write("pkg/src/legs.rs", &spliced);
    repo.splice();
    repo.commit("splice both");
    let package = repo.dir.join("pkg");
    let comparison = compare_with_base(&package, None, false).unwrap().unwrap();
    let found = moved_docs(&package, &comparison);
    assert_eq!(found.len(), 1, "{found:#?}");
    assert!(found[0].starts_with("src/legs.rs:3: `compute_legs` had"));
}

#[test]
fn a_checkout_without_the_history_fails_instead_of_passing() {
    let lone = Repo::new("lone");
    let no_parent = compare_with_base(&lone.dir, None, false);
    assert!(no_parent.is_err_and(|why| why.contains("its parent is not in this clone")));

    let origin = Repo::new("origin");
    origin.git(&["checkout", "-q", "-b", "topic"]);
    origin.splice();
    origin.commit("splice");
    origin.git(&["checkout", "-q", "main"]);
    origin.write("src/other.rs", "fn other() {}\nfn more() {}\n");
    origin.commit("main moves on");

    let shallow = Repo::empty("shallow");
    let url = format!("file://{}", origin.dir.display());
    shallow.git(&[
        "clone", "-q", "--depth", "1", "--branch", "topic", &url, ".",
    ]);
    let no_main = compare_with_base(&shallow.dir, None, false);
    assert!(no_main.is_err_and(|why| why.contains("neither origin/main nor main")));

    shallow.git(&[
        "fetch",
        "-q",
        "--depth",
        "1",
        "origin",
        "main:refs/remotes/origin/main",
    ]);
    let no_fork = compare_with_base(&shallow.dir, None, false);
    assert!(no_fork.is_err_and(|why| why.contains("share no commit")));

    shallow.git(&[
        "fetch",
        "-q",
        "--unshallow",
        "origin",
        "main:refs/remotes/origin/main",
    ]);
    let (fork, paths) = changed_paths(&shallow.dir, None);
    assert_eq!(paths, ["src/legs.rs"]);

    // A local `main` left behind does not replace the remote branch.
    shallow.git(&["checkout", "-q", "-b", "next", "origin/main"]);
    shallow.write("src/other.rs", "fn other() {}\nfn next() {}\n");
    shallow.commit("next");
    shallow.git(&["branch", "main", &fork]);
    let (base, _) = changed_paths(&shallow.dir, None);
    assert_eq!(base, shallow.git(&["rev-parse", "origin/main"]));
}

#[test]
fn outside_a_checkout_there_is_nothing_to_compare_unless_it_is_required() {
    let plain = Repo::empty("plain");
    assert!(matches!(
        compare_with_base(&plain.dir, None, false),
        Ok(None)
    ));
    let required = compare_with_base(&plain.dir, None, true);
    assert!(required.is_err_and(|why| why.contains("not a usable git checkout")));

    let bare = Repo::empty("bare");
    bare.git(&["init", "-q", "--bare"]);
    assert!(matches!(
        compare_with_base(&bare.dir, None, false),
        Ok(None)
    ));
    assert!(compare_with_base(&bare.dir, None, true).is_err());

    plain.write(".git", "gitdir: /nonexistent\n");
    let broken = compare_with_base(&plain.dir, None, false);
    assert!(broken.is_err_and(|why| why.contains("not a usable git checkout")));
}

/// Under `git rebase -x` and in the hooks of a linked worktree git names the
/// developer's repository, work tree, index and object store in four
/// variables. Two of the tests above run again with all four set, and the
/// repository they name must come out as it went in.
#[test]
fn the_git_variables_of_the_caller_are_neither_read_nor_written() {
    let caller = Repo::new("caller");
    caller.write("src/caller.rs", "fn caller() {}\n");
    caller.commit("second");
    let state = || {
        [
            caller.git(&["rev-list", "--count", "--all"]),
            caller.git(&["config", "core.bare"]),
            caller.git(&["status", "--porcelain"]),
            caller.git(&["ls-files", "--stage"]),
            caller.git(&["count-objects"]),
        ]
    };
    let before = state();
    let rerun = [
        "merge_base_tests::a_branch_is_compared_with_its_fork_from_main_down_to_the_working_tree",
        "merge_base_tests::outside_a_checkout_there_is_nothing_to_compare_unless_it_is_required",
    ];
    let git_dir = caller.dir.join(".git");
    let run = Command::new(std::env::current_exe().expect("the path of this test binary"))
        .args(rerun)
        .arg("--exact")
        .env("GIT_DIR", &git_dir)
        .env("GIT_WORK_TREE", &caller.dir)
        .env("GIT_INDEX_FILE", git_dir.join("index"))
        .env("GIT_OBJECT_DIRECTORY", git_dir.join("objects"))
        .output()
        .expect("run this test binary again");
    let stdout = String::from_utf8_lossy(&run.stdout);
    assert_eq!(state(), before, "the tests changed the caller's repository");
    assert!(
        run.status.success() && stdout.contains("2 passed"),
        "{stdout}"
    );
}

#[test]
fn only_modified_and_renamed_rust_files_are_listed() {
    let listing = "M\0src/a.rs\0A\0src/new.rs\0D\0src/gone.rs\0R087\0src/old.rs\0src/now.rs\0\
                   M\0src/notes.txt\0T\0src/link.rs\0";
    let pair = |old: &str, new: &str| (old.to_string(), new.to_string());
    assert_eq!(
        changed_rust_files(listing),
        [
            pair("src/a.rs", "src/a.rs"),
            pair("src/old.rs", "src/now.rs"),
            pair("src/link.rs", "src/link.rs"),
        ]
    );
    assert!(changed_rust_files("").is_empty());
}
