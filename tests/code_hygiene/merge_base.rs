//! Git side of the merge-base rustdoc rule: the commit to compare with, the
//! source files changed since, and the test that runs `moved_doc.rs` on them.
//!
//! The working tree is compared with the merge base of `HEAD` and the main
//! branch: `origin/main`, or `main` when the clone has no such remote branch,
//! or the revision named by [`BASE_ENV`]. When `HEAD` is an ancestor of that
//! branch (a build of `main`, a branch without a commit of its own) the base
//! is the first parent of `HEAD`, so the last commit is checked. CI names the
//! commit before a push to `main` in [`BASE_ENV`] to check all of the push.
//!
//! Inside a git checkout a base that cannot be found fails the test: a
//! shallow clone must be deepened, not waved through, and a named revision
//! that is not in the clone (the old tip after a force push) is an error.
//! Outside a checkout (a source archive) there is nothing to compare and the
//! test passes with a note, unless `CI` is set. A package unpacked inside
//! some other git repository counts as a checkout of that repository.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::moved_doc::find_moved_docs;
use crate::scan::{read_utf8, ROOTS};

/// Names the revision to compare with instead of the main branch.
pub(crate) const BASE_ENV: &str = "CODE_HYGIENE_BASE";
const MAIN_BRANCHES: [&str; 2] = ["origin/main", "main"];

/// A Rust source file present at the base and in the working tree.
pub(crate) struct Changed {
    /// Path in the working tree, relative to the checkout root.
    pub(crate) path: String,
    pub(crate) base_src: String,
}

pub(crate) struct Comparison {
    pub(crate) base: String,
    pub(crate) files: Vec<Changed>,
}

/// The revision a [`BASE_ENV`] value names. CI leaves the variable empty
/// outside a push, and a push that creates a branch names the all-zero
/// commit: neither names one.
pub(crate) fn named_revision(value: &str) -> Option<&str> {
    Some(value).filter(|rev| !rev.trim_matches('0').is_empty())
}

/// The files under [`ROOTS`] that differ from the base, or `None` when `root`
/// is not in a git checkout and the comparison is not `required`.
pub(crate) fn compare_with_base(
    root: &Path,
    given: Option<&str>,
    required: bool,
) -> Result<Option<Comparison>, String> {
    let Some(base) = find_base(root, given, required)? else {
        return Ok(None);
    };
    let mut diff = vec![
        "diff",
        "--name-status",
        "-z",
        "-M",
        "--relative",
        &base,
        "--",
    ];
    diff.extend(ROOTS);
    let listing = git(root, &diff)?;
    let mut files = Vec::new();
    for (old, path) in changed_rust_files(&listing) {
        let base_src = git(root, &["show", &format!("{base}:./{old}")])?;
        files.push(Changed { path, base_src });
    }
    Ok(Some(Comparison { base, files }))
}

/// The commit to compare with, or `None` when `root` is not in a git
/// checkout and the comparison is not `required`.
pub(crate) fn find_base(
    root: &Path,
    given: Option<&str>,
    required: bool,
) -> Result<Option<String>, String> {
    let inside = git_line(root, &["rev-parse", "--is-inside-work-tree"]);
    if inside.as_deref() != Ok("true") {
        if required || root.join(".git").exists() {
            let why = inside.err().unwrap_or_else(|| "no work tree".into());
            let root = root.display();
            return Err(format!("{root} is not a usable git checkout: {why}"));
        }
        return Ok(None);
    }
    base_commit(root, given).map(Some)
}

/// What the environment asks of a comparison: the revision named by
/// [`BASE_ENV`], and whether one is required (`CI` is set).
pub(crate) fn requested_base() -> (Option<String>, bool) {
    let given = std::env::var(BASE_ENV).ok();
    let given = given
        .as_deref()
        .and_then(named_revision)
        .map(str::to_string);
    (given, std::env::var_os("CI").is_some())
}

fn base_commit(root: &Path, given: Option<&str>) -> Result<String, String> {
    let commit = |rev: &str| {
        let commit = format!("{rev}^{{commit}}");
        git_line(root, &["rev-parse", "--verify", "--quiet", &commit]).ok()
    };
    let head = commit("HEAD").ok_or("HEAD is not a commit")?;
    let main = match given {
        Some(rev) => {
            commit(rev).ok_or_else(|| format!("{BASE_ENV}={rev} is not a commit in this clone"))?
        }
        None => {
            let found = MAIN_BRANCHES.iter().find_map(|rev| commit(rev));
            found.ok_or("this clone has neither origin/main nor main; fetch the main branch")?
        }
    };
    let fork = git_line(root, &["merge-base", &head, &main]).map_err(|_| {
        "HEAD and the main branch share no commit in this clone; fetch the full history"
    })?;
    if fork != head {
        return Ok(fork);
    }
    Ok(commit("HEAD^").ok_or(
        "HEAD is on the main branch and its parent is not in this clone; fetch more history",
    )?)
}

/// What `moved_doc.rs` reports for the changed files of `comparison`.
pub(crate) fn moved_docs(root: &Path, comparison: &Comparison) -> Vec<String> {
    let mut out = Vec::new();
    for file in &comparison.files {
        let head = read_utf8(&root.join(&file.path));
        out.extend(find_moved_docs(&file.path, &file.base_src, &head));
    }
    out
}

/// `(path at the base, path now)` of every modified or renamed `.rs` file in
/// a `git diff --name-status -z` listing.
pub(crate) fn changed_rust_files(listing: &str) -> Vec<(String, String)> {
    let mut fields = listing.split('\0');
    let mut out = Vec::new();
    while let Some(status) = fields.next() {
        let pair = match status.as_bytes().first() {
            Some(b'R' | b'C') => fields.next().zip(fields.next()),
            Some(_) => fields.next().map(|path| (path, path)),
            None => None,
        };
        let Some((old, new)) = pair else {
            continue;
        };
        if matches!(status.as_bytes()[0], b'M' | b'R' | b'T') && new.ends_with(".rs") {
            out.push((old.to_string(), new.to_string()));
        }
    }
    out
}

/// Writes `text` straight to stderr: the test harness captures `eprintln!`
/// of a passing test, and a skip nobody sees passes for a check.
pub(crate) fn note(text: &str) {
    let _ = std::io::stderr().write_all(format!("{text}\n").as_bytes());
}

/// `git -C root`, without the four variables that point git at another
/// repository. git sets them for the commands of `rebase -x` and for hooks in
/// a linked worktree, and with them `-C` no longer chooses the repository.
pub(crate) fn git_command(root: &Path) -> Command {
    let mut command = Command::new("git");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
    ] {
        command.env_remove(var);
    }
    command.arg("-C").arg(root);
    command
}

/// Stdout of `git -C root args`; an error carries what git printed.
pub(crate) fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let mut command = git_command(root);
    let command = command.args(args);
    let output = command
        .output()
        .map_err(|e| format!("cannot run git: {e}"))?;
    let name = args.first().copied().unwrap_or_default();
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("git {name} failed: {}", stderr.trim()));
    }
    String::from_utf8(output.stdout).map_err(|e| format!("git {name} printed non-UTF-8 text: {e}"))
}

/// [`git`] for a command that prints one line.
fn git_line(root: &Path, args: &[&str]) -> Result<String, String> {
    Ok(git(root, args)?.trim_end().to_string())
}

#[test]
fn rustdoc_blocks_stay_on_the_items_they_documented_at_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let comparison = match compare_with_base(&root, given.as_deref(), required) {
        Ok(Some(comparison)) => comparison,
        Ok(None) => {
            return note("not a git checkout: rustdoc was not compared with a merge base");
        }
        Err(why) => panic!("cannot compare rustdoc with the merge base: {why}"),
    };
    let failures = moved_docs(&root, &comparison);
    assert!(
        failures.is_empty(),
        "rustdoc separated from its item since {}:\n  {}",
        comparison.base,
        failures.join("\n  ")
    );
}
