//! Git side of the merge-base rustdoc rule: the commit to compare with, the
//! source files changed since, and the test that runs `moved_doc.rs` on them.
//!
//! The working tree is compared with the merge base of `HEAD` and the main
//! branch: `origin/main`, or `main` when the clone has no such remote branch,
//! or the revision named by [`BASE_ENV`]. When `HEAD` is itself on the main
//! branch the base is its first parent, so a build of `main` checks the last
//! commit; CI names the commit before the push in [`BASE_ENV`] to check all of
//! a push. Inside a git checkout a base that cannot be found fails the test:
//! a shallow clone must be deepened, not waved through. Outside one (a source
//! archive) there is nothing to compare and the test passes with a note,
//! unless `CI` is set.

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

/// The files under [`ROOTS`] that differ from the base, or `None` when `root`
/// is not in a git checkout and the comparison is not `required`.
pub(crate) fn compare_with_base(
    root: &Path,
    given: Option<&str>,
    required: bool,
) -> Result<Option<Comparison>, String> {
    let inside = git_line(root, &["rev-parse", "--is-inside-work-tree"]);
    if !matches!(&inside, Ok(Some(answer)) if answer == "true") {
        if required || root.join(".git").exists() {
            let why = inside
                .err()
                .unwrap_or_else(|| "git finds no work tree".into());
            return Err(format!(
                "{} is not a usable git checkout: {why}",
                root.display()
            ));
        }
        return Ok(None);
    }
    let base = base_commit(root, given)?;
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
    let listing = git(root, &diff)?.ok_or("git diff against the base failed")?;
    let mut files = Vec::new();
    for (old, path) in changed_rust_files(&listing) {
        let base_src = git(root, &["show", &format!("{base}:./{old}")])?
            .ok_or_else(|| format!("{old} is not readable at {base}"))?;
        files.push(Changed { path, base_src });
    }
    Ok(Some(Comparison { base, files }))
}

fn base_commit(root: &Path, given: Option<&str>) -> Result<String, String> {
    let commit = |rev: &str| {
        let commit = format!("{rev}^{{commit}}");
        git_line(root, &["rev-parse", "--verify", "--quiet", &commit])
    };
    let head = commit("HEAD")?.ok_or("HEAD is not a commit")?;
    let main = match given {
        Some(rev) => {
            commit(rev)?.ok_or_else(|| format!("{BASE_ENV}={rev} is not a commit in this clone"))?
        }
        None => {
            let found = MAIN_BRANCHES
                .iter()
                .find_map(|rev| commit(rev).ok().flatten());
            found.ok_or("this clone has neither origin/main nor main; fetch the main branch")?
        }
    };
    let fork = git_line(root, &["merge-base", &head, &main])?
        .ok_or("HEAD and the main branch share no commit in this clone; fetch the full history")?;
    if fork != head {
        return Ok(fork);
    }
    let parent = commit("HEAD^")?;
    Ok(parent.ok_or(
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

/// Stdout of `git -C root args`, or `None` when git exits non-zero.
fn git(root: &Path, args: &[&str]) -> Result<Option<String>, String> {
    let run = Command::new("git").arg("-C").arg(root).args(args).output();
    let output = run.map_err(|e| format!("cannot run git: {e}"))?;
    if !output.status.success() {
        return Ok(None);
    }
    let text = String::from_utf8(output.stdout);
    Ok(Some(text.map_err(|e| {
        format!("git {} printed non-UTF-8 text: {e}", args.join(" "))
    })?))
}

/// [`git`] for a command that prints one line.
fn git_line(root: &Path, args: &[&str]) -> Result<Option<String>, String> {
    Ok(git(root, args)?.map(|out| out.trim_end().to_string()))
}

#[test]
fn rustdoc_blocks_stay_on_the_items_they_documented_at_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // CI leaves the variable empty outside a push, and a push that creates a
    // branch names the all-zero commit: both mean no revision was named.
    let given = std::env::var(BASE_ENV).ok();
    let given = given
        .as_deref()
        .filter(|rev| !rev.trim_matches('0').is_empty());
    let required = std::env::var_os("CI").is_some();
    let comparison = match compare_with_base(&root, given, required) {
        Ok(Some(comparison)) => comparison,
        Ok(None) => {
            eprintln!("not a git checkout: rustdoc was not compared with a merge base");
            return;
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
