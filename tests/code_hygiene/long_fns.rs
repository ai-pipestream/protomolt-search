//! Merge-base rule for function length: the branch adds or changes no
//! function over [`FN_LINES`] lines.
//!
//! The ceilings of `code_hygiene.rs` hold for `src/` and `crates/` at all
//! times, with test functions allowed more. This rule holds for every Rust
//! file of the package, `tests/`, `examples/` and `benchmarks/` included, and
//! for test functions at the same limit as the rest, but only for what the
//! branch touched: a function over the limit in a file the branch added or
//! modified is reported unless a function of the same name and the same text,
//! in a file the branch modified or deleted, was there at the merge base.
//!
//! Text is compared line by line with the indentation trimmed, so a function
//! moved to another file or into a module, as when a file is split, passes
//! unchanged. Any other edit to a long function, a rename included, is a
//! change: split the function while you are in it.
//! The working tree is compared, as for the rustdoc rule; a file git does not
//! track yet is not seen, so `git add` a new file before running the suite.

use std::path::{Path, PathBuf};

use crate::analyzer::analyze_source;
use crate::merge_base::{find_base, git, note, requested_base};
use crate::ratchet::DEFAULT_FN_LINES;
use crate::scan::read_utf8;

/// The longest a function the branch adds or changes may be.
pub(crate) const FN_LINES: usize = DEFAULT_FN_LINES;

/// One version of a changed Rust file.
pub(crate) struct Version {
    pub(crate) path: String,
    pub(crate) src: String,
}

/// The changed Rust files: their versions at the base (modified or deleted
/// files) and in the working tree (added or modified files).
#[derive(Default)]
pub(crate) struct Changes {
    pub(crate) base: Vec<Version>,
    pub(crate) head: Vec<Version>,
}

/// One changed file: its path at the base and now, `None` for the side it
/// lacks (the base of an added file, the head of a deleted one).
pub(crate) type Entry = (Option<String>, Option<String>);

/// The entries of a `git diff --name-status -z --no-renames` listing. Any
/// status but `A`, `D`, `M` and `T`, a rename above all, is an error rather
/// than a file skipped.
pub(crate) fn entries(listing: &str) -> Result<Vec<Entry>, String> {
    let mut fields = listing.split('\0').filter(|field| !field.is_empty());
    let mut out = Vec::new();
    while let Some(status) = fields.next() {
        let path = fields.next().map(str::to_string);
        let Some(path) = path else {
            return Err(format!("git diff listed `{status}` with no path"));
        };
        match status {
            "A" => out.push((None, Some(path))),
            "D" => out.push((Some(path), None)),
            "M" | "T" => out.push((Some(path.clone()), Some(path))),
            _ => return Err(format!("git diff listed `{status}` for {path}")),
        }
    }
    Ok(out)
}

/// The Rust files that differ between `base` and the working tree of `root`.
pub(crate) fn changes_since(root: &Path, base: &str) -> Result<Changes, String> {
    let listing = git(
        root,
        &[
            "diff",
            "--name-status",
            "-z",
            "--no-renames",
            "--relative",
            base,
            "--",
            "*.rs",
        ],
    )?;
    let mut changes = Changes::default();
    for (old, new) in entries(&listing)? {
        if let Some(old) = old {
            let src = git(root, &["show", &format!("{base}:./{old}")])?;
            changes.base.push(Version { path: old, src });
        }
        if let Some(new) = new {
            let src = read_utf8(&root.join(&new));
            changes.head.push(Version { path: new, src });
        }
    }
    Ok(changes)
}

/// `(name, text, lines, line)` of every function of `version` longer than
/// `over` lines, its text trimmed line by line.
fn functions(version: &Version, over: usize) -> Vec<(String, String, usize, usize)> {
    let lines: Vec<&str> = version.src.lines().collect();
    let mut out = Vec::new();
    for func in analyze_source(&version.path, &version.src).functions {
        let Some(len) = func.lines.filter(|len| *len > over) else {
            continue;
        };
        let start = func.line.saturating_sub(1).min(lines.len());
        let end = (start + len).min(lines.len());
        let text: Vec<&str> = lines[start..end].iter().map(|l| l.trim()).collect();
        out.push((func.name, text.join("\n"), len, func.line));
    }
    out
}

/// Every function over [`FN_LINES`] in `changes.head` that `changes.base`
/// does not hold with the same name and text. Each base function vouches for
/// one head function.
pub(crate) fn long_changed_functions(changes: &Changes) -> Vec<String> {
    let mut before: Vec<(String, String)> = Vec::new();
    for version in &changes.base {
        let found = functions(version, FN_LINES);
        before.extend(found.into_iter().map(|(name, text, ..)| (name, text)));
    }
    let mut out = Vec::new();
    for version in &changes.head {
        for (name, text, len, line) in functions(version, FN_LINES) {
            let same = before.iter().position(|(n, t)| *n == name && *t == text);
            match same {
                Some(at) => drop(before.swap_remove(at)),
                None => out.push(format!(
                    "{}:{line} `{name}` is {len}L and new or changed",
                    version.path
                )),
            }
        }
    }
    out
}

#[test]
fn no_function_over_the_limit_is_added_or_changed_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let base = match find_base(&root, given.as_deref(), required) {
        Ok(Some(base)) => base,
        Ok(None) => {
            return note("not a git checkout: function length was not compared with a merge base");
        }
        Err(why) => panic!("cannot compare function length with the merge base: {why}"),
    };
    let changes = changes_since(&root, &base)
        .unwrap_or_else(|why| panic!("cannot list the changes since {base}: {why}"));
    let failures = long_changed_functions(&changes);
    assert!(
        failures.is_empty(),
        "functions over {FN_LINES} lines added or changed since {base}; split them:\n  {}",
        failures.join("\n  ")
    );
}
