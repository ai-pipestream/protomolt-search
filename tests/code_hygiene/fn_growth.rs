//! Merge-base rule for function length: the branch adds no function over
//! [`FN_LINES`] lines and makes none that is over it longer.
//!
//! The ceilings of `code_hygiene.rs` hold for `src/` and `crates/` at all
//! times, with test functions allowed more. This rule holds for every Rust
//! file of the package, `tests/`, `examples/` and `benchmarks/` included, and
//! for test functions at the same limit as the rest, but only for what the
//! branch changed: a function over the limit in a file the branch added or
//! modified is reported unless a function of the same name, in a file the
//! branch modified or deleted, was at least as long at the merge base.
//!
//! So a function moved to another file, as when a file is split, keeps its
//! length, and editing a long function without growing it passes. A renamed
//! function is new. Two functions of one name are paired longest with
//! longest, so adding a long one beside an existing one is reported.
//! The working tree is compared, as for the rustdoc rule; a file git does not
//! track yet is not seen.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::analyzer::analyze_source;
use crate::merge_base::{find_base, git, requested_base};
use crate::ratchet::DEFAULT_FN_LINES;
use crate::scan::read_utf8;

/// The longest a function the branch adds or grows may be.
pub(crate) const FN_LINES: usize = DEFAULT_FN_LINES;

/// One version of a changed Rust file.
pub(crate) struct Version {
    pub(crate) path: String,
    pub(crate) src: String,
}

/// The changed Rust files: their versions at the base (modified, renamed or
/// deleted files) and in the working tree (added, modified or renamed).
#[derive(Default)]
pub(crate) struct Changes {
    pub(crate) base: Vec<Version>,
    pub(crate) head: Vec<Version>,
}

/// `(path at the base, path now)` of every `.rs` entry in a
/// `git diff --name-status -z -M` listing. A side that is missing (the base of
/// an added file, the head of a deleted one) or not Rust is `None`.
pub(crate) fn rust_entries(listing: &str) -> Vec<(Option<String>, Option<String>)> {
    let mut fields = listing.split('\0');
    let mut out = Vec::new();
    while let Some(status) = fields.next() {
        let Some(&kind) = status.as_bytes().first() else {
            continue;
        };
        let paired = matches!(kind, b'R' | b'C');
        let old = fields.next();
        let new = if paired { fields.next() } else { old };
        let (Some(old), Some(new)) = (old, new) else {
            continue;
        };
        let (base, head) = match kind {
            b'A' | b'C' => (None, Some(new)),
            b'D' => (Some(old), None),
            b'M' | b'R' | b'T' => (Some(old), Some(new)),
            _ => continue,
        };
        let rust = |side: Option<&str>| side.filter(|p| p.ends_with(".rs")).map(str::to_string);
        let entry = (rust(base), rust(head));
        if entry.0.is_some() || entry.1.is_some() {
            out.push(entry);
        }
    }
    out
}

/// The Rust files that differ between `base` and the working tree of `root`.
pub(crate) fn changes_since(root: &Path, base: &str) -> Result<Changes, String> {
    let listing = git(
        root,
        &[
            "diff",
            "--name-status",
            "-z",
            "-M",
            "--relative",
            base,
            "--",
            "*.rs",
        ],
    )?;
    let mut changes = Changes::default();
    for (old, new) in rust_entries(&listing) {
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

/// Every function over [`FN_LINES`] in `changes.head` that no function of the
/// same name in `changes.base` was at least as long as.
pub(crate) fn grown_functions(changes: &Changes) -> Vec<String> {
    let mut before: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for version in &changes.base {
        for func in analyze_source(&version.path, &version.src).functions {
            let lines = func.lines.unwrap_or(0);
            before.entry(func.name).or_default().push(lines);
        }
    }
    let mut long: BTreeMap<String, Vec<(usize, String)>> = BTreeMap::new();
    for version in &changes.head {
        for func in analyze_source(&version.path, &version.src).functions {
            let Some(lines) = func.lines.filter(|lines| *lines > FN_LINES) else {
                continue;
            };
            let at = format!("{}:{} `{}`", version.path, func.line, func.name);
            long.entry(func.name).or_default().push((lines, at));
        }
    }
    let mut out = Vec::new();
    for (name, mut now) in long {
        let mut was = before.remove(&name).unwrap_or_default();
        now.sort_by(|a, b| b.cmp(a));
        was.sort_by(|a, b| b.cmp(a));
        for (i, (lines, at)) in now.into_iter().enumerate() {
            match was.get(i) {
                Some(&old) if old >= lines => {}
                Some(&old) => out.push(format!("{at} is {lines}L, grown from {old}L")),
                None => out.push(format!("{at} is {lines}L and new")),
            }
        }
    }
    out.sort();
    out
}

#[test]
fn no_function_over_the_limit_is_added_or_grown_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let base = match find_base(&root, given.as_deref(), required) {
        Ok(Some(base)) => base,
        Ok(None) => {
            eprintln!("not a git checkout: function length was not compared with a merge base");
            return;
        }
        Err(why) => panic!("cannot compare function length with the merge base: {why}"),
    };
    let changes = changes_since(&root, &base)
        .unwrap_or_else(|why| panic!("cannot list the changes since {base}: {why}"));
    let failures = grown_functions(&changes);
    assert!(
        failures.is_empty(),
        "functions over {FN_LINES} lines added or grown since {base}; split them:\n  {}",
        failures.join("\n  ")
    );
}
