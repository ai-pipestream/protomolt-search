//! Merge-base rule for the list of files past the tree hygiene line ceiling
//! ([`LIST`]): the branch may lower or delete entries, never add one or raise
//! one. `tree_hygiene` holds each file to its entry; this holds the entries.

use std::path::{Path, PathBuf};

use crate::merge_base::{find_base, git, requested_base};
use crate::scan::read_utf8;

/// The list, relative to the package root.
pub(crate) const LIST: &str = "tests/tree_hygiene/oversized.rs";

/// The `("path", lines),` entries of the list's source.
pub(crate) fn parse(src: &str) -> Result<Vec<(String, usize)>, String> {
    let mut out = Vec::new();
    for line in src.lines().map(str::trim) {
        if line.starts_with('"') {
            return Err(format!("{LIST}: keep each entry on one line, at `{line}`"));
        }
        let Some(entry) = line.strip_prefix("(\"") else {
            continue;
        };
        let parsed = entry.strip_suffix("),").and_then(|entry| {
            let (path, lines) = entry.split_once("\", ")?;
            Some((path.to_string(), lines.replace('_', "").parse().ok()?))
        });
        out.push(parsed.ok_or_else(|| format!("{LIST}: cannot read the entry `{line}`"))?);
    }
    Ok(out)
}

/// Every entry of `head` that `base` does not hold with a ceiling at least
/// as high.
pub(crate) fn raised_entries(base: &[(String, usize)], head: &[(String, usize)]) -> Vec<String> {
    let mut out = Vec::new();
    for (path, lines) in head {
        match base.iter().find(|(p, _)| p == path) {
            Some((_, was)) if was >= lines => {}
            Some((_, was)) => out.push(format!("{path}: raised from {was} to {lines}")),
            None => out.push(format!("{path}: added at {lines}")),
        }
    }
    out
}

/// The list at `base`, or `None` when `base` has none.
fn list_at(root: &Path, base: &str) -> Result<Option<String>, String> {
    let tracked = git(root, &["ls-tree", "--name-only", base, "--", LIST])?;
    if tracked.trim().is_empty() {
        return Ok(None);
    }
    git(root, &["show", &format!("{base}:./{LIST}")]).map(Some)
}

#[test]
fn the_oversized_list_only_shrinks_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let Some(base) = find_base(&root, given.as_deref(), required)
        .unwrap_or_else(|why| panic!("cannot compare {LIST} with the merge base: {why}"))
    else {
        return;
    };
    let Some(before) = list_at(&root, &base).unwrap_or_else(|why| panic!("{why}")) else {
        return;
    };
    let before = parse(&before).unwrap_or_else(|why| panic!("at {base}: {why}"));
    let now = parse(&read_utf8(&root.join(LIST))).unwrap_or_else(|why| panic!("{why}"));
    let raised = raised_entries(&before, &now);
    assert!(
        raised.is_empty(),
        "{LIST} may only lose or lower entries since {base}; split the files instead:\n  {}",
        raised.join("\n  ")
    );
}

#[test]
fn an_entry_may_be_lowered_or_dropped_but_not_raised_or_added() {
    let own = |path: &str, lines| (path.to_string(), lines);
    let base = [own("tests/a.rs", 700), own("tests/b.rs", 650)];
    assert!(raised_entries(&base, &[own("tests/a.rs", 690)]).is_empty());
    assert_eq!(
        raised_entries(&base, &[own("tests/a.rs", 701), own("tests/c.rs", 610)]),
        [
            "tests/a.rs: raised from 700 to 701",
            "tests/c.rs: added at 610"
        ]
    );
    let src = "pub(crate) const X: &[(&str, usize)] = &[\n    (\"tests/a.rs\", 1_450),\n];\n";
    assert_eq!(parse(src), Ok(vec![own("tests/a.rs", 1450)]));
    assert!(parse("    (\"tests/a.rs\", many),\n").is_err());
    assert!(parse("    (\n        \"tests/a.rs\",\n        700,\n    ),\n").is_err());
}
