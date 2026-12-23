//! Merge-base rule for the list of files past the tree hygiene line ceiling
//! ([`LIST`]): the branch may lower or delete entries, never add one or raise
//! one. `tree_hygiene` holds each file to its entry; this holds the entries.

use std::path::{Path, PathBuf};

use crate::merge_base::{find_base, git, note, requested_base};
use crate::merge_base_tests::Repo;
use crate::model_field_raises::MODEL_FIELD_RAISES;
use crate::oversized::OVERSIZED;
use crate::scan::read_utf8;

/// The list, relative to the package root.
pub(crate) const LIST: &str = "tests/tree_hygiene/oversized.rs";
/// This rule's own file: a base that has it also has the list.
const RULE: &str = "tests/code_hygiene/oversized_list.rs";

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
    file_at(root, base, LIST)
}

/// The text of `path` at `base`, or `None` when `base` has no such file.
fn file_at(root: &Path, base: &str, path: &str) -> Result<Option<String>, String> {
    let tracked = git(root, &["ls-tree", "--name-only", base, "--", path])?;
    if tracked.trim().is_empty() {
        return Ok(None);
    }
    git(root, &["show", &format!("{base}:./{path}")]).map(Some)
}

/// [`raised_entries`] of `now` against the list at `base`, or `None` when
/// `base` predates the list. A base that holds this rule but no list at
/// [`LIST`] is an error: the list was moved or deleted, and the rule would
/// otherwise stop holding it.
pub(crate) fn raised_since(
    root: &Path,
    base: &str,
    now: &[(String, usize)],
) -> Result<Option<Vec<String>>, String> {
    let Some(before) = list_at(root, base)? else {
        let rule = git(root, &["ls-tree", "--name-only", base, "--", RULE])?;
        if rule.trim().is_empty() {
            return Ok(None);
        }
        return Err(format!(
            "{base} has {RULE} but no {LIST}: keep the list at {LIST}"
        ));
    };
    let before = parse(&before).map_err(|why| format!("at {base}: {why}"))?;
    Ok(Some(raised_entries(&before, now)))
}

fn compiled() -> Vec<(String, usize)> {
    let own = |(path, lines): &(&str, usize)| (path.to_string(), *lines);
    OVERSIZED.iter().map(own).collect()
}

#[test]
fn the_list_reads_the_same_as_text_as_compiled() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let text = parse(&read_utf8(&root.join(LIST))).unwrap_or_else(|why| panic!("{why}"));
    let compiled = compiled();
    let only_in = |a: &[(String, usize)], b: &[(String, usize)]| -> Vec<String> {
        let missing = a.iter().filter(|entry| !b.contains(entry));
        missing
            .map(|(path, lines)| format!("{path} {lines}"))
            .collect()
    };
    let (in_text, in_code) = (only_in(&text, &compiled), only_in(&compiled, &text));
    assert!(
        in_text.is_empty() && in_code.is_empty(),
        "write each entry of {LIST} as (\"path\", lines), on its own line: the \
         merge-base rule reads the list's text at the base. Read only as text: \
         {in_text:?}; only as code: {in_code:?}"
    );
}

#[test]
fn the_oversized_list_only_shrinks_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let (given, required) = requested_base();
    let found = find_base(&root, given.as_deref(), required);
    let found = found.unwrap_or_else(|why| panic!("cannot compare {LIST} with a base: {why}"));
    let Some(base) = found else {
        return note(&format!(
            "not a git checkout: {LIST} was not compared with a merge base"
        ));
    };
    let raised = raised_since(&root, &base, &compiled()).unwrap_or_else(|why| panic!("{why}"));
    let Some(raised) = raised else {
        return note(&format!("{base} has no {LIST}: nothing to compare it with"));
    };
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
    assert!(
        raised_entries(&base, &base).is_empty(),
        "an entry kept as it was"
    );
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

#[test]
fn a_branch_is_held_to_the_list_it_forked_from() {
    let repo = Repo::new("oversized-list");
    let base = repo.git(&["rev-parse", "HEAD"]);
    let own = |path: &str, lines| (path.to_string(), lines);
    let raised = [own("tests/a.rs", 701)];
    assert_eq!(
        raised_since(&repo.dir, &base, &raised),
        Ok(None),
        "no list yet"
    );
    repo.write(LIST, "&[\n    (\"tests/a.rs\", 700),\n];\n");
    let base = repo.commit("the list");
    let found = raised_since(&repo.dir, &base, &raised);
    assert_eq!(
        found,
        Ok(Some(vec!["tests/a.rs: raised from 700 to 701".to_string()]))
    );
    let kept = raised_since(&repo.dir, &base, &[own("tests/a.rs", 650)]);
    assert_eq!(kept, Ok(Some(vec![])));

    repo.git(&["checkout", "-q", "-b", "topic"]);
    repo.write(LIST, "&[\n    (\"tests/a.rs\", 701),\n];\n");
    repo.commit("raise the entry on the branch");
    let found = raised_since(&repo.dir, &base, &raised);
    assert_eq!(
        found.map(|r| r.map(|r| r.len())),
        Ok(Some(1)),
        "read at the base"
    );

    repo.write(RULE, "// the rule\n");
    repo.git(&["rm", "-q", LIST]);
    let moved = repo.commit("move the list away");
    assert!(
        raised_since(&repo.dir, &moved, &raised).is_err(),
        "a moved list"
    );
}

/// The named raises of the list, relative to the package root.
const RAISES: &str = "tests/tree_hygiene/model_field_raises.rs";

#[test]
fn the_model_field_raises_only_shrink_since_the_merge_base() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let own = |(path, lines): &(&str, usize)| (path.to_string(), *lines);
    let compiled: Vec<_> = MODEL_FIELD_RAISES.iter().map(own).collect();
    let text = parse(&read_utf8(&root.join(RAISES))).unwrap_or_else(|why| panic!("{why}"));
    assert_eq!(
        text, compiled,
        "write each entry of {RAISES} as (\"path\", lines), one per line"
    );
    let (given, required) = requested_base();
    let found = find_base(&root, given.as_deref(), required);
    let Some(base) = found.unwrap_or_else(|why| panic!("cannot compare {RAISES}: {why}")) else {
        return note(&format!("not a git checkout: {RAISES} was not compared"));
    };
    let Some(before) = file_at(&root, &base, RAISES).unwrap_or_else(|why| panic!("{why}")) else {
        return note(&format!("{base} has no {RAISES}: this branch brings it"));
    };
    let before = parse(&before).unwrap_or_else(|why| panic!("at {base}: {why}"));
    let raised = raised_entries(&before, &compiled);
    assert!(
        raised.is_empty(),
        "{RAISES} may only lose or lower entries since {base}:\n  {}",
        raised.join("\n  ")
    );
}
