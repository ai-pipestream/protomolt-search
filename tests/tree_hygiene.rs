//! Source-tree hygiene: a line ceiling for every hand-written source file.
//!
//! Every `.rs`, `.ts`, `.js` and `.mjs` file under [`ROOTS`] stays at or under
//! [`CEILING`] lines. The target is [`WARN_AT`] lines or fewer, with 600 to
//! 800 rare: a file over the target passes and is printed as a warning on
//! every run. Generated files ([`GENERATED`]) are not measured.
//!
//! The files that were already past the ceiling when it was set are listed in
//! `tree_hygiene/oversized.rs`, each with its size that day as its own
//! ceiling. A listed file may shrink but never grow, and once it is at or
//! under [`CEILING`] its entry fails this test until it is removed, so the
//! list only gets shorter. A new file never gets an entry: split it instead.
//! `tree_hygiene/model_field_raises.rs` names one exception: the lines the
//! embedding model requirement added to listed files raise their allowance.
//!
//! Function length is the business of `code_hygiene`.
//!
//! `tree_hygiene/lock_files.rs` compares the lock files of the tree.

#[path = "tree_hygiene/lock_files.rs"]
mod lock_files;
#[path = "tree_hygiene/model_field_raises.rs"]
mod model_field_raises;
#[path = "tree_hygiene/oversized.rs"]
mod oversized;

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use model_field_raises::MODEL_FIELD_RAISES;
use oversized::OVERSIZED;

/// The most lines a file may have.
const CEILING: usize = 600;
/// The size to aim for; a file over it is reported as a warning.
const WARN_AT: usize = 450;

/// The directories (and single files) walked, relative to the package root.
const ROOTS: &[&str] = &[
    "src",
    "crates",
    "tests",
    "examples",
    "benchmarks",
    "sidecars",
    "ui",
    "build.rs",
];
/// Directory names never entered: build output and installed packages.
const SKIPPED_DIRS: &[&str] = &["target", "node_modules"];
/// The extensions of the files measured.
const EXTENSIONS: &[&str] = &["rs", "ts", "js", "mjs"];
/// Generated output, by path or path prefix relative to the package root.
const GENERATED: &[&str] = &["ui/src/gen/", "src/bin/console-ui/bff.js"];

/// Whether a file is one of those measured.
fn is_measured(path: &Path) -> bool {
    let ext = path.extension().and_then(|ext| ext.to_str());
    ext.is_some_and(|ext| EXTENSIONS.contains(&ext))
}

/// Every file under `path` that is `wanted`, skipping build output.
fn collect(path: &Path, wanted: fn(&Path) -> bool, out: &mut Vec<PathBuf>) {
    let kind = fs::metadata(path).unwrap_or_else(|e| panic!("stat {}: {e}", path.display()));
    if kind.is_file() {
        if wanted(path) {
            out.push(path.to_path_buf());
        }
        return;
    }
    let entries = fs::read_dir(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let name = entry.file_name();
        let kind = entry
            .file_type()
            .unwrap_or_else(|e| panic!("stat {}: {e}", entry.path().display()));
        if kind.is_dir() && SKIPPED_DIRS.iter().any(|skip| name == *skip) {
            continue;
        }
        if kind.is_dir() || kind.is_file() {
            collect(&entry.path(), wanted, out);
        }
    }
}

/// A path relative to the package root with `/` separators, the form
/// the table uses.
fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or_else(|_| panic!("{} is outside {}", path.display(), root.display()))
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn is_generated(relative: &str) -> bool {
    GENERATED
        .iter()
        .any(|generated| relative.starts_with(generated))
}

fn line_count(path: &Path) -> usize {
    let bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let text =
        String::from_utf8(bytes).unwrap_or_else(|e| panic!("{} is not UTF-8: {e}", path.display()));
    text.lines().count()
}

/// `(relative path, lines)` of every measured file, sorted by path.
fn measured_files() -> Vec<(String, usize)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    for dir in ROOTS {
        collect(&root.join(dir), is_measured, &mut files);
    }
    let mut measured: Vec<_> = files
        .iter()
        .map(|path| (relative(&root, path), path))
        .filter(|(rel, _)| !is_generated(rel))
        .map(|(rel, path)| (rel, line_count(path)))
        .collect();
    measured.sort();
    assert!(
        !measured.is_empty(),
        "no source files found under {ROOTS:?}"
    );
    measured
}

/// An `(path, ceiling)` list in the form of `OVERSIZED`.
type List<'a> = &'a [(&'a str, usize)];

/// The verdict on one file: `Err` fails the test, `Ok(Some(_))` is a warning.
fn judge(list: List<'_>, rel: &str, lines: usize) -> Result<Option<String>, String> {
    let listed = list.iter().find(|(p, _)| *p == rel).map(|(_, c)| *c);
    match listed {
        Some(_) if lines <= CEILING => Err(format!(
            "{rel}: {lines} lines is within the ceiling of {CEILING}; \
             remove its entry from tree_hygiene/oversized.rs"
        )),
        Some(ceiling) if lines > ceiling => Err(format!(
            "{rel}: {lines} lines exceeds its listed ceiling of {ceiling}; \
             it may shrink but not grow, so split it"
        )),
        Some(ceiling) if lines < ceiling => Err(format!(
            "{rel}: {lines} lines is under its listed ceiling of {ceiling}; \
             lower the entry in tree_hygiene/oversized.rs to {lines}"
        )),
        Some(_) => Ok(None),
        None if lines > CEILING => Err(format!(
            "{rel}: {lines} lines exceeds the ceiling of {CEILING}; \
             split it into focused modules (a new file gets no oversized entry)"
        )),
        None if lines > WARN_AT => Ok(Some(format!(
            "{rel}: {lines} lines is over {WARN_AT}; split it before it reaches {CEILING}"
        ))),
        None => Ok(None),
    }
}

#[test]
fn oversized_table_is_well_formed() {
    for pair in OVERSIZED.windows(2) {
        assert!(
            pair[0].0 < pair[1].0,
            "tree_hygiene/oversized.rs must be sorted by path with no repeats: {} >= {}",
            pair[0].0,
            pair[1].0
        );
    }
    for (path, ceiling) in OVERSIZED {
        assert!(
            *ceiling > CEILING,
            "{path}: a listed ceiling of {ceiling} is no allowance over {CEILING}; \
             remove the entry"
        );
        assert!(
            !is_generated(path),
            "{path}: a generated file is not measured"
        );
    }
}

/// The entries of `list` naming no measured file.
fn stale_entries(list: List<'_>, measured: &[(String, usize)]) -> Vec<String> {
    let stale = list
        .iter()
        .filter(|(path, _)| !measured.iter().any(|(rel, _)| rel == path));
    let message = |(path, _): &(&str, usize)| {
        format!("{path}: listed in tree_hygiene/oversized.rs but not measured; remove its entry")
    };
    stale.map(message).collect()
}

/// `OVERSIZED` with each allowance raised by its [`MODEL_FIELD_RAISES`]
/// entry.
fn allowances() -> Vec<(&'static str, usize)> {
    let raise = |path: &str| {
        let found = MODEL_FIELD_RAISES.iter().find(|(p, _)| *p == path);
        found.map_or(0, |(_, lines)| *lines)
    };
    let raised = |(path, lines): &(&'static str, usize)| (*path, lines + raise(path));
    OVERSIZED.iter().map(raised).collect()
}

#[test]
fn model_field_raises_name_listed_files_in_order() {
    for pair in MODEL_FIELD_RAISES.windows(2) {
        assert!(
            pair[0].0 < pair[1].0,
            "model_field_raises.rs: sort by path, no repeats"
        );
    }
    for (path, lines) in MODEL_FIELD_RAISES {
        assert!(*lines > 0, "{path}: a raise of 0 lines; remove the entry");
        let listed = OVERSIZED.iter().any(|(p, _)| p == path);
        assert!(
            listed,
            "{path}: raised in model_field_raises.rs but not in oversized.rs"
        );
    }
}

#[test]
fn source_files_stay_under_their_line_ceilings() {
    let measured = measured_files();
    let allowances = allowances();
    let mut failures = stale_entries(OVERSIZED, &measured);
    let mut warnings = Vec::new();
    for (rel, lines) in &measured {
        match judge(&allowances, rel, *lines) {
            Ok(warning) => warnings.extend(warning),
            Err(failure) => failures.push(failure),
        }
    }
    if !warnings.is_empty() {
        // Straight to the stream: the test harness captures `eprintln!` of a
        // passing test, and a warning nobody sees warns nobody.
        let text = format!("tree hygiene warnings:\n  {}\n", warnings.join("\n  "));
        let _ = std::io::stderr().write_all(text.as_bytes());
    }
    failures.sort();
    assert!(
        failures.is_empty(),
        "tree hygiene failures:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn a_file_is_judged_by_the_ceiling_or_by_its_entry() {
    let list: List<'_> = &[("tests/big.rs", 700)];
    assert_eq!(judge(list, "tests/big.rs", 700), Ok(None));
    assert!(
        judge(list, "tests/big.rs", 701).is_err(),
        "a listed file grew"
    );
    assert!(
        judge(list, "tests/big.rs", 699).is_err(),
        "the entry must follow it down"
    );
    assert!(
        judge(list, "tests/big.rs", CEILING).is_err(),
        "the entry must go"
    );
    let new = "src/new_module.rs";
    assert!(
        matches!(judge(list, new, CEILING), Ok(Some(_))),
        "over the warning line"
    );
    assert_eq!(judge(list, new, WARN_AT), Ok(None));
    assert!(
        judge(list, new, CEILING + 1).is_err(),
        "a new file over the ceiling"
    );
    let measured = [("tests/big.rs".to_string(), 700)];
    assert!(stale_entries(list, &measured).is_empty());
    assert_eq!(
        stale_entries(list, &[]).len(),
        1,
        "an entry without its file"
    );
}

#[test]
fn the_walk_measures_hand_written_sources_and_skips_the_rest() {
    let dir = std::env::temp_dir().join(format!("tree-hygiene-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    for rel in [
        "a.rs",
        "b/c.ts",
        "d.js",
        "e.mjs",
        "f.txt",
        "target/g.rs",
        "b/node_modules/h.js",
    ] {
        let path = dir.join(rel);
        fs::create_dir_all(path.parent().expect("a parent")).expect("create the fixture");
        fs::write(path, "x\n").expect("write the fixture");
    }
    let mut files = Vec::new();
    collect(&dir, is_measured, &mut files);
    let mut found: Vec<_> = files.iter().map(|path| relative(&dir, path)).collect();
    found.sort();
    let _ = fs::remove_dir_all(&dir);
    assert_eq!(found, ["a.rs", "b/c.ts", "d.js", "e.mjs"]);

    // One file of every kind and root, named here rather than derived from
    // `ROOTS`, so a root dropped from the walk is noticed.
    let sample = [
        "build.rs",
        "src/lib.rs",
        "src/bin/console-ui/common.js",
        "crates/protomolt-analyzer/src/lib.rs",
        "tests/console_ui.mjs",
        "examples/ab.rs",
        "benchmarks/ann/src/main.rs",
        "sidecars/route-cost/src/main.rs",
        "ui/src/sse.ts",
    ];
    let measured: Vec<_> = measured_files().into_iter().map(|(rel, _)| rel).collect();
    for rel in sample {
        assert!(measured.iter().any(|m| m == rel), "{rel} is not measured");
    }
    assert!(measured
        .iter()
        .all(|rel| !is_generated(rel) && !rel.contains("/target/")));
}
