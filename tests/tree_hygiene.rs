//! Source-tree hygiene: a line ceiling for every hand-written source file.
//!
//! Every `.rs`, `.ts`, `.js` and `.mjs` file under [`ROOTS`] stays at or under
//! [`CEILING`] lines. A file over [`WARN_AT`] passes and is printed as a
//! warning on every run. Generated files ([`GENERATED`]) are not measured.
//!
//! The files that were already past the ceiling when it was set are listed in
//! `tree_hygiene/oversized.rs`, each with its size that day as its own
//! ceiling. A listed file may shrink but never grow, and once it is at or
//! under [`CEILING`] its entry fails this test until it is removed, so the
//! list only gets shorter. A new file never gets an entry: split it instead.
//!
//! Function length is the business of `code_hygiene`.

#[path = "tree_hygiene/oversized.rs"]
mod oversized;

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use oversized::OVERSIZED;

/// The most lines a file may have.
const CEILING: usize = 600;
/// A file over this many lines is reported as a warning.
const WARN_AT: usize = 500;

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

/// Every measured file under `path`, skipping build output.
fn collect(path: &Path, out: &mut Vec<PathBuf>) {
    let kind = fs::metadata(path).unwrap_or_else(|e| panic!("stat {}: {e}", path.display()));
    if kind.is_file() {
        let ext = path.extension().and_then(|ext| ext.to_str());
        if ext.is_some_and(|ext| EXTENSIONS.contains(&ext)) {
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
            collect(&entry.path(), out);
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
        collect(&root.join(dir), &mut files);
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

/// The verdict on one file: `Err` fails the test, `Ok(Some(_))` is a warning.
fn judge(rel: &str, lines: usize) -> Result<Option<String>, String> {
    let listed = OVERSIZED.iter().find(|(p, _)| *p == rel).map(|(_, c)| *c);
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

#[test]
fn source_files_stay_under_their_line_ceilings() {
    let measured = measured_files();
    let mut failures = Vec::new();
    let mut warnings = Vec::new();
    for (rel, lines) in &measured {
        match judge(rel, *lines) {
            Ok(warning) => warnings.extend(warning),
            Err(failure) => failures.push(failure),
        }
    }
    for (path, _) in OVERSIZED {
        if !measured.iter().any(|(rel, _)| rel == path) {
            failures.push(format!(
                "{path}: listed in tree_hygiene/oversized.rs but not measured; \
                 remove its entry"
            ));
        }
    }
    if !warnings.is_empty() {
        // Straight to the stream: the test harness captures `eprintln!` of a
        // passing test, and a warning nobody sees warns nobody.
        let text = format!("tree hygiene warnings:\n  {}\n", warnings.join("\n  "));
        let _ = std::io::stderr().write_all(text.as_bytes());
    }
    assert!(
        failures.is_empty(),
        "tree hygiene failures:\n  {}",
        failures.join("\n  ")
    );
}

#[test]
fn a_file_is_judged_by_the_ceiling_or_by_its_entry() {
    let (listed, size) = OVERSIZED[0];
    assert_eq!(judge(listed, size), Ok(None));
    assert!(judge(listed, size + 1).is_err(), "a listed file grew");
    assert!(
        judge(listed, size - 1).is_err(),
        "the entry must follow it down"
    );
    assert!(judge(listed, CEILING).is_err(), "the entry must go");
    let new = "src/new_module.rs";
    assert!(
        matches!(judge(new, CEILING), Ok(Some(_))),
        "over the warning line"
    );
    assert_eq!(judge(new, WARN_AT), Ok(None));
    assert!(
        judge(new, CEILING + 1).is_err(),
        "a new file over the ceiling"
    );
    assert!(is_generated(
        "ui/src/gen/ai/protomolt/search/v1/search_pb.ts"
    ));
    assert!(!is_generated("ui/src/sse.ts"));
}
