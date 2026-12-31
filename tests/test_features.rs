//! The test-only features of this crate (`fork-guard`, `panic-probe`,
//! `test-disk`, `trial-knobs`) stay out of the binaries that are built to
//! serve.
//!
//! All are turned on by the dev-dependency of this crate on itself, and
//! resolver 2 unifies a dev-dependency's features only into a cargo
//! command that builds a target needing it: tests, examples, benches. So a
//! plain `cargo build --release --bin pipestream-search` does not carry
//! them, and a single command that names the binary next to an example
//! does, for the binary too. This file holds every place that sets them
//! and every build command the repository runs to that.

use std::path::{Path, PathBuf};
use std::process::Command;

const TEST_FEATURES: [&str; 4] = ["fork-guard", "panic-probe", "test-disk", "trial-knobs"];
const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// Flags of a cargo command that select targets needing dev-dependencies.
const DEV_TARGETS: [&str; 7] = [
    "--example",
    "--examples",
    "--test",
    "--tests",
    "--bench",
    "--benches",
    "--all-targets",
];

/// The dependency graph of a plain build of the workspace, with each
/// package's features: no test-only feature is on in it.
#[test]
fn a_plain_build_of_the_workspace_has_no_test_feature() {
    let output = Command::new(env!("CARGO"))
        .current_dir(ROOT)
        .args(["tree", "--locked", "--offline", "--workspace"])
        .args([
            "-e",
            "normal,build,features",
            "-f",
            "{p} {f}",
            "--prefix",
            "none",
        ])
        .output()
        .expect("run cargo tree");
    assert!(
        output.status.success(),
        "cargo tree: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let tree = String::from_utf8(output.stdout).unwrap();
    let ours: Vec<&str> = tree
        .lines()
        .filter(|line| line.starts_with("pipestream-search "))
        .collect();
    assert!(!ours.is_empty(), "the tree lists this crate: {tree}");
    for line in ours {
        for feature in TEST_FEATURES {
            assert!(
                !line.contains(feature),
                "a plain build turns on {feature}: {line}"
            );
        }
    }
}

/// Only the root manifest names the test-only features: where it defines
/// them, and in the dev-dependency on itself. No workspace crate turns
/// them on for its own build of this one.
#[test]
fn only_the_self_dev_dependency_turns_the_test_features_on() {
    let mut manifests = vec![Path::new(ROOT).join("Cargo.toml")];
    for entry in std::fs::read_dir(Path::new(ROOT).join("crates")).unwrap() {
        let manifest = entry.unwrap().path().join("Cargo.toml");
        if manifest.exists() {
            manifests.push(manifest);
        }
    }
    for manifest in &manifests {
        let text = std::fs::read_to_string(manifest).unwrap();
        for (number, line) in text.lines().enumerate() {
            let code = line.split('#').next().unwrap_or("");
            for feature in TEST_FEATURES {
                if !code.contains(feature) {
                    continue;
                }
                let defines = code.trim_start().starts_with(&format!("{feature} = ["));
                let self_dev = code
                    .trim_start()
                    .starts_with("pipestream-search = { path = \".\"");
                assert!(
                    manifest.ends_with("Cargo.toml")
                        && manifest.parent() == Some(Path::new(ROOT))
                        && (defines || self_dev),
                    "{}:{}: {feature} is named outside its definition and the self \
                     dev-dependency: {line}",
                    manifest.display(),
                    number + 1
                );
            }
        }
    }
}

/// Every cargo build or install the repository runs (Dockerfile, deploy,
/// scripts, CI workflows) that builds the serving binary builds no
/// example, test or bench in the same command, and none turns on all
/// features or a test-only one.
#[test]
fn the_release_build_commands_keep_the_binary_apart() {
    let mut files = vec![Path::new(ROOT).join("Dockerfile")];
    for dir in [
        "deploy",
        "scripts",
        ".forgejo/workflows",
        ".github/workflows",
    ] {
        collect(&Path::new(ROOT).join(dir), &mut files);
    }
    let mut checked = 0;
    for file in &files {
        let Ok(text) = std::fs::read_to_string(file) else {
            continue;
        };
        for (number, command) in cargo_commands(&text) {
            checked += 1;
            let at = format!("{}:{number}: {command}", file.display());
            assert!(!command.contains("--all-features"), "{at}: --all-features");
            for feature in TEST_FEATURES {
                assert!(!command.contains(feature), "{at}: turns on {feature}");
            }
            let words: Vec<&str> = command.split_whitespace().collect();
            let dev = words.iter().any(|w| DEV_TARGETS.contains(w));
            let selects = |w: &&str| w.starts_with("--bin") || DEV_TARGETS.contains(w);
            let builds_bins = words.iter().any(|w| w.starts_with("--bin"))
                || !words.iter().any(selects) && !words.contains(&"--lib");
            assert!(
                !(dev && builds_bins),
                "{at}: builds the binaries in one command with a target that turns on the \
                 test-only features; build them in a command of their own"
            );
        }
    }
    assert!(checked > 0, "no cargo build command was found to check");
}

/// Every file under `dir`.
fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// The `cargo build`, `cargo install` and `cargo run` commands in
/// `text` (also with a `+toolchain` and after `VAR=value` words), with
/// their backslash continuations joined, and the line each starts on.
/// A comment line, and a command named inside a quoted message, are
/// passed over.
fn cargo_commands(text: &str) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    for (start, code) in joined_lines(text) {
        if code.starts_with('#') || code.starts_with("//") {
            continue;
        }
        let mut from = 0;
        while let Some(found) = code[from..].find("cargo") {
            let at = from + found;
            from = at + "cargo".len();
            let before = &code[..at];
            let word_start = before
                .chars()
                .last()
                .is_none_or(|c| c.is_whitespace() || "(;&|".contains(c));
            // Inside a quoted string the command is a message.
            if !word_start || before.matches('"').count() % 2 == 1 {
                continue;
            }
            let end = code[at..]
                .find(['"', ')', ';', '|'])
                .map_or(code.len(), |e| at + e);
            let command = &code[at..end];
            let mut words = command.split_whitespace().skip(1);
            let verb = match words.next() {
                Some(toolchain) if toolchain.starts_with('+') => words.next(),
                other => other,
            };
            if matches!(verb, Some("build" | "install" | "run")) {
                out.push((start, command.trim_end().to_string()));
            }
        }
    }
    out
}

/// The lines of `text` with backslash continuations joined, each with
/// the number of the line it starts on, leading space trimmed.
fn joined_lines(text: &str) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    let mut joined = String::new();
    let mut start = None;
    for (i, line) in text.lines().enumerate() {
        let line = line.trim_end();
        start.get_or_insert(i + 1);
        match line.strip_suffix('\\') {
            Some(head) => {
                joined.push_str(head);
                joined.push(' ');
            }
            None => {
                joined.push_str(line);
                let first = start.take().unwrap_or(i + 1);
                out.push((first, std::mem::take(&mut joined).trim_start().to_string()));
            }
        }
    }
    if let Some(first) = start {
        out.push((first, joined.trim_start().to_string()));
    }
    out
}

#[test]
fn cargo_commands_join_continuations_and_skip_messages() {
    let text = "RUN cargo build --release --bin x \\\n      --example y\n\
                # cargo build --release --examples\n\
                die \"no tool (cargo build --release --examples)\"\n\
                (cd \"$R\" && cargo build --release --locked --bin x)\n\
                cargo +1.98.0 build --examples\n\
                RUSTFLAGS=-Cx cargo build --release\n\
                cargo run --release --example y -- --flag\n\
                echo \"cargo build\"; cargo tree -e features\n";
    assert_eq!(
        cargo_commands(text),
        [
            (
                1,
                "cargo build --release --bin x        --example y".to_string()
            ),
            (5, "cargo build --release --locked --bin x".to_string()),
            (6, "cargo +1.98.0 build --examples".to_string()),
            (7, "cargo build --release".to_string()),
            (8, "cargo run --release --example y -- --flag".to_string()),
        ]
    );
}
