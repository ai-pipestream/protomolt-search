//! The test-only features of this crate (`fork-guard`, `panic-probe`) stay
//! out of the binaries that are built to serve.
//!
//! Both are turned on by the dev-dependency of this crate on itself, and
//! resolver 2 unifies a dev-dependency's features only into a cargo
//! command that builds a target needing it: tests, examples, benches. So a
//! plain `cargo build --release --bin pipestream-search` does not carry
//! them, and a single command that names the binary next to an example
//! does, for the binary too. This file holds every place that sets them
//! and every build command the repository runs to that.

use std::path::{Path, PathBuf};
use std::process::Command;

const TEST_FEATURES: [&str; 2] = ["fork-guard", "panic-probe"];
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

/// The `cargo build` and `cargo install` commands in `text`, with their
/// backslash continuations joined, and the line each starts on. A line
/// that is a comment, or that only names the command in a quoted
/// message, is passed over: the command must start a shell word.
fn cargo_commands(text: &str) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    let lines: Vec<&str> = text.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let start = i;
        let mut joined = String::new();
        loop {
            let line = lines[i].trim_end();
            match line.strip_suffix('\\') {
                Some(head) if i + 1 < lines.len() => {
                    joined.push_str(head);
                    joined.push(' ');
                    i += 1;
                }
                _ => {
                    joined.push_str(line);
                    break;
                }
            }
        }
        i += 1;
        let code = joined.trim_start();
        if code.starts_with('#') || code.starts_with("//") {
            continue;
        }
        for verb in ["cargo build", "cargo install"] {
            if let Some(at) = code.find(verb) {
                let before = code[..at].trim_end();
                // Inside a quoted string the command is a message.
                let quoted = before.matches('"').count() % 2 == 1;
                let starts_word = !quoted
                    && (before.is_empty()
                        || before.ends_with("&&")
                        || before.ends_with('(')
                        || before.ends_with("RUN")
                        || before.ends_with("run:")
                        || before.ends_with(';'));
                if starts_word {
                    let end = code[at..]
                        .find(['"', ')', ';'])
                        .map_or(code.len(), |e| at + e);
                    out.push((start + 1, code[at..end].to_string()));
                }
            }
        }
    }
    out
}

#[test]
fn cargo_commands_join_continuations_and_skip_messages() {
    let text = "RUN cargo build --release --bin x \\\n      --example y\n\
                # cargo build --release --examples\n\
                die \"no tool (cargo build --release --examples)\"\n\
                (cd \"$R\" && cargo build --release --locked --bin x)\n";
    assert_eq!(
        cargo_commands(text),
        [
            (
                1,
                "cargo build --release --bin x        --example y".to_string()
            ),
            (5, "cargo build --release --locked --bin x".to_string()),
        ]
    );
}
