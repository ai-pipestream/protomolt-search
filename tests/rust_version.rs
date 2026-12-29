//! One Rust version builds the repository everywhere: that of
//! `rust-toolchain.toml`. A workflow or an image that names another one would
//! lint and test with other rules than the machine that the change was made on.

use std::fs;
use std::path::{Path, PathBuf};

/// Where a build names its version, by the words before it.
const NAMED_AFTER: [&str; 4] = [
    "rustup toolchain install ",
    "rustup default ",
    "cargo +",
    "FROM rust:",
];

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The version in `rust-toolchain.toml`.
fn channel() -> String {
    let file = read(&root().join("rust-toolchain.toml"));
    let mut lines = file.lines().filter_map(|line| line.split_once('='));
    let (_, version) = lines.find(|(key, _)| key.trim() == "channel").unwrap();
    version.trim().trim_matches('"').to_string()
}

/// The versions that `text` names, with the number of each line.
fn versions(text: &str) -> Vec<(usize, String)> {
    let of_line = |(at, line): (usize, &str)| {
        let named = NAMED_AFTER.map(|before| {
            let (_, rest) = line.split_once(before)?;
            let ends = |c: char| !(c.is_ascii_alphanumeric() || c == '.');
            let version = rest.split(ends).next().unwrap_or_default();
            Some((at + 1, version.to_string()))
        });
        named.into_iter().flatten()
    };
    text.lines().enumerate().flat_map(of_line).collect()
}

fn workflows() -> Vec<PathBuf> {
    let folders = [".forgejo/workflows", ".github/workflows"].map(|it| root().join(it));
    let files = folders.iter().flat_map(|folder| {
        fs::read_dir(folder).unwrap_or_else(|e| panic!("{}: {e}", folder.display()))
    });
    files.map(|file| file.unwrap().path()).collect()
}

#[test]
fn every_build_names_the_version_of_the_toolchain_file() {
    let channel = channel();
    let mut files = workflows();
    files.push(root().join("Dockerfile"));
    let mut named = 0;
    for file in files {
        for (line, version) in versions(&read(&file)) {
            named += 1;
            assert_eq!(version, channel, "{}:{line}", file.display());
        }
    }
    // Four jobs of Forgejo and two of GitHub name it twice each, the image once.
    assert!(named >= 13, "{named} places name a Rust version");
}

#[test]
fn a_version_is_read_from_each_place_that_can_name_one() {
    let text = "RUN true\nrustup toolchain install 1.2.3 --profile minimal\n  rustup default 4.5\n\
                cargo +nightly test\nFROM rust:1-bookworm AS build\n";
    let expected = [(2, "1.2.3"), (3, "4.5"), (4, "nightly"), (5, "1")];
    assert_eq!(
        versions(text),
        expected.map(|(line, version)| (line, version.to_string()))
    );
}
