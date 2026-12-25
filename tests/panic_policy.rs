//! The panic policy on the real serving binary: a panic ends the process
//! by abort, after the panic report and the policy notice.
//!
//! The binary has no input that panics it, so the test leads it to a
//! panic through the test-only `panic-probe` feature (Cargo.toml): the
//! test builds of this crate turn it on through the self dev-dependency,
//! and with `PIPESTREAM_PANIC_PROBE` set the binary panics where it opens
//! its shard, on the main thread during its start, the point where its
//! last natural one stood (the open of a shard whose log belonged to
//! another collection, which now fails with an error before it cuts the
//! log). The probe only panics; the policy, the report and the abort are
//! the binary's own. Left to unwind, the panic would end the process
//! with Rust's exit status 101 only because it is on the main thread;
//! under the policy it is an abort like every other, which the signal
//! tells apart from 101. tests/test_features.rs keeps the
//! feature out of the release builds.
#![cfg(unix)]

use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::test_support::{without_core_files, ForkGuarded as _};

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
/// The notice as an operator reads it on standard error: spelled out here,
/// so a reworded notice is a change this test has to be told about.
const NOTICE: &str = "a panic ends the serving process: aborting so the supervisor restarts it";
const LISTENING: &str = "NodeService listening on";
const LIMIT: Duration = Duration::from_secs(30);

/// A node process, killed when it is dropped.
struct Node {
    process: Child,
    log: PathBuf,
}

impl Node {
    /// A node over `index` serving `collection` on a port of the system's
    /// choosing, with its standard error in `log` and the panic probe set,
    /// so the open of its shard panics.
    fn spawn(index: &Path, collection: &str, log: PathBuf) -> Self {
        let process = without_core_files(BIN)
            .env("PIPESTREAM_PANIC_PROBE", "1")
            .arg("--role=node")
            .arg("--node-listen=127.0.0.1:0")
            .arg(format!("--index={}", index.display()))
            .arg(format!("--collection={collection}"))
            .arg("--vector-field=vector")
            .args([
                "--vector-embedding-model=panic-policy-unit-vectors",
                "--vector-embedding-dims=8",
                "--vector-embedding-similarity=dot_product",
                "--vector-embedding-normalize=false",
            ])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn_guarded()
            .expect("spawn pipestream-search");
        Self { process, log }
    }

    fn said(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// The exit of the process, or `None` once what it said satisfies
    /// `until`. Neither within `LIMIT` fails the test.
    fn exit_unless(&mut self, until: impl Fn(&str) -> bool) -> Option<ExitStatus> {
        let deadline = Instant::now() + LIMIT;
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                return Some(status);
            }
            if until(&self.said()) {
                return None;
            }
            assert!(
                Instant::now() < deadline,
                "neither ended nor got there: {}",
                self.said()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// A directory of this test's own, removed when the test ends either way.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("panic-policy-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_panic_in_the_serving_binary_aborts_the_process() {
    let scratch = Scratch::new("open");
    let index = scratch.0.join("shard.tv");
    let mut node = Node::spawn(&index, "first", scratch.0.join("node.log"));
    let status = node.exit_unless(|said| said.contains(LISTENING));
    let stderr = node.said();
    let status =
        status.unwrap_or_else(|| panic!("the node served through the panic probe: {stderr}"));
    assert!(
        stderr.contains("panicked at") && stderr.contains("panic probe: PIPESTREAM_PANIC_PROBE"),
        "the open stops on the probe by panicking: {status}: {stderr}"
    );
    assert_eq!(
        status.signal(),
        Some(libc::SIGABRT),
        "the panic aborts the process, got {status}: {stderr}"
    );
    let report = stderr.find("panicked at").unwrap();
    let notice = stderr
        .find(NOTICE)
        .unwrap_or_else(|| panic!("the abort is announced: {stderr}"));
    assert!(report < notice, "the panic is reported first: {stderr}");
}

/// The statements of `main` in `src`, after its opening line, without
/// comments or blank lines.
fn main_body(src: &str) -> Vec<&str> {
    let lines = src.lines().map(str::trim);
    let body = lines
        .skip_while(|line| !line.starts_with("async fn main()"))
        .skip(1);
    body.filter(|line| !line.is_empty() && !line.starts_with("//"))
        .collect()
}

/// No input is known that panics the console, so this holds its entry
/// point to the policy by reading it: the hook goes in before anything is
/// bound, parsed or spawned, as in the serving binary.
#[test]
fn the_console_installs_the_policy_before_anything_else() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/bin/console.rs");
    let src = std::fs::read_to_string(path).unwrap();
    let body = main_body(&src);
    assert_eq!(
        body.first().copied(),
        Some("pipestream_search::fail_stop::install();"),
        "{path}: main's first statement installs the panic policy"
    );
}

#[test]
fn main_body_skips_comments_and_blank_lines() {
    let src = "fn other() {}\n#[tokio::main]\nasync fn main() {\n    // why\n\n    first();\n    second();\n}\n";
    assert_eq!(main_body(src)[..2], ["first();", "second();"]);
    assert!(main_body("fn main() {}").is_empty());
}
