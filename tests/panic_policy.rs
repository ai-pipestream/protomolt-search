//! The panic policy on the real serving binary: a panic ends the process
//! by abort, after the panic report and the policy notice.
//!
//! The panic is one the binary reaches with no fault injected: a shard
//! whose log belongs to another collection stops the open. Left to unwind,
//! that panic ends the process with Rust's exit status 101 only because it
//! is on the main thread; the same panic in a request handler would end
//! one task and leave the process serving. Under the policy either one is
//! an abort, which this test tells apart from 101 by the signal.
#![cfg(unix)]

use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use pipestream_search::test_support::ForkGuarded as _;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
const SIGABRT: i32 = 6;
/// What the process says, after the panic report, before it aborts.
const NOTICE: &str = "a panic ends the serving process: aborting so the supervisor restarts it";

/// A node process over `index`, serving `collection`, with its stderr in
/// `log`. The shell only turns core files off for the child it becomes:
/// the abort under test would leave one per run on a host that keeps them.
fn spawn_node(index: &Path, collection: &str, port: u16, log: &Path) -> Child {
    Command::new("sh")
        .args(["-c", "ulimit -c 0 && exec \"$@\"", "sh", BIN])
        .arg("--role=node")
        .arg(format!("--node-listen=127.0.0.1:{port}"))
        .arg(format!("--index={}", index.display()))
        .arg(format!("--collection={collection}"))
        .arg("--vector-field=vector")
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(log).unwrap())
        .spawn_guarded()
        .expect("spawn pipestream-search")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The exit of `child`, or `None` once `limit` has passed with it running.
fn exit_within(child: &mut Child, limit: Duration) -> Option<ExitStatus> {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Run a node until its listener answers, so its log exists under
/// `collection`, then stop it with SIGTERM.
fn serve_once(index: &Path, collection: &str, log: &Path) {
    let port = free_port();
    let mut node = spawn_node(index, collection, port, log);
    let deadline = Instant::now() + Duration::from_secs(30);
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        if let Some(status) = node.try_wait().unwrap() {
            panic!(
                "the first node ended before it served ({status}): {}",
                read(log)
            );
        }
        assert!(Instant::now() < deadline, "the first node never listened");
        std::thread::sleep(Duration::from_millis(20));
    }
    let killed = Command::new("/bin/kill")
        .args(["-TERM", &node.id().to_string()])
        .status_guarded()
        .unwrap();
    assert!(killed.success());
    let status = exit_within(&mut node, Duration::from_secs(30));
    if status.is_none() {
        node.kill().unwrap();
        node.wait().unwrap();
    }
    let status = status.expect("the first node stops on SIGTERM");
    assert!(status.success(), "clean stop, got {status}: {}", read(log));
}

fn read(log: &Path) -> String {
    std::fs::read_to_string(log).unwrap()
}

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("panic-policy-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn a_panic_in_the_serving_binary_aborts_the_process() {
    let dir = scratch("open");
    let index = dir.join("shard.tv");
    serve_once(&index, "first", &dir.join("first.log"));

    let log = dir.join("second.log");
    let mut node = spawn_node(&index, "second", free_port(), &log);
    let status = exit_within(&mut node, Duration::from_secs(30));
    if status.is_none() {
        node.kill().unwrap();
        node.wait().unwrap();
    }
    let stderr = read(&log);
    let status = status.unwrap_or_else(|| {
        panic!("the node went on serving a log of another collection: {stderr}")
    });
    assert!(
        stderr.contains("panicked at") && stderr.contains("belongs to collection \"first\""),
        "the open stops on the other collection's log by panicking: {status}: {stderr}"
    );
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "the panic aborts the process, got {status}: {stderr}"
    );
    let report = stderr.find("panicked at").unwrap();
    let notice = stderr
        .find(NOTICE)
        .unwrap_or_else(|| panic!("the abort is announced: {stderr}"));
    assert!(report < notice, "the panic is reported first: {stderr}");
    std::fs::remove_dir_all(dir).unwrap();
}
