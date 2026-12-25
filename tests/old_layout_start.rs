//! The serving binary over a data directory in the layout from before
//! collection roots: the process ends with the error that lists the
//! moves, before its control plane hears from it and before any listener
//! of its own accepts a connection. A start that went on served the
//! configured shard a split took out of service (its marker unread),
//! reported it to the plane again, and accepted writes into it that no
//! shard serves once the files are moved.
#![cfg(unix)]

#[path = "common/dir.rs"]
mod dir;

use std::net::TcpListener;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use pipestream_search::node_agent::PlacedShard;
use pipestream_search::test_support::{without_core_files, ForkGuarded as _};

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
const LIMIT: Duration = Duration::from_secs(30);

/// A free port on the loopback interface.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The old layout after a split of configured shard s0 into s0-0 and
/// s0-1: the children placed at the top of the data directory, and the
/// marker that takes s0 out of service.
fn old_layout(data_dir: &Path) {
    for child in ["s0-0", "s0-1"] {
        let dir = data_dir.join(child);
        std::fs::create_dir_all(&dir).unwrap();
        PlacedShard {
            shard_id: child.to_string(),
            ..Default::default()
        }
        .write(&dir)
        .unwrap();
    }
    std::fs::create_dir_all(data_dir.join("retired")).unwrap();
    std::fs::write(data_dir.join("retired").join("s0"), "split by action 1\n").unwrap();
}

#[test]
fn the_old_layout_ends_the_process_before_it_listens_or_registers() {
    let scratch = dir::tempdir("old-layout-start");
    let data_dir = scratch.join("data");
    old_layout(&data_dir);
    // The control plane's address: a listener that records whether the
    // node connected to it at all.
    let control = TcpListener::bind("127.0.0.1:0").unwrap();
    control.set_nonblocking(true).unwrap();
    let control_addr = control.local_addr().unwrap();
    let node_port = free_port();
    let log = scratch.join("node.log");
    let mut process = without_core_files(BIN)
        .arg("--role=node")
        .arg(format!("--node-listen=127.0.0.1:{node_port}"))
        .arg(format!("--index={}", scratch.join("s0.tv").display()))
        .arg("--shard-id=s0")
        .arg("--node-id=a")
        .arg(format!("--control-addr=http://{control_addr}"))
        .arg(format!("--data-dir={}", data_dir.display()))
        .arg(format!("--advertise-addr=127.0.0.1:{node_port}"))
        .arg("--vector-field=vector")
        .args([
            "--vector-embedding-model=old-layout-unit-vectors",
            "--vector-embedding-dims=8",
            "--vector-embedding-similarity=dot_product",
            "--vector-embedding-normalize=false",
        ])
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn_guarded()
        .expect("spawn pipestream-search");
    let deadline = Instant::now() + LIMIT;
    let status = loop {
        if let Some(status) = process.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = process.kill();
            let _ = process.wait();
            panic!(
                "the node kept running over the old layout: {}",
                std::fs::read_to_string(&log).unwrap_or_default()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let said = std::fs::read_to_string(&log).unwrap();
    assert!(!status.success(), "the node exited cleanly: {said}");
    assert!(said.contains("old shared layout"), "{status}: {said}");
    for moved in ["s0-0", "s0-1"] {
        let to = data_dir.join("unnamed").join("shards").join(moved);
        let line = format!("mv '{}' '{}'", data_dir.join(moved).display(), to.display());
        assert!(said.contains(&line), "{line:?} in {said}");
    }
    assert!(!said.contains("listening on"), "a listener started: {said}");
    assert!(!said.contains("registered"), "the node registered: {said}");
    assert_eq!(
        control.accept().map(drop).map_err(|e| e.kind()),
        Err(std::io::ErrorKind::WouldBlock),
        "the node connected to its control plane"
    );
    assert!(
        std::net::TcpStream::connect(("127.0.0.1", node_port)).is_err(),
        "the configured shard's port accepts"
    );
    assert!(
        !scratch.join("s0.tv.wal").exists(),
        "the configured shard was opened"
    );
    let _ = std::fs::remove_dir_all(&scratch);
}
