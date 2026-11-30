//! Server startup against the configured policy path.

use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");

#[test]
fn a_missing_policy_file_fails_coordinator_startup_by_name() {
    let dir = std::env::temp_dir().join(format!("dense-opt-startup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("policy.binpb");
    let mut child = Command::new(BIN)
        .args([
            "--role=coordinator",
            "--coord-listen=127.0.0.1:0",
            "--nodes=127.0.0.1:9",
            &format!("--dense-execution-policy={}", path.display()),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn pipestream-search");
    // A coordinator that starts serving never exits by itself; bound the
    // wait so that outcome fails here instead of hanging the suite.
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        match child.try_wait().unwrap() {
            Some(status) => break status,
            None if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            None => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the coordinator kept running without its policy file");
            }
        }
    };
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains("read dense execution policy") && stderr.contains(path.to_str().unwrap()),
        "{stderr}"
    );
    assert!(!path.exists(), "startup must not create the policy file");
    let _ = std::fs::remove_dir_all(dir);
}
