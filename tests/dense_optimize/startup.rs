//! Server startup against the configured policy path.

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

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
    // A coordinator that starts serving never exits by itself. Reading its
    // stderr to the end blocks until it does, so a watchdog kills it at the
    // bound and that outcome fails here instead of hanging the suite.
    let mut errors = child.stderr.take().unwrap();
    let child = Arc::new(Mutex::new(child));
    let (exited, watch) = mpsc::channel::<()>();
    let watchdog = {
        let child = Arc::clone(&child);
        std::thread::spawn(move || {
            let overran = matches!(
                watch.recv_timeout(Duration::from_secs(30)),
                Err(mpsc::RecvTimeoutError::Timeout)
            );
            if overran {
                let _ = child.lock().unwrap().kill();
            }
            overran
        })
    };
    let mut stderr = String::new();
    errors.read_to_string(&mut stderr).unwrap();
    drop(exited);
    assert!(
        !watchdog.join().unwrap(),
        "the coordinator kept running without its policy file"
    );
    let status = child.lock().unwrap().wait().unwrap();
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains("read dense execution policy") && stderr.contains(path.to_str().unwrap()),
        "{stderr}"
    );
    assert!(!path.exists(), "startup must not create the policy file");
    let _ = std::fs::remove_dir_all(dir);
}
