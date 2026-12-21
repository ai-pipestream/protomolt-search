//! A panic while the shard write lock is held, in a process under the
//! serving binary's panic policy.

use std::os::unix::process::ExitStatusExt as _;
use std::process::Command;

use super::*;
use crate::pb::node_service_server::NodeService as _;
use crate::test_support::ForkGuarded as _;

/// Names the parent to the child this test runs itself in.
const CHILD_OF: &str = "PSEARCH_TEST_PANIC_UNDER_SHARD_LOCK";
const TEST: &str =
    "node::tests::panic_under_lock_tests::a_panic_under_the_shard_write_lock_ends_the_process";
const FORCED: &str = "forced under the shard write lock";
const SURVIVED: &str = "the process outlived the panic";

/// What the serving binary does first, then a task that panics holding
/// the shard write lock. A process the panic leaves running asks the same
/// shard for its health and says what both came to.
fn panic_under_the_policy() {
    crate::fail_stop::install();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let node = NodeServiceImpl::new(None, NodeConfig::default());
        let state = node.state.clone();
        let panicked = tokio::spawn(async move {
            let _held = write_shard(&state);
            panic!("{FORCED}");
        })
        .await;
        let later = tokio::spawn(async move {
            let health = node.health(tonic::Request::new(Default::default())).await;
            health.map(|_| ())
        })
        .await;
        println!("{SURVIVED}: the task ended {panicked:?}, a later health call {later:?}");
    });
}

/// Without the policy the runtime catches the panic, the lock stays
/// poisoned, and every later call on the shard panics in a process that
/// still listens. Under it the first panic is the end of the process: the
/// abort comes before any unwinding, so nothing ever sees the poison.
#[test]
fn a_panic_under_the_shard_write_lock_ends_the_process() {
    let parent = std::os::unix::process::parent_id().to_string();
    if std::env::var(CHILD_OF).is_ok_and(|spawned_by| spawned_by == parent) {
        panic_under_the_policy();
        return;
    }
    // The shell only turns core files off for the test it becomes.
    let output = Command::new("sh")
        .args(["-c", "ulimit -c 0 && exec \"$@\"", "sh"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD_OF, std::process::id().to_string())
        .output_guarded()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let said = format!("{}\n{stdout}\n{stderr}", output.status);
    assert!(!stdout.contains(SURVIVED), "{said}");
    assert_eq!(output.status.signal(), Some(libc::SIGABRT), "{said}");
    let report = stderr.find(FORCED).expect(&said);
    let notice = stderr.find(crate::fail_stop::NOTICE).expect(&said);
    assert!(report < notice, "the panic is reported first: {said}");
}
