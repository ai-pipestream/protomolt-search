//! The turns and the time limit of the Raft suites' tests
//! (`control_adversarial/turns.rs`).

#[path = "control_adversarial/turns.rs"]
mod turns;

use std::process::Command;
use std::time::Duration;

/// Set for the process in which the test below stands still.
const STANDS_STILL: &str = "TURNS_TEST_STANDS_STILL";

#[test]
fn a_test_that_stands_still_ends_its_process_and_is_named() {
    if std::env::var_os(STANDS_STILL).is_some() {
        let _limit = turns::TimeLimit::start(Duration::from_millis(50));
        loop {
            std::thread::park();
        }
    }
    let name = "a_test_that_stands_still_ends_its_process_and_is_named";
    let still = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env(STANDS_STILL, "1")
        .output()
        .unwrap();
    assert!(!still.status.success());
    let said = String::from_utf8(still.stderr).unwrap();
    let named = format!("{name} is still not done after 50ms");
    assert!(said.contains(&named), "{said}");
}

#[test]
fn a_failed_test_passes_its_turn_on() {
    let failed = std::thread::spawn(|| {
        let _turn = turns::serial();
        panic!("a test that fails in its turn");
    });
    assert!(failed.join().is_err());
    let _turn = turns::serial();
}
