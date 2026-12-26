//! One test at a time, and each within a time limit.
//!
//! The Raft suites share election windows and listeners, so their tests take
//! turns. A test that waits for something that never comes would hold the
//! suite until the whole run is stopped, and nothing would say which test it
//! was. The limit ends the process then and names the test.

use std::io::Write;
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

/// The time a test has. Each wait that a test bounds is over within two
/// minutes and fails in its own words, so what runs into this has no bound.
const LIMIT: Duration = Duration::from_secs(600);

static TURN: Mutex<()> = Mutex::new(());

/// A test's turn, and its time limit from then on. Both end when it is dropped.
pub struct Turn {
    _turn: MutexGuard<'static, ()>,
    _limit: TimeLimit,
}

/// Wait for this test's turn. A test that failed in its own leaves nothing to
/// repair, so the next one takes over from it.
pub fn serial() -> Turn {
    let turn = TURN.lock().unwrap_or_else(|failed| failed.into_inner());
    Turn {
        _turn: turn,
        _limit: TimeLimit::start(LIMIT),
    }
}

/// Ends the process unless it is dropped in time.
pub struct TimeLimit {
    _running: Sender<()>,
}

impl TimeLimit {
    /// The limit of the test that this thread runs. A thread of its own
    /// watches it: a test that stands still can have taken every thread of
    /// its runtime with it, timers included.
    pub fn start(limit: Duration) -> Self {
        let test = std::thread::current()
            .name()
            .unwrap_or("a test")
            .to_string();
        let (running, ended) = channel();
        std::thread::spawn(move || {
            if ended.recv_timeout(limit) == Err(RecvTimeoutError::Timeout) {
                let said = format!("\n{test} is still not done after {limit:?}; it stands still\n");
                // Past the test harness, which keeps what a test prints until it ends.
                let _ = std::io::stderr().write_all(said.as_bytes());
                std::process::abort();
            }
        });
        Self { _running: running }
    }
}
