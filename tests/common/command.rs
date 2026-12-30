//! The program as an operator starts it for one command.

use std::process::{Command, ExitStatus, Stdio};
use std::time::Duration;

use pipestream_search::test_support::ForkGuarded;

/// How the program ends with `args`, or nothing if it has not after `limit`.
pub async fn status_of(args: &[String], limit: Duration) -> Option<ExitStatus> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pipestream-search"));
    command.args(args);
    for (key, _) in std::env::vars() {
        if key.starts_with("PIPESTREAM_SEARCH_") {
            command.env_remove(key);
        }
    }
    command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = command.spawn_guarded().unwrap();
    let ended = async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let ended = tokio::time::timeout(limit, ended).await;
    if ended.is_err() {
        child.kill().unwrap();
        child.wait().unwrap();
    }
    ended.ok()
}
