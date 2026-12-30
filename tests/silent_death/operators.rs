//! A cutover, a command and the client of a clustered index give a dead connection up.

use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;

use super::callers::{begins_dead, dir::tempdir, ends};
use super::*;

#[cfg(feature = "raft")]
#[path = "../common/command.rs"]
mod command;
#[path = "../common/cutover.rs"]
mod cutover;
use cutover::Cutover;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cutover_ends() {
    let (_state, line) = begins_dead(&node().await).await;
    let dir = tempdir("silent-death-cutover");
    let cutover = Cutover::prepared_in(&dir, "http");
    ends(cutover.run(&line.addr)).await;
    assert_eq!(line.connections(), 2, "it asks the coordinator once more");
    cutover.has_kept_the_map();
}

#[cfg(feature = "raft")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_command_ends() {
    let (_state, line) = begins_dead(&node().await).await;
    let addr = line.addr.trim_start_matches("http://");
    let args = ["raft-status".to_string(), format!("--addr={addr}")];
    let status = command::status_of(&args, SOON).await;
    let status = status.expect("the command waits for the dead connection");
    assert_eq!(status.code(), Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clustered_index_is_reached_again() {
    let (_state, line) = begins_dead(&node().await).await;
    let index = ClusteredTurboVecBackend::external(&line.addr, 1 << 20).unwrap();
    ends(index.health()).await;
    let next = loop {
        let error = index.health().await.unwrap_err();
        if error.code() != Code::Cancelled {
            break error;
        }
    };
    // It reaches the node, which has no such index.
    assert_eq!(next.code(), Code::Unimplemented, "{next}");
}
