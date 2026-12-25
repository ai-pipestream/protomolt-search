//! A source whose split put the fence up and cannot go on: it takes writes
//! again, and only then.

use super::super::unfinished_tests::Plane;
use super::fence::assert_fenced;
use super::open_row::{
    add_document, add_vector, assert_drains, delete_both_ways, tailed, OpenStream,
};
use super::restart::{before_the_split, stored_source, until_the_completion, Home, Running};
use super::*;
use crate::pb::{CompactShardRequest, DrainNodeRequest, ReportShardRequest};

/// No control plane answers there.
pub(super) const NOWHERE: &str = "http://127.0.0.1:1";

fn fence_on_record(agent: &NodeAgent) -> bool {
    let state = SplitState::load(&agent.split_dir("s0")).unwrap();
    state.expect("the split has a record").fenced
}

/// The stream was open when the fence went up, and the tail of the next tick
/// cannot get past the document that it left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_opens_again_for_the_vector_of_an_older_stream() {
    let dir = directory("older-stream");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (split, mut client) = tailed(&agent, &planned).await;
    let stream = OpenStream::to(&split, ROWS).await;
    let (action, plan) = &planned;
    let stopped = agent.execute_split(action, plan).await.unwrap_err();
    assert!(stopped.contains("is still open"), "{stopped}");
    assert!(split.source.node.ingest_fence().is_some());
    stream.send().await.unwrap();
    let stopped = agent.execute_split(action, plan).await.unwrap_err();
    assert!(stopped.contains("has no vector yet"), "{stopped}");
    assert!(!fence_on_record(&agent));
    add_vector(&mut client, ROWS).await.unwrap();
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The document got in before the fence, and an orderly stop kept it in the
/// log. The split and the vector both wait until it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_source_takes_the_vector_of_a_row_that_a_stop_kept() {
    let dir = directory("kept-open-row");
    stored_source(&dir, Home::Configuration).await;
    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    let planned = planned("a", 1);
    let (mut split, mut client) = tailed(&running.agent, &planned).await;
    split.state.fenced = true;
    split.save().unwrap();
    add_document(&mut client, ROWS).await.unwrap();
    let last = split.source.node.flush_before_exit().await;
    assert_eq!((last.unsealed, last.kept), (1, Ok(())));
    drop(split);
    running.stop().await;

    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    let agent = &running.agent;
    let (action, plan) = &planned;
    let stopped = agent.execute_split(action, plan).await.unwrap_err();
    assert!(stopped.contains("on their way back"), "{stopped}");
    assert!(fence_on_record(agent));
    let mut client = running.client().await;
    let next = add_document(&mut client, ROWS + 1).await;
    assert_fenced(next, "the next row");
    add_vector(&mut client, ROWS).await.unwrap();
    let mut split = opened(agent, &planned).await.unwrap();
    agent.refresh_addresses(&mut split);
    assert_drains(agent, &mut split, ROWS + 1).await;
    drop(split);
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Neither got past a fence, and a node that stopped between the fence's
/// record and the check behind it does not know. No child can follow them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_opens_again_when_its_split_cannot_go_on() {
    for (left, reason) in [("delete", "were deleted"), ("compaction", "was rewritten")] {
        let dir = directory(&format!("opens-again-{left}"));
        stored_source(&dir, Home::Configuration).await;
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let planned = planned("a", 1);
        let (mut split, mut client) = tailed(&running.agent, &planned).await;
        split.state.fenced = true;
        split.save().unwrap();
        match left {
            "delete" => {
                let answers = delete_both_ways(client.clone()).await;
                assert!(answers.iter().all(Result::is_ok), "{answers:?}");
                client.flush(FlushRequest {}).await.unwrap();
            }
            _ => {
                let compact = CompactShardRequest::default();
                client.compact_shard(compact).await.unwrap();
            }
        }
        drop(split);
        running.stop().await;

        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        running.assert_source_is_closed(left).await;
        let (action, plan) = &planned;
        let stopped = running.agent.execute_split(action, plan).await;
        let stopped = stopped.unwrap_err();
        assert!(stopped.contains(reason), "{left}: {stopped}");
        assert!(!fence_on_record(&running.agent), "{left}");
        running.write_to_source().await.expect(left);
        running.stop().await;

        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        running.write_to_source().await.expect("after a restart");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Another control plane, or one that was set back to before the split. It
/// routes to the source as soon as it has a report of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_opens_again_under_a_plane_that_does_not_know_its_split() {
    let dir = directory("forgotten-split");
    let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
    let running = before_the_split(&dir, Home::Configuration, &mut plane).await;
    until_the_completion(&running).await;
    running.stop().await;

    let forgetful = dir.join("forgetful");
    std::fs::create_dir(&forgetful).unwrap();
    let plane = Plane::start(&forgetful, 1, u64::MAX).await;
    let running = Running::start(&dir, Home::Configuration, &plane.addr).await;
    running.agent.register().await.unwrap();
    running.agent.run_once().await.unwrap();
    running.assert_source_is_closed("before its report").await;
    assert_eq!(running.agent.report_all().await, Ok(1));
    running.agent.run_once().await.unwrap();
    assert!(!fence_on_record(&running.agent));
    running.write_to_source().await.unwrap();
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The other copy of the source takes the writes now, and this one has to
/// follow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_is_no_primary_any_more_opens_again() {
    let dir = directory("demoted");
    let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
    let running = before_the_split(&dir, Home::Configuration, &mut plane).await;
    let served = running.agent.served("s0").unwrap();
    until_the_completion(&running).await;
    let other = agent_with(&dir.join("b"), "b", &plane.addr, Vec::new());
    let lease = other.register().await.unwrap();
    let plan = plane.reconcile().await;
    let copy = running.agent.replica_state(&served, &plan).await.unwrap();
    let report = ReportShardRequest {
        node_id: "b".to_string(),
        lease_token: lease.lease_token,
        replica: Some(ShardReplicaState {
            node_id: "b".to_string(),
            role: ShardReplicaRole::Replica as i32,
            addr: "http://b.invalid:2".to_string(),
            ..copy.unwrap()
        }),
        ..Default::default()
    };
    plane.client.report_shard(report).await.unwrap();
    let leaving = DrainNodeRequest {
        node_id: "a".to_string(),
        lease_token: running.agent.lease().unwrap().lease_token,
        ..Default::default()
    };
    plane.client.drain_node(leaving).await.unwrap();
    plane.reconcile().await;
    running.assert_source_is_closed("before the tick").await;
    let stopped = running.agent.run_once().await.unwrap_err();
    assert!(stopped.contains("no primary record"), "{stopped}");
    assert!(!fence_on_record(&running.agent));
    running.write_to_source().await.unwrap();
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Shards of two collections can have one name under one data directory, and
/// each collection's plane counts its actions from one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_split_of_another_collection_is_left_alone() {
    let dir = directory("other-collection");
    let agent = agent_with_a_plan(&dir).await;
    let path = SplitState::path(&agent.split_dir("s0"));
    let state = SplitState {
        fenced: true,
        ..SplitState::load(&agent.split_dir("s0")).unwrap().unwrap()
    };
    state.write(&agent.split_dir("s0")).unwrap();
    let ours = std::fs::read_to_string(&path).unwrap();
    let mut lines: Vec<&str> = ours.lines().collect();
    lines.retain(|line| !line.starts_with("collection = "));
    let theirs = format!("collection = \"another\"\n{}\n", lines.join("\n"));
    std::fs::write(&path, &theirs).unwrap();
    agent.stop();

    let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
    running.write_to_source().await.unwrap();
    let refused = tick(&running.agent).await.unwrap_err();
    assert!(refused.contains("\"another\""), "{refused}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), theirs);
    running.stop().await;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A record that says nothing could be the one of a finished split. An earlier
/// build wrote a line of text about it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_with_an_unreadable_or_older_record_takes_no_write() {
    let (split, retired) = ("s0.split/split.toml", "retired/s0");
    for (record, text, says) in [
        (split, "half a rec", split),
        (retired, "half a rec", retired),
        (
            retired,
            "split by action 3 into \"s0-0\"",
            "was split and is",
        ),
    ] {
        let dir = directory("record-on-disk");
        stored_source(&dir, Home::Configuration).await;
        let path = dir.join("data").join(record);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let refused = running.write_to_source().await.unwrap_err();
        assert!(refused.message().contains(says), "{refused}");
        // Nor is a retired one reported.
        assert_eq!(running.agent.shard_ids().is_empty(), record == retired);
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
