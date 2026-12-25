//! A source whose split put the fence up and cannot go on: it takes writes
//! again, and only then.

use super::super::unfinished_tests::Plane;
use super::open_row::{add_vector, delete_both_ways, tailed, OpenStream};
use super::restart::{before_the_split, stored_source, until_the_completion, Home, Running};
use super::*;
use crate::pb::{CompactShardRequest, DrainNodeRequest, ReportShardRequest};

/// No control plane answers there.
pub(super) const NOWHERE: &str = "http://127.0.0.1:1";

fn fence_on_record(agent: &NodeAgent) -> bool {
    let state = SplitState::load(&agent.split_dir("s0").unwrap()).unwrap();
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

/// It is there, and the link to it leads nowhere that can be read.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_record_cannot_be_reached_takes_no_write() {
    for place in ["splits/s0", "retired/s0"] {
        let dir = directory("record-out-of-reach");
        stored_source(&dir, Home::Configuration).await;
        let path = dir.join("data/unnamed").join(place);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink("s0", &path).unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let refused = running.write_to_source().await.expect_err(place);
        assert!(refused.message().contains(place), "{refused}");
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// A record that cannot be read could be the one of a finished split. A marker
/// says so by being there, whatever is in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_with_an_unreadable_or_older_record_takes_no_write() {
    let (split, retired) = ("splits/s0/split.toml", "retired/s0");
    let records: [(&str, &[u8], &str); 4] = [
        (split, b"half a rec", "half a rec"),
        (retired, b"\xff", "read split marker"),
        (retired, b"", "taken out of service"),
        (retired, b"split by action 3\n", "split by action 3, marker"),
    ];
    for (record, bytes, says) in records {
        let dir = directory("record-on-disk");
        stored_source(&dir, Home::Configuration).await;
        let path = dir.join("data/unnamed").join(record);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        let refused = running.write_to_source().await.unwrap_err();
        assert!(refused.message().contains(says), "{refused}");
        // Nor is a retired one reported.
        assert_eq!(running.agent.shard_ids().is_empty(), record == retired);
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
