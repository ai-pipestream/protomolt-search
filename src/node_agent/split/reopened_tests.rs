//! A source whose split put the fence up and cannot go on: it takes writes
//! again, and only then.

use super::super::unfinished_tests::Plane;
use super::fence::assert_fenced;
use super::open_row::{
    add_document, add_vector, assert_drains, delete_both_ways, key_of, tailed, vector, Client,
    OpenStream,
};
use super::restart::{before_the_split, stored_source, until_the_completion, Home, Running};
use super::*;
use crate::node_agent::moves_tests::lose;
use crate::pb::{CompactShardRequest, ReportShardRequest};
use crate::replication::ReplicaCursor;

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

/// The stream sends nothing and does not end. The fence holds off what other
/// clients send, so it comes off for a tick, and goes up again after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_opens_for_every_other_tick_while_a_stream_stays_open() {
    let dir = directory("endless-stream");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (split, client) = tailed(&agent, &planned).await;
    let (action, plan) = &planned;
    let node = split.source.node.clone();
    let stream = OpenStream::to(&split, ROWS).await;
    for says in ["is still open", "takes other writes", "is still open"] {
        let waits = agent.execute_split(action, plan).await.unwrap_err();
        assert!(waits.contains(says), "{says}: {waits}");
        let closed = says == "is still open";
        assert_eq!(node.ingest_fence().is_some(), closed, "{waits}");
        assert_eq!(fence_on_record(&agent), closed, "{waits}");
    }
    agent.execute_split(action, plan).await.unwrap_err();
    for answer in delete_both_ways(client).await {
        answer.unwrap();
    }
    let stopped = agent.execute_split(action, plan).await.unwrap_err();
    assert!(stopped.contains("source has deletes"), "{stopped}");
    drop(stream);
    agent.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// What came while the source was open is in the log, and what still comes
/// when it closes again holds the drain up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_gets_every_row_that_came_between_two_fences() {
    let dir = directory("between-fences");
    let agent = agent_over(&dir, source(&dir).await);
    let planned = planned("a", 1);
    let (split, mut client) = tailed(&agent, &planned).await;
    let (action, plan) = &planned;
    let stream = OpenStream::to(&split, ROWS).await;
    for _tick in ["it closes the source", "it opens it again"] {
        agent.execute_split(action, plan).await.unwrap_err();
    }
    assert_eq!(split.source.node.ingest_fence(), None);
    stream.send().await.unwrap();
    add_vector(&mut client, ROWS).await.unwrap();
    let late = OpenStream::to(&split, ROWS + 1).await;
    let waits = agent.execute_split(action, plan).await.unwrap_err();
    assert!(waits.contains("is still open"), "{waits}");
    late.send().await.unwrap();
    let waits = agent.execute_split(action, plan).await.unwrap_err();
    assert!(waits.contains("has no vector yet"), "{waits}");
    add_vector(&mut client, ROWS + 1).await.unwrap();
    let mut split = opened(&agent, &planned).await.unwrap();
    assert_drains(&agent, &mut split, ROWS + 2).await;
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

/// The document got in before the fence, a stop kept it, and another node is
/// the primary since. Its vector comes from there, and not from the client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_gets_the_vector_of_a_row_that_a_stop_kept_from_its_primary() {
    let dir = directory("kept-open-copy");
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
    let (_, mut plan) = planned.clone();
    plan.replicas[0].role = ShardReplicaRole::Replica as i32;
    running.agent.settle_splits(&plan).await.unwrap();
    let mut client = running.client().await;
    let sent = keyed(vec![vector(ROWS)], &[key_of(ROWS)]);
    let refused = client.add_vectors(sent).await.map(|_| ());
    assert_fenced(refused, "the client's vector");
    let primary = source(&dir.join("b")).await;
    let mut there = NodeServiceClient::connect(primary.addr.clone())
        .await
        .unwrap();
    add_document(&mut there, ROWS).await.unwrap();
    add_vector(&mut there, ROWS).await.unwrap();
    let cursor = ReplicaCursor {
        primary: primary.addr.clone(),
        replica: running.agent.shard_addr("s0").unwrap(),
        ..Default::default()
    };
    crate::replication::sync_once(&cursor).await.unwrap();
    let copy = node_health(&cursor.replica, Default::default())
        .await
        .unwrap();
    assert_eq!(
        (copy.num_vectors, copy.document_slots),
        (ROWS + 1, ROWS + 1)
    );
    running.assert_source_is_closed("as a copy").await;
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
        running.plane_heard_of_the_source();
        running.write_to_source().await.expect(left);
        running.stop().await;

        let running = Running::start(&dir, Home::Configuration, NOWHERE).await;
        running.plane_heard_of_the_source();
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

/// Node b has every row of the source, and becomes the primary while the plane
/// has lost node a.
async fn hand_over(running: &Running, plane: &mut Plane, dir: &Path) -> (NodeAgent, Client) {
    let held = source(&dir.join("b")).await;
    let mut client = NodeServiceClient::connect(held.addr.clone()).await.unwrap();
    add_document(&mut client, ROWS).await.unwrap();
    add_vector(&mut client, ROWS).await.unwrap();
    let other = agent_with(&dir.join("b"), "b", &plane.addr, vec![held]);
    let lease = other.register().await.unwrap();
    let copy = other.served("s0").unwrap();
    let copy = other.replica_state(&copy, &ClusterPlan::default()).await;
    let report = ReportShardRequest {
        node_id: "b".to_string(),
        lease_token: lease.lease_token,
        number: other.turn().await.next_number(),
        replica: Some(ShardReplicaState {
            role: ShardReplicaRole::Replica as i32,
            ..copy.unwrap().unwrap()
        }),
        ..Default::default()
    };
    plane.client.report_shard(report).await.unwrap();
    lose(&plane.clock, &running.agent, &[&other]).await;
    // b's rows are its own log, not a copy of a's: the plane cannot show
    // that b holds what a acknowledged, so the hand-over is forced.
    plane.force_primary("s0", "b").await;
    running.agent.register().await.unwrap();
    plane.reconcile().await;
    other.renew().await.unwrap();
    (other, client)
}

/// A client that still writes to it would get a yes for a row that the new
/// primary never gets. The primary's own rows go in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_is_no_primary_any_more_follows_the_new_one_alone() {
    for home in [Home::Configuration, Home::Placed] {
        let dir = directory(&format!("demoted-{home:?}"));
        let mut plane = Plane::start(&dir, 1, ROWS - 1).await;
        let running = before_the_split(&dir, home, &mut plane).await;
        until_the_completion(&running).await;
        let (other, mut primary) = hand_over(&running, &mut plane, &dir).await;
        // The plane has taken the split back. The agent would follow the new primary
        // with a placed shard, but this one has been the primary.
        let ran = running.agent.run_once().await;
        match home {
            Home::Configuration => ran.unwrap(),
            Home::Placed => {
                let failed = ran.unwrap_err();
                assert!(failed.contains("needs its image"), "{failed}");
            }
        }
        running.assert_source_is_closed("after the tick").await;

        add_document(&mut primary, ROWS + 1).await.unwrap();
        add_vector(&mut primary, ROWS + 1).await.unwrap();
        let answers = delete_both_ways(primary.clone()).await;
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        let (from, to) = (other.shard_addr("s0"), running.agent.shard_addr("s0"));
        let (from, to) = (from.unwrap(), to.unwrap());
        // Here the log of the new one goes back to the first row.
        let cursor = ReplicaCursor {
            primary: from.clone(),
            replica: to.clone(),
            ..Default::default()
        };
        // In the turn the copy follows in, as its agent's catch-up does.
        let turn = running.agent.served("s0").unwrap().node.follow_turn();
        let keepalive = Default::default();
        crate::replication::sync_once_within(&cursor, keepalive, turn)
            .await
            .unwrap();
        let [from, to] = [
            node_health(&from, Default::default()).await,
            node_health(&to, Default::default()).await,
        ]
        .map(Result::unwrap);
        assert_eq!((from.num_vectors, from.deleted_docs), (ROWS + 2, 2));
        assert_eq!((to.num_vectors, to.deleted_docs), (ROWS + 2, 2), "{home:?}");
        running.assert_source_is_closed("while it follows").await;
        assert!(fence_on_record(&running.agent));
        other.stop();
        running.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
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
