//! What a member that still waits for the group's first snapshot answers to
//! appends: it commits nothing, and it is always seeded.

use super::learner_joins_and_pending_members::pending_member_with_an_advanced_log;
use super::*;
use pipestream_search::pb::storage::{RaftAppendEntriesRequest, RaftLogId};

/// A registered peer tells the member, under the leader's vote and before
/// the member is added, that everything in its log is committed. The leader
/// says the same when the entry that adds the member commits while the
/// transfer begins, in an append without entries.
async fn announce_commit(cluster: &Cluster, listen: std::net::SocketAddr) {
    let vote = raft_kit::current_vote(cluster.leader());
    let mut peer = raft_kit::peer_client(listen, raft_kit::PEER_ID).await;
    let logged = cluster.member().log_entries().unwrap();
    let commit = RaftAppendEntriesRequest {
        header: Some(raft_kit::header(
            &kit::identity(kit::SEED),
            raft_kit::PEER_ID,
            raft_kit::MEMBER_ID,
        )),
        vote: Some(vote),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: logged.last().map(|entry| RaftLogId {
            term: vote.term,
            node_id: vote.node_id,
            index: entry.log_id.index,
        }),
    };
    peer.append_entries(raft_kit::timed(commit)).await.unwrap();
}

/// The entries in the member's log do not apply to its genesis image, so
/// committing them would stop its core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_position_that_arrives_before_the_seed_stops_no_core() {
    let _serial = serial();
    let group = kit::identity(kit::SEED);
    let (cluster, listen) = pending_member_with_an_advanced_log("commit-first", &group).await;
    announce_commit(&cluster, listen).await;

    cluster.add_member().await;
    assert!(!cluster.member().awaiting_snapshot().unwrap());
    let seeded = raft_kit::durable_position(cluster.leader());
    propose_ok(cluster.leader(), &grant_command(&group, 2, 1, "bob")).await;
    raft_kit::wait_applied(cluster.member(), seeded + 1).await;
    assert!(raft_kit::core_running(cluster.member()));
    cluster.shutdown().await;
}

/// The dropped position is not missed: nothing is written after the join,
/// and the member still applies the group's last entry, on the position the
/// leader's heartbeats repeat.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_dropped_a_commit_position_catches_up_without_another_write() {
    let _serial = serial();
    let group = kit::identity(kit::SEED);
    let (cluster, listen) = pending_member_with_an_advanced_log("heartbeat-only", &group).await;
    announce_commit(&cluster, listen).await;

    cluster.add_member().await;
    let last = cluster.leader().metrics().borrow().last_log_index;
    let applied = raft_kit::durable_position(cluster.leader());
    assert_eq!(last, Some(applied), "the join is the group's last entry");
    raft_kit::wait_applied(cluster.member(), applied).await;
    assert_eq!(raft_kit::durable_position(cluster.member()), applied);
    assert_eq!(cluster.leader().metrics().borrow().last_log_index, last);
    cluster.shutdown().await;
}

/// The member's log holds the leader's entries up to the position the join
/// purges to, so the leader's first append matches it. A leader that takes
/// that for an answer sends only entries, and the member waits for a
/// snapshot that never comes while the join reports success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_whose_log_matches_the_leaders_is_still_seeded() {
    let _serial = serial();
    let group = kit::identity(kit::SEED);
    let (cluster, listen) = pending_member_with_an_advanced_log("matching-log", &group).await;
    let applied = raft_kit::durable_position(cluster.leader());
    let vote = raft_kit::current_vote(cluster.leader());
    let mut peer = raft_kit::peer_client(listen, raft_kit::PEER_ID).await;
    raft_kit::append_blanks(
        &mut peer,
        &group,
        raft_kit::PEER_ID,
        raft_kit::MEMBER_ID,
        &vote,
        applied + 1,
    )
    .await
    .unwrap();
    let last = |host: &RaftHost| host.log_entries().unwrap().last().unwrap().log_id;
    assert_eq!(last(cluster.member()), last(cluster.leader()));

    cluster.add_member().await;
    assert!(!cluster.member().awaiting_snapshot().unwrap());
    assert!(raft_kit::published_generation(cluster.member_dir.path()).is_some());
    propose_ok(cluster.leader(), &grant_command(&group, 2, 1, "bob")).await;
    let after = raft_kit::durable_position(cluster.leader());
    raft_kit::wait_applied(cluster.member(), after).await;
    cluster.shutdown().await;
}

/// The leader's log still begins at the group's first entry, so it could
/// serve a new member by entries alone. The join purges it to a snapshot
/// first, and the member is seeded by that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_with_its_whole_log_seeds_a_new_member_by_snapshot() {
    let _serial = serial();
    let group = kit::identity(kit::SEED);
    let policy = kit::policy();
    let mut cluster = Cluster::bootstrap("whole-log", &group, &policy, &kit::limits()).await;
    propose_ok(cluster.leader(), &prepare_command(&group, 1)).await;
    let whole = cluster.leader().log_entries().unwrap();
    assert_eq!(whole.first().map(|entry| entry.log_id.index), Some(0));
    assert!(cluster.leader().metrics().borrow().purged.is_none());

    cluster.start_member().await;
    assert!(cluster.member().awaiting_snapshot().unwrap());
    cluster.add_member().await;
    assert!(!cluster.member().awaiting_snapshot().unwrap());
    assert!(raft_kit::published_generation(cluster.member_dir.path()).is_some());
    let purged = cluster.leader().metrics().borrow().purged;
    assert_eq!(purged, whole.last().map(|entry| entry.log_id));
    cluster.shutdown().await;
}
