//! A join on a leader that is deposed while it seeds or while its learner
//! catches up refuses by name at once. A purge the library deferred while
//! the member led, and the learner's catch-up, would otherwise never end
//! there; the seed snapshot would end once its build landed. Each test
//! holds the join at a gate, deposes the leader meanwhile, and only then
//! lets the gate go.

use super::*;
use crate::raft::reasons::LEASE_NOT_LEADER;
use crate::raft::state_machine::AsyncSnapshotGate;
use std::future::Future;

/// Depose `leader`: cut it from the other voters until they elect a
/// successor, then heal so that the old leader hears the successor before
/// the other voters hear it. The successor's later-term append makes the
/// old leader step down and keeps it following. Had the old leader learned
/// that term from an answer to its own call instead, its election timer
/// would start while the successor's replication to it still backs off,
/// and its election could depose the successor. Returns the successor once
/// every voter holds the successor's last entry.
async fn depose(cluster: &Cluster, leader: NodeId) -> NodeId {
    let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|n| *n != leader).collect();
    cluster.host(leader).isolate(others.iter().copied());
    for other in &others {
        cluster.host(*other).isolate([leader]);
    }
    let successor = cluster.leader_other_than(leader).await;
    // The old leader still cuts the others both ways while they turn deaf
    // to it; healed, it hears them and they still refuse what it sends.
    for other in &others {
        cluster.host(*other).heal();
        cluster.host(*other).isolate_inbound([leader]);
    }
    cluster.host(leader).heal();
    cluster
        .host(successor)
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| {
                metrics.state == openraft::ServerState::Leader
                    && [1, 2, 3]
                        .into_iter()
                        .filter(|voter| *voter != successor)
                        .all(|voter| replicated(metrics, voter) == metrics.last_log_index)
            },
            "every voter holds the successor's last entry",
        )
        .await
        .unwrap();
    for other in &others {
        cluster.host(*other).heal();
    }
    successor
}

/// Drive `join` until `reached` resolves; a join that ends first, or a
/// gate not reached inside 30 s, fails the test by name.
async fn until_gate<J: Future<Output = Result<(), tonic::Status>>>(
    join: std::pin::Pin<&mut J>,
    reached: impl Future<Output = ()>,
    gate: &str,
) {
    tokio::select! {
        outcome = join => panic!("the join ended before the {gate} gate: {outcome:?}"),
        reached = tokio::time::timeout(Duration::from_secs(30), reached) => {
            reached.unwrap_or_else(|_| panic!("the {gate} gate was not reached inside 30 s"))
        }
    }
}

/// The refusal a deposed leader answers once its join is let go.
async fn refusal<J: Future<Output = Result<(), tonic::Status>>>(join: J) -> tonic::Status {
    let error = tokio::time::timeout(Duration::from_secs(30), join)
        .await
        .expect("the deposed leader answered inside 30 s")
        .unwrap_err();
    assert_reason(&error, Code::Unavailable, LEASE_NOT_LEADER);
    error
}

/// Whether `host`'s current membership lists `node` as a learner.
fn lists_learner(host: &RaftHost, node: NodeId) -> bool {
    host.metrics()
        .borrow()
        .membership_config
        .membership()
        .learner_ids()
        .any(|id| id == node)
}

/// The position the leader's replication to `to` has matched, by index.
fn replicated(
    metrics: &openraft::RaftMetrics<NodeId, openraft::BasicNode>,
    to: NodeId,
) -> Option<u64> {
    let matching = metrics.replication.as_ref()?.get(&to).copied().flatten();
    matching.map(|id| id.index)
}

/// Hold the leader's replication to learner `node` in flight: cut the
/// learner off while two entries commit on the voters, then pause the
/// leader's next read from the first entry the learner lacks. Only that
/// replication reads from there; it stays in flight while paused.
async fn hold_replication(
    cluster: &mut Cluster,
    leader: NodeId,
    node: NodeId,
) -> Arc<AsyncSnapshotGate> {
    let caught_up = cluster
        .host(leader)
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| replicated(metrics, node) == metrics.last_log_index,
            "the learner holds the leader's last entry",
        )
        .await
        .unwrap();
    let held = caught_up.last_log_index.unwrap();
    cluster.host(leader).isolate([node]);
    cluster.propose_prepare("phone-b").await;
    let last = cluster.propose_prepare("phone-c").await;
    cluster
        .host(leader)
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| {
                [1, 2, 3]
                    .into_iter()
                    .all(|voter| replicated(metrics, voter) >= Some(last))
            },
            "every voter holds the last entry",
        )
        .await
        .unwrap();
    let read = cluster.host(leader).arm_log_read_gate(held + 1);
    tokio::time::timeout(Duration::from_secs(30), read.reached())
        .await
        .expect("the replication to the learner read again inside 30 s");
    read
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_deposed_while_its_seed_purge_is_deferred_refuses_by_name() {
    let mut cluster = three_voters("deposed-purge").await;
    cluster.join(4).await;
    let leader = cluster.leader().await;
    let read = hold_replication(&mut cluster, leader, 4).await;
    let addr = cluster.host(4).advertised_addr().unwrap().to_string();
    let purge = cluster.host(leader).arm_seed_purge_gate();
    // A repeated join for learner 4 seeds again: the purge to its fresh
    // snapshot is asked for while this member leads and is deferred, since
    // the held replication still reads entries below the snapshot.
    let mut join = Box::pin(cluster.host(leader).add_learner(4, &addr));
    until_gate(join.as_mut(), purge.reached(), "seed purge").await;
    depose(&cluster, leader).await;
    cluster
        .host(leader)
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| metrics.state != openraft::ServerState::Leader,
            "the old leader steps down",
        )
        .await
        .unwrap();
    purge.release();
    let error = refusal(join).await;
    assert!(
        error
            .message()
            .contains("stopped leading while waiting for seed purge"),
        "{error}"
    );
    // The purge was never taken up: the wait could not have ended.
    let metrics = cluster.host(leader).metrics().borrow().clone();
    assert!(metrics.purged < metrics.snapshot, "{metrics:?}");
    read.release();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_deposed_while_its_seed_waits_for_the_snapshot_refuses_by_name() {
    let mut cluster = three_voters("deposed-seed").await;
    // A write past the last seed, so the join's seed needs a fresh build.
    cluster.propose_prepare("phone-b").await;
    let leader = cluster.leader().await;
    let build = cluster.host(leader).arm_snapshot_build_gate();
    // The seed refuses before it dials the learner, so no learner runs:
    // node 4 is registered, its address is never used.
    let mut join = Box::pin(cluster.host(leader).add_learner(4, "127.0.0.1:9"));
    until_gate(join.as_mut(), build.reached(), "seed build").await;
    let successor = depose(&cluster, leader).await;
    // The build is still held, so only the refusal can end the wait.
    let error = refusal(join).await;
    assert!(
        error
            .message()
            .contains("stopped leading while waiting for seed snapshot"),
        "{error}"
    );
    build.release();
    // Refused before the membership entry: the group has no learner.
    assert!(!lists_learner(cluster.host(successor), 4));
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_deposed_while_its_learner_catches_up_refuses_by_name_and_keeps_the_learner() {
    let cluster = three_voters("deposed-catch-up").await;
    let leader = cluster.leader().await;
    let dir = Directory::new("deposed-catch-up-4");
    RaftHost::prepare_member(&dir.0, &cluster.group, 4, &policy(), &limits()).unwrap();
    let member = RaftHost::start_member(
        &dir.0,
        &cluster.group,
        4,
        &cluster_config(),
        transport(4, &cluster.directory),
    )
    .await
    .unwrap();
    let addr = member.advertised_addr().unwrap().to_string();
    // The learner cannot catch up while its seed install is parked.
    let install = member.arm_snapshot_install_gate();
    let mut join = Box::pin(cluster.host(leader).add_learner(4, &addr));
    until_gate(join.as_mut(), install.reached(), "learner install").await;
    // The learner learns the successor's term too: it refuses what the old
    // leader sends until the deposition is done, so the old leader cannot
    // learn that term from its answer.
    member.isolate_inbound([leader]);
    // The entry that adds the learner is committed and applied on the
    // leader: the join is past its write, in the catch-up wait.
    cluster
        .host(leader)
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| {
                let membership = &metrics.membership_config;
                membership.membership().learner_ids().any(|id| id == 4)
                    && metrics.last_applied >= *membership.log_id()
            },
            "the learner's membership entry applied on the leader",
        )
        .await
        .unwrap();
    let successor = depose(&cluster, leader).await;
    let mut chosen = cluster.host(successor).metrics().borrow().vote;
    member.heal();
    let error = refusal(join).await;
    assert!(
        error.message().contains("learner caught up")
            && error
                .message()
                .contains("learner 4 stays in the membership"),
        "{error}"
    );
    install.release();
    // The learner stays in the membership, and a repeat on the leader the
    // refusal names seeds it. A leader stalled past the election timeout
    // can still be deposed while it seeds; it refuses by name, and the
    // repeat goes to the next leader, at most three times.
    assert!(lists_learner(cluster.host(successor), 4));
    let mut target = successor;
    for refused in 0.. {
        let Err(error) = cluster.host(target).add_learner(4, &addr).await else {
            eprintln!("the repeat was refused {refused} times as not the leader");
            break;
        };
        // Only a real deposition may refuse: the target's vote moved on.
        assert_reason(&error, Code::Unavailable, LEASE_NOT_LEADER);
        let now = cluster.host(target).metrics().borrow().vote;
        assert_ne!(now, chosen, "refused while still leading: {error}");
        assert!(refused < 3, "refused {} times: {error}", refused + 1);
        eprintln!("the repeat on {target} was refused: {error}");
        target = cluster.leader().await;
        chosen = cluster.host(target).metrics().borrow().vote;
    }
    assert!(!member.awaiting_snapshot().unwrap());
    member.shutdown().await.unwrap();
    cluster.shutdown().await;
}
