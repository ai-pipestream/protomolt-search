//! A join on a leader that is deposed while it seeds or while its learner
//! catches up: none of those waits can end on a member that no longer
//! leads, so `add_learner` refuses by name at once instead of waiting out
//! its window. Each test holds the join at a gate, deposes the leader
//! meanwhile, and only then lets the gate go.

use super::*;
use crate::raft::reasons::LEASE_NOT_LEADER;

/// Depose `leader`: cut it from the other voters until they elect a
/// successor, then heal, so the successor's next message carries the later
/// term the old leader steps down on. Returns the successor.
async fn depose(cluster: &Cluster, leader: NodeId) -> NodeId {
    let others: Vec<NodeId> = [1, 2, 3].into_iter().filter(|n| *n != leader).collect();
    cluster.host(leader).isolate(others.iter().copied());
    for other in &others {
        cluster.host(*other).isolate([leader]);
    }
    let successor = cluster.leader_other_than(leader).await;
    for host in cluster.hosts.values() {
        host.heal();
    }
    successor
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_deposed_while_its_seed_waits_for_the_snapshot_refuses_by_name() {
    let mut cluster = three_voters("deposed-seed").await;
    // A write past the last seed, so the join's seed needs a fresh build.
    cluster.propose_prepare("phone-b").await;
    let leader = cluster.leader().await;
    let build = cluster.host(leader).arm_snapshot_build_gate();
    // The seed refuses before it dials the learner, so no learner runs:
    // node 4 is registered, its address is never used.
    let (joined, successor) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            cluster.host(leader).add_learner(4, "127.0.0.1:9"),
        ),
        async {
            // The seed's own build is parked: the seed is in its wait.
            build.reached().await;
            depose(&cluster, leader).await
        }
    );
    let error = joined
        .expect("the deposed leader answered inside 30 s")
        .unwrap_err();
    assert_reason(&error, Code::Unavailable, LEASE_NOT_LEADER);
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
    let (joined, successor) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            cluster.host(leader).add_learner(4, &addr),
        ),
        async {
            install.reached().await;
            // The entry that adds the learner is committed and applied on
            // the leader: the join is past its write, in the catch-up wait.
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
            depose(&cluster, leader).await
        }
    );
    let error = joined
        .expect("the deposed leader answered inside 30 s")
        .unwrap_err();
    assert_reason(&error, Code::Unavailable, LEASE_NOT_LEADER);
    assert!(
        error.message().contains("learner caught up")
            && error
                .message()
                .contains("learner 4 stays in the membership"),
        "{error}"
    );
    install.release();
    // The learner stays in the membership, and the repeat the refusal
    // names, on the successor, seeds it.
    assert!(lists_learner(cluster.host(successor), 4));
    cluster.host(successor).add_learner(4, &addr).await.unwrap();
    assert!(!member.awaiting_snapshot().unwrap());
    member.shutdown().await.unwrap();
    cluster.shutdown().await;
}
