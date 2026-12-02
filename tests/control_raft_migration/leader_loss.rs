//! Step 3 of the migration exercise: the leader is lost with a write in
//! flight, and the write's exact retry replays through the healed member.

use std::sync::Arc;
use std::time::{Duration, Instant};

use pipestream_search::document_catalog::{Acceptance, ActiveManagedCatalog};
use pipestream_search::pb::DocumentWriteReceipt;
use pipestream_search::raft::RaftHost;

use super::control_adversarial::raft_kit::{self, Voters};
use super::inflight::{accepted_receipt, behind_retries, with_lease, with_write_parked};
use super::{catalog_write, mark};

/// The write is parked inside its transaction and held there for longer
/// than its lease (`stall`), the leader is cut off while it is parked,
/// and the write commits at sequence 4 and is judged inside its lease:
/// the lease clock is frozen, so the stall cannot age it. The survivors
/// elect; after healing, the exact retry replays the same receipt through
/// the old leader under a forwarded lease. Returns the members that were
/// not cut off and the successor.
pub async fn lose_the_leader_with_a_write_in_flight(
    cluster: &mut Voters,
    leader: u64,
    catalog: &Arc<ActiveManagedCatalog>,
    stall: Duration,
) -> (Vec<u64>, u64) {
    let others: Vec<u64> = cluster
        .nodes()
        .into_iter()
        .filter(|n| *n != leader)
        .collect();
    let inflight = catalog_write(b"doc-inflight", b"op-inflight");
    let old_leader = Arc::new(cluster.take(leader));
    let accepted = with_write_parked(
        Arc::clone(&old_leader),
        Arc::clone(catalog),
        inflight.clone(),
        stall,
        || {
            old_leader.isolate(others.iter().copied());
            for other in &others {
                cluster.host(*other).isolate([leader]);
            }
        },
    )
    .await;
    let receipt = accepted_receipt(accepted);
    assert_eq!(receipt.accepted_sequence, 4);
    let successor = cluster.leader_other_than(leader).await;
    mark(&format!(
        "leader {leader} cut off with a write parked {} ms; the write committed inside its lease on the frozen lease clock; successor {successor}",
        stall.as_millis()
    ));
    old_leader.heal();
    for other in &others {
        cluster.host(*other).heal();
    }
    catch_up_to_the_successor(cluster, &old_leader, successor).await;
    // The replay's forwarded lease must find the member already holding
    // everything in the successor's log, so it grants without waiting on
    // the real-time apply bound. Asserted here directly: a member that is
    // behind would otherwise be absorbed silently by that wait.
    let applied = old_leader
        .metrics()
        .borrow()
        .last_applied
        .map(|id| id.index);
    let successor_last = cluster.host(successor).metrics().borrow().last_log_index;
    assert!(
        applied >= successor_last,
        "the healed member had applied {applied:?} of the successor's {successor_last:?} before the replay"
    );
    let term = old_leader.metrics().borrow().current_term;
    let behind = behind_retries();
    let replay = with_lease(&old_leader, |admission| {
        catalog.accept(admission, &inflight)
    })
    .await
    .unwrap();
    assert_eq!(
        replay,
        Acceptance::Accepted(DocumentWriteReceipt {
            replayed: true,
            ..receipt
        })
    );
    // The replay's lease was forwarded: the member it went through
    // followed the successor before the replay (the catch-up above) and
    // still does after it, in the same term.
    assert_eq!(
        (
            old_leader.believed_leader(),
            old_leader.metrics().borrow().current_term
        ),
        (Some(successor), term),
        "the member the replay went through did not follow the successor throughout"
    );
    // The catch-up above is what lets the forwarded lease grant at once:
    // a replay that had to wait for the member to apply the leader's
    // read position means the catch-up no longer covers it.
    assert_eq!(
        behind_retries(),
        behind,
        "the replay's forwarded lease found the healed member behind the leader's read position"
    );
    let old_leader = Arc::try_unwrap(old_leader)
        .ok()
        .expect("the parked task released the host");
    cluster.insert(leader, old_leader);
    mark("healed: the in-flight write replays through the old leader under a forwarded lease");
    (others, successor)
}

/// Wait until the healed member knows the successor leads and holds
/// everything in the successor's log.
async fn catch_up_to_the_successor(cluster: &Voters, healed: &RaftHost, successor: u64) {
    let position = raft_kit::durable_position(cluster.host(successor));
    healed
        .wait(Some(Duration::from_secs(30)))
        .applied_index_at_least(Some(position), "healed")
        .await
        .unwrap();
    // Applied catch-up alone does not mean the healed member knows the
    // leader yet; the replay forwards to the successor, so wait for that
    // awareness instead of racing the successor's heartbeat. Waiting for
    // the successor specifically (not any leader) keeps the
    // forwarded-lease property the replay asserts.
    let deadline = Instant::now() + Duration::from_secs(10);
    while healed.believed_leader() != Some(successor) {
        assert!(
            Instant::now() < deadline,
            "the healed old leader never learned the successor"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A forwarded lease waits, bounded by the lease interval, for the
    // member to apply the leader's committed position. The successor can
    // commit past `position` while replication to the healed member is
    // still on the library's retry cadence for a member that was
    // unreachable (a fixed 500 ms): wait until the healed member holds
    // everything in the successor's log, reading the target again until
    // it stands still.
    let mut target = cluster.host(successor).metrics().borrow().last_log_index;
    loop {
        healed
            .wait(Some(Duration::from_secs(30)))
            .applied_index_at_least(target, "healed to the successor's last log")
            .await
            .unwrap();
        let again = cluster.host(successor).metrics().borrow().last_log_index;
        if again == target {
            break;
        }
        target = again;
    }
}
