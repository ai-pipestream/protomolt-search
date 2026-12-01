//! Writes in the migration exercise, on leases the test's clock decides.
//!
//! The exercise runs every member's admission leases on a frozen
//! fault-injection clock ([`freeze_leases`]), so whether a commit lands
//! inside its lease never depends on how fast the host is: every write is
//! judged inside its lease, by construction, and the exercise requires
//! `Accepted`. Lease expiry itself is proven against the real clock in the
//! admission suites. Events the test orders against a write in flight are
//! ordered with the catalog's precommit gate, not with sleeps.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pipestream_search::document_catalog::{Acceptance, ActiveManagedCatalog};
use pipestream_search::pb::{AcceptDocumentRequest, DocumentWriteReceipt};
use pipestream_search::raft::reasons::{
    reason_of, LEASE_LEADER_UNREACHABLE, LEASE_NO_LINEARIZABLE_READ, LEASE_READ_POSITION_BEHIND,
};
use pipestream_search::raft::RaftHost;
use pipestream_search::source_authority::{LeasedAdmission, SourceAdmission};
use tonic::Status;

use super::control_adversarial::raft_kit::Voters;
use super::mark;

/// Bound on waits for an event the test itself causes. Reaching it is a
/// failure by name, never a slow pass.
const EVENT_CEILING: Duration = Duration::from_secs(30);

/// Put every member's leases on a frozen clock. Members started later
/// (a replacement, a cold restart) are frozen by calling this again.
pub fn freeze_leases(voters: &Voters) {
    for node in voters.nodes() {
        voters.host(node).arm_lease_clock();
    }
}

/// Pause between lease attempts refused because the host was too slow.
const LEASE_RETRY: Duration = Duration::from_millis(50);

/// Lease attempts retried in this run, printed with the run's evidence:
/// an unloaded run reports 0, so a lease that is always refused once and
/// then granted shows up as a count instead of passing silently.
static LEASE_RETRIES: AtomicUsize = AtomicUsize::new(0);

/// The part of [`LEASE_RETRIES`] refused with `lease.read_position_behind`:
/// counted apart, because a step that first waits for the member to
/// catch up must see none.
static BEHIND_RETRIES: AtomicUsize = AtomicUsize::new(0);

pub fn lease_retries() -> usize {
    LEASE_RETRIES.load(Ordering::SeqCst)
}

pub fn behind_retries() -> usize {
    BEHIND_RETRIES.load(Ordering::SeqCst)
}

/// A lease for alice on `host`. A lease read that collected no quorum in
/// time (`lease.no_linearizable_read`, or `lease.leader_unreachable` on
/// a forwarded lease), and a forwarded lease whose member had not applied
/// the leader's read position inside the interval
/// (`lease.read_position_behind`), admitted nothing, and is a refusal the
/// caller may retry: on an oversubscribed host the read's heartbeat round
/// trips can miss the read timeout, and the member's apply can miss the
/// interval. It is retried until [`EVENT_CEILING`]; every other refusal,
/// and one of these still standing at the ceiling, fails by name.
pub async fn lease(host: &RaftHost) -> LeasedAdmission {
    let deadline = tokio::time::Instant::now() + EVENT_CEILING;
    loop {
        match host.lease("alice").await {
            Ok(leased) => return leased,
            Err(refused) if host_too_slow(&refused) && tokio::time::Instant::now() < deadline => {
                let retry = LEASE_RETRIES.fetch_add(1, Ordering::SeqCst) + 1;
                if reason_of(&refused) == Some(LEASE_READ_POSITION_BEHIND) {
                    BEHIND_RETRIES.fetch_add(1, Ordering::SeqCst);
                }
                mark(&format!("lease retry {retry}: {}", refused.message()));
                tokio::time::sleep(LEASE_RETRY).await;
            }
            Err(refused) => panic!("no lease for alice: {refused}"),
        }
    }
}

/// The refusals that say only that a round trip or an apply did not
/// finish in time, and that admit nothing.
fn host_too_slow(refused: &Status) -> bool {
    matches!(
        reason_of(refused),
        Some(LEASE_NO_LINEARIZABLE_READ | LEASE_LEADER_UNREACHABLE | LEASE_READ_POSITION_BEHIND)
    )
}

/// Run `work` under a lease from [`lease`]. The lease must be on the
/// frozen clock: nothing moves that clock in the exercise, so its whole
/// interval remains, exactly. A lease on the real clock has already lost
/// some of it, and is a member [`freeze_leases`] missed.
pub async fn with_lease<T>(
    host: &RaftHost,
    work: impl FnOnce(&SourceAdmission<'_>) -> Result<T, Status>,
) -> Result<T, Status> {
    let leased = lease(host).await;
    let admission = leased.admission()?;
    let granted = admission
        .lease()
        .expect("a hosted admission carries its lease");
    assert_eq!(
        granted.remaining(),
        granted.ttl(),
        "member {} granted a lease that is not on the frozen lease clock",
        host.node_id()
    );
    work(&admission)
}

/// One write through `node`, required `Accepted`.
pub async fn write_through(
    voters: &Voters,
    node: u64,
    catalog: &ActiveManagedCatalog,
    request: &AcceptDocumentRequest,
) -> DocumentWriteReceipt {
    let accepted = with_lease(voters.host(node), |admission| {
        catalog.accept(admission, request)
    })
    .await
    .expect("the write is admitted");
    accepted_receipt(accepted)
}

/// The receipt of a write judged inside its lease. On a frozen lease
/// clock any other judgement is a defect.
pub fn accepted_receipt(acceptance: Acceptance) -> DocumentWriteReceipt {
    match acceptance {
        Acceptance::Accepted(receipt) => receipt,
        Acceptance::Unconfirmed(receipt) => {
            panic!("judged after its lease on a frozen lease clock: {receipt:?}")
        }
    }
}

/// Start `request` on `host` and return once it is parked inside its
/// source transaction, after its lease was granted and every table write
/// and before its final admission check. The write stays parked for
/// `stall` (a stand-in for a descheduled test thread or a slow host),
/// then `cut` runs, and the write is released and its outcome returned. A
/// write that finishes before it parks fails the test with its result.
pub async fn with_write_parked(
    host: Arc<RaftHost>,
    catalog: Arc<ActiveManagedCatalog>,
    request: AcceptDocumentRequest,
    stall: Duration,
    cut: impl FnOnce(),
) -> Acceptance {
    let gate = catalog.arm_precommit_gate();
    let mut task = tokio::spawn(async move {
        with_lease(&host, |admission| catalog.accept(admission, &request)).await
    });
    // Longer than the lease's own retry ceiling, so a lease that never
    // comes fails as "no lease for alice", inside the task.
    tokio::time::timeout(EVENT_CEILING * 2, async {
        tokio::select! {
            parked = gate.reached() => {
                assert!(parked, "the write took the gate and went on without parking")
            }
            finished = &mut task => {
                panic!("the write finished before it parked: {finished:?}")
            }
        }
    })
    .await
    .expect("the write parks inside its transaction");
    tokio::time::sleep(stall).await;
    cut();
    // A parked write cannot finish before its release; one that has
    // finished was never held, and the cut did not happen in flight.
    assert!(
        !task.is_finished(),
        "the write finished while it should have been parked"
    );
    gate.release();
    tokio::time::timeout(EVENT_CEILING, task)
        .await
        .expect("the released write returns")
        .expect("the write task ran to completion")
        .expect("the parked write is durable")
}
