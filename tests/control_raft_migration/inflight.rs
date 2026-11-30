//! Writes in the migration exercise, on leases the test's clock decides.
//!
//! The exercise runs every member's admission leases on a frozen
//! fault-injection clock ([`freeze_leases`]), so whether a commit lands
//! inside its lease never depends on how fast the host is: every write is
//! judged inside its lease, by construction, and the exercise requires
//! `Accepted`. Lease expiry itself is proven against the real clock in the
//! admission suites. Events the test orders against a write in flight are
//! ordered with the catalog's precommit gate, not with sleeps.

use std::sync::Arc;
use std::time::Duration;

use pipestream_search::document_catalog::{Acceptance, ActiveManagedCatalog};
use pipestream_search::pb::{AcceptDocumentRequest, DocumentWriteReceipt};
use pipestream_search::raft::RaftHost;

use super::control_adversarial::raft_kit::Voters;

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

/// One write through `node`, required `Accepted`.
pub async fn write_through(
    voters: &Voters,
    node: u64,
    catalog: &ActiveManagedCatalog,
    request: &AcceptDocumentRequest,
) -> DocumentWriteReceipt {
    let accepted = voters
        .host(node)
        .with_admission("alice", |admission| catalog.accept(admission, request))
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
        host.with_admission("alice", |admission| catalog.accept(admission, &request))
            .await
    });
    tokio::time::timeout(EVENT_CEILING, async {
        tokio::select! {
            () = gate.reached() => {}
            finished = &mut task => {
                panic!("the write finished before it parked: {finished:?}")
            }
        }
    })
    .await
    .expect("the write parks inside its transaction");
    tokio::time::sleep(stall).await;
    cut();
    gate.release();
    tokio::time::timeout(EVENT_CEILING, task)
        .await
        .expect("the released write returns")
        .expect("the write task ran to completion")
        .expect("the parked write is durable")
}
