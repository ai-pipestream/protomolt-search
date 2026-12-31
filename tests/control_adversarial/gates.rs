//! Waiting at a gate of the code under test, without waiting for a call
//! that has ended before it got there.

use std::fmt::Debug;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pipestream_search::document_catalog::WriteGate;
use pipestream_search::source_authority::LeaseClock;
use tokio::task::JoinHandle;

/// Wait until `call` is at the gate that `reached` belongs to. One that never gets there
/// fails the test after half a minute.
pub async fn until_gate<T: Debug>(call: &mut JoinHandle<T>, reached: impl Future<Output = ()>) {
    tokio::select! {
        ended = call => panic!("the call ended before the gate: {ended:?}"),
        reached = tokio::time::timeout(Duration::from_secs(30), reached) => {
            reached.expect("the call was not at the gate within 30 s");
        }
    }
}

/// Move the lease's clock while a write is parked at `gate`, then let the
/// write go on. It runs on a task of its own, because the parked write
/// holds its thread. The answer says whether that has happened.
pub fn lapse_at(gate: Arc<WriteGate>, clock: &Arc<LeaseClock>, by: Duration) -> Arc<AtomicBool> {
    let (clock, has_lapsed) = (Arc::clone(clock), Arc::new(AtomicBool::new(false)));
    let lapsed = Arc::clone(&has_lapsed);
    tokio::spawn(async move {
        if gate.reached().await {
            clock.advance(by);
            lapsed.store(true, Ordering::SeqCst);
            gate.release();
        }
    });
    has_lapsed
}
