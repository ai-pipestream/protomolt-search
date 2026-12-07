//! A fault-injection gate inside a catalog write: the write parks at a
//! named point of its transaction until the test releases it, so a test
//! orders "the write is in flight" against another event without a
//! wall-clock sleep.
//!
//! As with the snapshot gates, the caller's handle is separate from the
//! write's side: dropping the handle (a test that panicked while the write
//! was parked) unblocks the write at once, and the write then fails by
//! name instead of committing.
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tonic::Status;

/// How long a parked write waits for its release before it fails by
/// name. A gate that is never released is a broken test, never a write
/// that may proceed.
const RELEASE_CEILING: Duration = Duration::from_secs(60);

/// The caller's handle, armed with `arm_precommit_gate`: the next write
/// parks inside its transaction, after every table write and before its
/// final admission check, until [`release`](Self::release).
pub struct WriteGate {
    reached: tokio::sync::watch::Receiver<bool>,
    release: Mutex<Option<mpsc::Sender<()>>>,
}

/// The write's side of a [`WriteGate`].
pub(crate) struct WritePause {
    reached: tokio::sync::watch::Sender<bool>,
    wait: mpsc::Receiver<()>,
}

impl WriteGate {
    pub(crate) fn pair() -> (Arc<Self>, WritePause) {
        let (reached_tx, reached_rx) = tokio::sync::watch::channel(false);
        let (release, wait) = mpsc::channel();
        (
            Arc::new(Self {
                reached: reached_rx,
                release: Mutex::new(Some(release)),
            }),
            WritePause {
                reached: reached_tx,
                wait,
            },
        )
    }

    /// Resolves once the write is parked at the gate (`true`), or once
    /// the write's side was dropped without parking (`false`): a write
    /// that took the gate and went on without waiting for its release.
    pub async fn reached(&self) -> bool {
        let mut receiver = self.reached.clone();
        let parked = receiver.wait_for(|reached| *reached).await.is_ok();
        parked
    }

    /// Let the parked write continue. Releasing before the write arrives
    /// lets it pass without parking.
    pub fn release(&self) {
        let sender = self
            .release
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(sender) = sender {
            // The write side may already be gone; nothing waits then.
            let _ = sender.send(());
        }
    }
}

impl WritePause {
    /// Park the calling write until release. A gate not released within
    /// the ceiling, or whose handle was dropped unreleased, fails the
    /// write by name, leaving no durable change.
    pub(crate) fn park(self) -> Result<(), Status> {
        self.park_within(RELEASE_CEILING)
    }

    fn park_within(self, ceiling: Duration) -> Result<(), Status> {
        self.reached.send_replace(true);
        match self.wait.recv_timeout(ceiling) {
            Ok(()) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => Err(Status::aborted(
                "fault injection: the write gate was dropped without a release",
            )),
            Err(RecvTimeoutError::Timeout) => Err(Status::deadline_exceeded(format!(
                "fault injection: the write gate was not released within {} ms",
                ceiling.as_millis()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parked_write_returns_only_after_its_release() {
        let (gate, pause) = WriteGate::pair();
        let released = Arc::new(AtomicBool::new(false));
        let parked = {
            let released = Arc::clone(&released);
            std::thread::spawn(move || {
                let result = pause.park();
                (result, released.load(Ordering::SeqCst))
            })
        };
        assert!(gate.reached().await, "the write did not park");
        released.store(true, Ordering::SeqCst);
        gate.release();
        let (result, released_first) = parked.join().unwrap();
        result.expect("a released gate lets the write on");
        assert!(released_first, "the write passed the gate before release");
    }

    #[tokio::test]
    async fn a_write_side_dropped_unparked_is_not_reported_parked() {
        let (gate, pause) = WriteGate::pair();
        drop(pause);
        assert!(!gate.reached().await, "a dropped write side read as parked");
    }

    #[test]
    fn a_gate_released_first_lets_the_write_pass() {
        let (gate, pause) = WriteGate::pair();
        gate.release();
        pause
            .park_within(Duration::from_millis(1))
            .expect("an already released gate does not park");
    }

    #[test]
    fn a_gate_never_released_fails_the_write_by_name() {
        let (_gate, pause) = WriteGate::pair();
        let refused = pause
            .park_within(Duration::from_millis(20))
            .expect_err("an unreleased gate let the write on");
        assert_eq!(refused.code(), tonic::Code::DeadlineExceeded);
        assert!(refused.message().contains("not released"), "{refused}");
    }

    #[test]
    fn a_dropped_gate_unblocks_the_write_and_fails_it_by_name() {
        let (gate, pause) = WriteGate::pair();
        let parked = std::thread::spawn(move || pause.park_within(RELEASE_CEILING));
        drop(gate);
        let refused = parked
            .join()
            .unwrap()
            .expect_err("a dropped gate let the write on");
        assert_eq!(refused.code(), tonic::Code::Aborted);
        assert!(refused.message().contains("dropped"), "{refused}");
    }
}
