//! What becomes of a received image once its final chunk is in: checked,
//! then handed to the library.

use super::super::state_machine::{ClaimedReceive, SnapshotFile};
use super::*;
use std::future::Future;

/// Finalizes one received image in a task of its own. The checks read the
/// whole image and can outlast the sender's deadline for one chunk. A sender
/// that stops waiting must not cost this node the finished transfer: an
/// image slow to check could then never be installed, however often it is
/// sent.
struct Finalizer {
    raft: Raft<ControlRaft>,
    node_id: NodeId,
    staging: Arc<SnapshotStaging>,
    completion: Arc<SnapshotCompletion>,
    /// How often a step still under way is logged.
    report_every: Duration,
    /// An image of this snapshot is installed already.
    installed: bool,
}

impl RaftTransportService {
    /// Begin the finalization of a claimed image. The completion records its
    /// outcome, for the call that brought the final chunk and for its
    /// retries. `installed`: see [`ClaimedReceive::verify_and_into_snapshot`].
    pub(super) fn finalize(
        &self,
        claimed: ClaimedReceive,
        meta: SnapshotMeta<NodeId, BasicNode>,
        vote: openraft::Vote<NodeId>,
        installed: bool,
    ) -> Arc<SnapshotCompletion> {
        let completion = Arc::new(SnapshotCompletion::new());
        let finalizer = Finalizer {
            raft: self.raft.clone(),
            node_id: self.node_id,
            staging: Arc::clone(&self.staging),
            completion: Arc::clone(&completion),
            report_every: self.idle,
            installed,
        };
        tokio::spawn(finalizer.run(claimed, meta, vote));
        completion
    }
}

impl Finalizer {
    async fn run(
        self,
        claimed: ClaimedReceive,
        meta: SnapshotMeta<NodeId, BasicNode>,
        vote: openraft::Vote<NodeId>,
    ) {
        let id = meta.snapshot_id.clone();
        let verified = self.verified(claimed, meta.clone());
        let verified = self.reported(&id, "being checked", verified).await;
        let outcome = match verified {
            Ok(snapshot) => {
                let installed = self.install(meta, vote, snapshot);
                let step = "waiting for the Raft core to install it";
                self.reported(&id, step, installed).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &outcome {
            super::super::rejection_log::record(format!(
                "raft member {} : snapshot {id} was received but not installed ({:?}): {}",
                self.node_id,
                error.code(),
                error.message()
            ));
        }
        self.completion.finish(outcome);
    }

    /// `step` to its end, with a line in the log for every interval it takes
    /// meanwhile. It has no limit: no number tells a slow disk from one that
    /// never answers. A step that never ends keeps its image and its permit,
    /// and senders keep being told to come back, so an operator must be able
    /// to read which step that is.
    async fn reported<T>(&self, id: &str, step: &str, work: impl Future<Output = T>) -> T {
        let mut work = std::pin::pin!(work);
        let started = tokio::time::Instant::now();
        loop {
            if let Ok(done) = tokio::time::timeout(self.report_every, &mut work).await {
                return done;
            }
            super::super::rejection_log::record(format!(
                "raft member {} : snapshot {id} is received and still {step}, after {} s",
                self.node_id,
                started.elapsed().as_secs()
            ));
        }
    }

    /// Validate the complete image: length, digest, store identity, applied
    /// position, membership on a probe copy. An invalid image is refused
    /// here, by name, and never reaches the library.
    async fn verified(
        &self,
        claimed: ClaimedReceive,
        meta: SnapshotMeta<NodeId, BasicNode>,
    ) -> Result<SnapshotFile, Status> {
        let (staging, installed) = (Arc::clone(&self.staging), self.installed);
        tokio::task::spawn_blocking(move || {
            claimed.verify_and_into_snapshot(&staging, &meta, installed)
        })
        .await
        .map_err(|error| Status::internal(format!("snapshot verification task failed: {error}")))?
    }

    /// Hand a validated image to the library. It applies its own term and
    /// position rules and may decline it (an older vote, a position it
    /// already holds); only a storage failure in the swap is fatal. An image
    /// that is durably installed stays so when the library's reply is lost.
    async fn install(
        &self,
        meta: SnapshotMeta<NodeId, BasicNode>,
        vote: openraft::Vote<NodeId>,
        mut snapshot: SnapshotFile,
    ) -> Result<(), Status> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.staging.gates().pause_handoff().await;
        let installed = Arc::new(SnapshotCompletion::new());
        snapshot.set_completion(Arc::clone(&installed));
        let snapshot = Box::new(snapshot);
        match self
            .raft
            .install_full_snapshot(vote, Snapshot { meta, snapshot })
            .await
        {
            Ok(_) => Ok(()),
            Err(_) if installed.succeeded() => Ok(()),
            Err(error) => Err(Status::unavailable(format!("raft core: {error}"))),
        }
    }
}

/// A finalization that ends without an outcome, because its task was torn
/// down, must not leave its callers waiting for one.
impl Drop for Finalizer {
    fn drop(&mut self) {
        self.completion.finish(Err(Status::unavailable(
            "the snapshot finalization ended before the image was installed",
        )));
    }
}
