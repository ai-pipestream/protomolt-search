//! Pre-sweep fleet discovery and post-sweep corpus/hardware stability checks.

use tokio::time::Instant;
use tonic::Status;

use super::Fleet;
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{DenseExecutionShape, DenseHostProfile};

fn normalized_hosts(hosts: &[DenseHostProfile]) -> Vec<DenseHostProfile> {
    hosts
        .iter()
        .map(crate::dense_policy::normalize_host)
        .collect()
}

impl CoordinatorServiceImpl {
    /// Why this coordinator cannot be measured now: a hedge delay races a
    /// replica against its primary. The fleet profile covers primaries only
    /// and which copy answers first is a timer's call, so a hedged sweep
    /// would time hosts nobody profiled. The delay is a live knob, which is
    /// why every measured query and the sweep's end ask again.
    fn hedged_replicas(&self) -> Option<&'static str> {
        let hedged =
            self.knobs.hedge_delay().is_some() && self.replica_addrs.iter().any(Option::is_some);
        hedged.then_some(
            "optimize dense policy: this coordinator hedges to replicas (hedge_delay_ms with a \
             replica configured); a replica is not profiled and answers on a timer, so set \
             hedge_delay_ms to 0 for the sweep",
        )
    }

    /// Abort a sweep under way once a hedge delay is live. The code differs
    /// from the refusal before a sweep: this fleet changed under a sweep
    /// that had started, which a retry on a steady fleet can measure.
    pub(super) fn abort_if_hedged(&self) -> Result<(), Status> {
        self.hedged_replicas()
            .map_or(Ok(()), |why| Err(Status::aborted(why)))
    }

    /// Discover and validate the live fleet's capabilities, identity, and
    /// homogeneous shard hardware profiles.
    pub(super) async fn optimize_fleet(&self) -> Result<Fleet, Status> {
        if let Some(why) = self.hedged_replicas() {
            return Err(Status::failed_precondition(why));
        }
        if self.clustered_quality_identity().await?.is_some() {
            return Err(Status::failed_precondition(
                "optimize dense policy measures shard providers; a clustered backend serves \
                 exhaustively",
            ));
        }
        let profile = self.dense_fleet_profile().await?;
        if profile.hosts.is_empty()
            || profile
                .hosts
                .iter()
                .any(|h| !crate::dense_policy::is_profiled_host(h))
        {
            return Err(Status::failed_precondition(
                "optimize dense policy requires every shard and relay to report a profiled \
                 homogeneous DenseHostProfile",
            ));
        }
        let normalized = normalized_hosts(&profile.hosts);
        if normalized[1..].iter().any(|h| *h != normalized[0]) {
            return Err(Status::failed_precondition(
                "optimize dense policy requires homogeneous shard host profiles across the fleet",
            ));
        }
        let shape = if self.stream_search {
            DenseExecutionShape::Streaming
        } else {
            DenseExecutionShape::Unary
        };
        if shape == DenseExecutionShape::Streaming
            && (self.stream_finish_settle.is_some() || self.stream_finish_deadline.is_some())
        {
            return Err(Status::failed_precondition(
                "optimize dense policy: this coordinator ends its streams on a finish window \
                 (stream_finish_settle_us or stream_finish_deadline_us); a walk a timer cuts \
                 cannot be measured, and AUTO serves no point under one",
            ));
        }
        Ok(Fleet {
            caps: profile.caps,
            identity: profile.identity,
            hosts: normalized,
            shape,
        })
    }

    /// The error a sweep ends with. A FAILED_PRECONDITION is the fleet
    /// refusing what discovery found it serves, which is either a fleet that
    /// changed under the sweep or a refusal discovery cannot see. The fleet
    /// is profiled again to tell them apart: a change fails the sweep
    /// ABORTED, which a retry on a steady fleet can clear; an unchanged fleet
    /// keeps the refusal and its code, which a retry would meet again.
    pub(super) async fn sweep_failed(
        &self,
        expected: &Fleet,
        status: Status,
        deadline: Instant,
    ) -> Status {
        if status.code() != tonic::Code::FailedPrecondition {
            return status;
        }
        match self.verify_unchanged_fleet(expected, deadline).await {
            Err(changed) if changed.code() == tonic::Code::Aborted => Status::with_metadata(
                tonic::Code::Aborted,
                format!(
                    "{}; the sweep stopped at: {}",
                    changed.message(),
                    status.message()
                ),
                status.metadata().clone(),
            ),
            _ => status,
        }
    }

    /// Re-verify `LiveIdentity`, the provider capabilities the sweep chose its
    /// passes and techniques from, and normalized shard `DenseHostProfile`s
    /// within `deadline` before returning or installing sweep evidence.
    pub(super) async fn verify_unchanged_fleet(
        &self,
        expected: &Fleet,
        deadline: Instant,
    ) -> Result<(), Status> {
        if Instant::now() >= deadline {
            return Err(Status::deadline_exceeded(
                "optimize dense policy: post-sweep verification exceeded max_runtime_ms",
            ));
        }
        let post = tokio::time::timeout_at(deadline, self.dense_fleet_profile())
            .await
            .map_err(|_| {
                Status::deadline_exceeded(
                    "optimize dense policy: post-sweep verification exceeded max_runtime_ms",
                )
            })??;
        if post.identity != expected.identity {
            return Err(Status::aborted(
                "optimize dense policy: corpus mutated during sweep; retry on quiescent corpus",
            ));
        }
        if post.caps != expected.caps {
            return Err(Status::aborted(
                "optimize dense policy: shard capabilities changed during sweep; retry on a \
                 steady fleet",
            ));
        }
        self.abort_if_hedged()?;
        let post_hosts = normalized_hosts(&post.hosts);
        let hosts_unchanged = post.hosts.iter().all(crate::dense_policy::is_profiled_host)
            && post_hosts == expected.hosts
            && crate::dense_policy::fleet_fingerprint(&post_hosts)
                == crate::dense_policy::fleet_fingerprint(&expected.hosts);
        if !hosts_unchanged {
            return Err(Status::aborted(
                "optimize dense policy: shard host profile changed during sweep; \
                 retry on stable hardware",
            ));
        }
        Ok(())
    }
}
