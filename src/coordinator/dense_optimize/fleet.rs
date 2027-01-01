//! Pre-sweep fleet discovery and post-sweep corpus/hardware stability checks.

use tokio::time::Instant;
use tonic::Status;

use super::Fleet;
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{DenseExecutionShape, DenseHostProfile, QueryResponse, QueryStatus};

fn normalized_hosts(hosts: &[DenseHostProfile]) -> Vec<DenseHostProfile> {
    hosts
        .iter()
        .map(crate::dense_policy::normalize_host)
        .collect()
}

/// End the sweep on a measured query that every shard's primary did not
/// answer in full: a point describes the fleet that was profiled, so rows
/// from part of it, or from a replica, are not a measurement.
pub(super) fn require_whole_answer(response: &QueryResponse) -> Result<(), Status> {
    if response.status == QueryStatus::Success as i32 {
        return Ok(());
    }
    let causes: Vec<&str> = response
        .issues
        .iter()
        .map(|issue| issue.reason().as_str_name())
        .collect();
    Err(Status::aborted(format!(
        "optimize dense policy: a measured query was not answered in full by every shard's \
         primary ({}); retry on a healthy fleet",
        causes.join(", ")
    )))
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
        // Of the approximate techniques only a graph walk streams.
        let streams = self.stream_search && self.stream_hnsw && profile.caps.walks;
        let shape = if streams {
            DenseExecutionShape::Streaming
        } else {
            DenseExecutionShape::Unary
        };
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
    /// ABORTED, which a retry on a steady fleet can clear. An unchanged
    /// fleet, or a recheck that cannot finish, leaves the refusal its code.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::{QueryIssue, QueryIssueReason};

    #[test]
    fn a_measured_query_counts_only_when_every_primary_answered_in_full() {
        let whole = QueryResponse {
            status: QueryStatus::Success as i32,
            ..Default::default()
        };
        assert!(require_whole_answer(&whole).is_ok());
        let failed_over = QueryResponse {
            status: QueryStatus::Warn as i32,
            issues: vec![QueryIssue {
                reason: QueryIssueReason::ReplicaFailover as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        let refused = require_whole_answer(&failed_over).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Aborted);
        assert!(
            refused
                .message()
                .contains("QUERY_ISSUE_REASON_REPLICA_FAILOVER"),
            "{refused}"
        );
    }

    /// A shard that skipped its wider graph walk answered with fewer of the
    /// best rows than the fleet gives when it is left alone: no measurement
    /// either, though every shard answered and the answer is complete.
    #[test]
    fn a_measured_query_with_a_skipped_wider_walk_ends_the_sweep() {
        let skipped = QueryResponse {
            status: QueryStatus::Warn as i32,
            issues: vec![QueryIssue {
                reason: QueryIssueReason::WideningSkipped as i32,
                shard: Some(1),
                ..Default::default()
            }],
            ..Default::default()
        };
        let refused = require_whole_answer(&skipped).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Aborted);
        let named = "QUERY_ISSUE_REASON_WIDENING_SKIPPED";
        assert!(refused.message().contains(named), "{refused}");
    }
}
