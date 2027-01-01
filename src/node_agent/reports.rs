//! What the agent tells the control plane about its shards: reports and
//! completed actions.
//!
//! The worker and the report timer do this beside each other, and a message can
//! be long on its way. So whoever tells something takes a turn first, looks at
//! the shard then, and sends that under the next number. The plane takes nothing
//! with a lower number than it has had. So it never goes back to what was true
//! before.

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::MutexGuard;
use tonic::{Code, Response, Status};

use crate::pb::{
    ClusterPlan, CompletePlacementActionRequest, ReportShardRequest, ShardReplicaState,
};

use super::{NodeAgent, PlacedShard};

/// The right to tell the plane what is true of a shard here, which only one has
/// at a time. What was looked at before it began can be out of date.
pub(super) struct Turn<'a>(MutexGuard<'a, u64>);

impl Turn<'_> {
    pub(super) fn next_number(&mut self) -> u64 {
        *self.0 += 1;
        *self.0
    }
}

impl NodeAgent {
    pub(super) async fn turn(&self) -> Turn<'_> {
        Turn(self.inner.told.lock().await)
    }

    /// `CompletePlacementAction` under this node's lease: the outer error
    /// is a local failure to reach the plane, the inner one the plane's
    /// refusal. Answers with the plan after it.
    pub(super) async fn complete_action(
        &self,
        turn: &mut Turn<'_>,
        action_id: u64,
        outputs: Vec<ShardReplicaState>,
    ) -> Result<Result<ClusterPlan, Status>, String> {
        let token = self.lease_token().await?;
        let mut control = self.control().await?;
        let request = CompletePlacementActionRequest {
            node_id: self.inner.config.node_id.clone(),
            lease_token: token,
            action_id,
            outputs,
            collection: self.inner.config.collection.clone(),
            number: turn.next_number(),
        };
        let answer = control.complete_placement_action(request).await;
        let plan = answer.map(Response::into_inner);
        if let Ok(plan) = &plan {
            self.take_what_is_due(plan).await;
        }
        Ok(plan)
    }

    /// `ReportShard` for one shard; `Ok(false)` when it has no range yet.
    pub async fn report_shard(&self, shard_id: &str) -> Result<bool, String> {
        let plan = self.plan().await?;
        self.report_shard_with(shard_id, &plan).await
    }

    pub(super) async fn report_shard_with(
        &self,
        shard_id: &str,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        let mut turn = self.turn().await;
        let look = || async {
            let shard = self.served(shard_id);
            let shard = shard.ok_or_else(|| format!("shard {shard_id:?} is not served here"))?;
            self.replica_state(&shard, plan).await
        };
        self.send_report(&mut turn, look).await
    }

    /// `ReportShard` for what `look` finds, under this node's lease, or under a new
    /// one if the plane no longer holds that. The node looks again then, because
    /// the shard can have changed meanwhile. `false` when there is nothing to say.
    pub(super) async fn send_report<F>(
        &self,
        turn: &mut Turn<'_>,
        look: impl Fn() -> F,
    ) -> Result<bool, String>
    where
        F: Future<Output = Result<Option<ShardReplicaState>, String>>,
    {
        let mut lease_token = self.lease_token().await?;
        let mut is_new = false;
        loop {
            let Some(replica) = look().await? else {
                return Ok(false);
            };
            let shard_id = replica.shard_id.clone();
            let request = ReportShardRequest {
                node_id: self.inner.config.node_id.clone(),
                lease_token,
                replica: Some(replica),
                collection: self.inner.config.collection.clone(),
                number: turn.next_number(),
            };
            let refused = match self.control().await?.report_shard(request).await {
                Ok(plan) => {
                    self.inner.stats.reports.fetch_add(1, Ordering::Relaxed);
                    self.take_what_is_due(plan.get_ref()).await;
                    return Ok(true);
                }
                Err(refused) => refused,
            };
            let has_no_lease = matches!(refused.code(), Code::NotFound | Code::FailedPrecondition)
                && refused.message().contains("lease");
            if is_new || !has_no_lease {
                return Err(format!("report shard {shard_id:?}: {refused}"));
            }
            lease_token = self.register().await?.lease_token;
            is_new = true;
        }
    }

    /// Report every copy that is gone (`report_gone`) or closed
    /// (`report_closed`), and every served shard but the children of a
    /// split that the plane has not taken, and the source of one that it has:
    /// it holds the ids of the first for that split, and the second is out of
    /// use. A report that fails does not keep the others from the plane, and
    /// the error names every one that did.
    pub async fn report_all(&self) -> Result<usize, String> {
        let served = self.shard_ids();
        let plan = self.plan().await?;
        self.report_all_with(&served, &plan).await
    }

    /// `served` is what the node served before it read `plan`.
    pub(super) async fn report_all_with(
        &self,
        served: &[String],
        plan: &ClusterPlan,
    ) -> Result<usize, String> {
        let mut reported = 0;
        let mut failed = self.report_gone(served, plan).await;
        failed.extend(self.report_closed(served, plan).await);
        for shard_id in self.shard_ids() {
            if self.awaits_its_split(&shard_id, plan) {
                continue;
            }
            if let Some(shard) = self.served(&shard_id) {
                match self.is_replaced(&shard, plan) {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => failed.push(error),
                }
            }
            match self.report_shard_with(&shard_id, plan).await {
                Ok(true) => reported += 1,
                Ok(false) => {}
                Err(error) => failed.push(error),
            }
        }
        if failed.is_empty() {
            Ok(reported)
        } else {
            Err(failed.join("; "))
        }
    }

    /// Whether a split placed the shard here as a child and is not finished,
    /// as far as this node and `plan` know. A node can stop after the plane
    /// took the children and before it wrote that down.
    pub(super) fn awaits_its_split(&self, shard_id: &str, plan: &ClusterPlan) -> bool {
        let is_child = |placed: PlacedShard| placed.split_action != 0;
        let node_id = &self.inner.config.node_id;
        let mut records = plan.replicas.iter();
        self.placed(shard_id).is_some_and(is_child)
            && !records.any(|record| record.shard_id == shard_id && &record.node_id == node_id)
    }
}

impl NodeAgent {
    /// Let the first write of a client to a log that took the shard over tell the
    /// plane with a report of the shard (`WalWriter::hold_for_the_plane`).
    pub(super) fn tell_through_reports(&self) {
        let agent = Arc::downgrade(&self.inner);
        self.inner.grants.tell_with(Arc::new(move |shard_id| {
            let agent = agent.clone();
            Box::pin(async move {
                let inner = agent.upgrade().ok_or("the node agent has stopped")?;
                let reported = NodeAgent { inner }.report_shard(&shard_id).await?;
                match reported {
                    true => Ok(()),
                    // No report went out: the plane heard nothing.
                    false => Err(format!("shard {shard_id:?} has no hash range to report")),
                }
            })
        }));
    }
}
