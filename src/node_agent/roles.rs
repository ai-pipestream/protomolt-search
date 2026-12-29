//! Which copy here takes the rows of clients. The worker's round and the lead
//! loop both set that, one at a time, and neither by a plan older than the one
//! the last change went by: the worker can close a shard for a move between
//! the lead loop's reading of a plan and its opening of the shard.
//!
//! The lead loop does only what makes a promoted copy take writes, and nothing
//! that waits for another node: a copy of another shard, or a catch-up with a
//! primary that does not answer, can keep the worker's round for long.

use std::collections::BTreeMap;

use tokio::sync::MutexGuard;

use super::moves::closes_for;
use super::NodeAgent;
use crate::pb::ClusterPlan;

/// The record of which plan set the role of each shard, held while a role is
/// decided and set.
pub(super) struct Roles<'a>(MutexGuard<'a, BTreeMap<String, u64>>);

impl Roles<'_> {
    /// Whether `plan` is at least as new as the one that set the role of
    /// `shard_id` last.
    pub(super) fn is_current(&self, shard_id: &str, plan: &ClusterPlan) -> bool {
        let set_by = self.0.get(shard_id).copied().unwrap_or(0);
        plan.control_revision >= set_by
    }

    /// `plan` has set the role of `shard_id`.
    pub(super) fn changed(&mut self, shard_id: &str, plan: &ClusterPlan) {
        let set_by = self.0.entry(shard_id.to_string()).or_default();
        *set_by = (*set_by).max(plan.control_revision);
    }
}

impl NodeAgent {
    /// The record of roles, once no one else decides one.
    pub(super) async fn roles(&self) -> Roles<'_> {
        Roles(self.inner.roles.lock().await)
    }

    /// One pass of the lead loop: read the plan, and let clients write to each
    /// copy here that it makes the primary and that no move closes. The node
    /// runs this beside its worker, on the same interval.
    pub async fn lead_once(&self) -> Result<(), String> {
        self.lead_by(&self.plan().await?).await
    }

    /// [`Self::lead_once`] by `plan`, which can be older than the one that set
    /// a role here last: that shard is left as it is.
    pub(super) async fn lead_by(&self, plan: &ClusterPlan) -> Result<(), String> {
        let node_id = &self.inner.config.node_id;
        let mut failed = Vec::new();
        for shard_id in self.shard_ids() {
            let Some(shard) = self.served(&shard_id) else {
                continue;
            };
            let closes = closes_for(node_id, &shard_id, plan).is_some();
            if closes || !self.is_primary_of(&shard_id, plan) {
                continue;
            }
            let mut roles = self.roles().await;
            if !roles.is_current(&shard_id, plan) {
                continue;
            }
            match self.take_the_lead(&shard, plan).await {
                Ok(false) => {}
                Ok(true) => roles.changed(&shard_id, plan),
                Err(error) => {
                    roles.changed(&shard_id, plan);
                    failed.push(format!("lead {shard_id:?}: {error}"));
                }
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(failed.join("; ")),
        }
    }
}
