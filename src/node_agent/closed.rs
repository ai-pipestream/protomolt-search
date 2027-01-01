//! Shards that the plane has on record for this node and that the node does not
//! serve: their files, their record or their listener did not open, or their
//! files are not here. One such shard leaves the others serving. The agent
//! names it to the plane with the reason (`ShardReplicaState.closed`).

use std::collections::BTreeMap;

use crate::pb::{ClusterPlan, PlacementActionKind, ShardReplicaRole, ShardReplicaState};

use super::gone::{is_being_removed, is_missed};
use super::NodeAgent;

/// Why a shard that is placed here is not served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedShard {
    pub reason: String,
    /// Whether the agent tries again while it runs. It does for a cause that
    /// can pass and that is cheap to look at. Damaged files wait for the next
    /// start of the node.
    pub is_retried: bool,
}

impl ClosedShard {
    pub(super) fn for_now(reason: String) -> Self {
        ClosedShard {
            reason,
            is_retried: true,
        }
    }
}

impl From<String> for ClosedShard {
    fn from(reason: String) -> Self {
        ClosedShard {
            reason,
            is_retried: false,
        }
    }
}

impl NodeAgent {
    /// The placed shards that did not open, by shard id.
    pub fn closed_shards(&self) -> BTreeMap<String, ClosedShard> {
        self.closed().clone()
    }

    fn closed(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ClosedShard>> {
        self.inner.closed.lock().expect("closed lock")
    }

    /// Keep in mind that `shard_id` is closed, and say so once for each reason.
    pub(super) fn close_shard(&self, shard_id: &str, shard: ClosedShard) {
        let before = self.closed().insert(shard_id.to_string(), shard.clone());
        if before.is_none_or(|before| before.reason != shard.reason) {
            let next = match shard.is_retried {
                true => "it is tried again",
                false => "it stays closed until the next start",
            };
            eprintln!(
                "node {:?}: placed shard {shard_id:?} is closed, {next}: {}",
                self.inner.config.node_id, shard.reason
            );
        }
    }

    /// The shard is served, or its directory is no longer here.
    pub(super) fn forget_closed(&self, shard_id: &str) {
        self.closed().remove(shard_id);
    }

    /// Fail for a shard that is closed here, or that goes. Its files stay as they are until
    /// it opens or somebody takes them away: a new copy would replace them, and
    /// a removal could delete what is not of this shard.
    pub(super) fn check_not_closed(&self, shard_id: &str) -> Result<(), String> {
        if self.is_leaving(shard_id) {
            return Err(format!(
                "shard {shard_id:?} goes from node {:?}, and something still works on its files",
                self.inner.config.node_id
            ));
        }
        match self.closed().get(shard_id) {
            None => Ok(()),
            Some(shard) => Err(format!(
                "shard {shard_id:?} is closed on node {:?}, and its files are left alone: {}",
                self.inner.config.node_id, shard.reason
            )),
        }
    }

    /// Report each copy that `plan` has or wants of this node and that is not
    /// served here, with the reason, unless the plan has it already. `served` is
    /// what the node served before it read the plan. A removed copy is among
    /// them only while no other can take over and nobody gave it up, see
    /// [`Self::report_gone`]. The
    /// answer names each report that failed.
    pub(super) async fn report_closed(&self, served: &[String], plan: &ClusterPlan) -> Vec<String> {
        let mut turn = self.turn().await;
        let node_id = &self.inner.config.node_id;
        // Before the served ones, or a shard that opens now is in neither.
        let closed = self.closed_shards();
        let mut failed = Vec::new();
        let here = plan.replicas.iter().filter(|it| &it.node_id == node_id);
        for copy in here.cloned().chain(wanted_copies(node_id, plan)) {
            let shard_id = &copy.shard_id;
            let is_served = served.contains(shard_id) || self.served(shard_id).is_some();
            if is_served || self.is_leaving(shard_id) {
                continue;
            }
            let reason = match closed.get(shard_id) {
                Some(shard) => shard.reason.clone(),
                // Its files can have left their place a moment ago.
                None if is_being_removed(&copy, plan) => continue,
                None if self.is_removed(shard_id)
                    && (self.is_given_up(shard_id) || is_missed(node_id, &copy, plan)) =>
                {
                    continue
                }
                None if copy.ready || !copy.closed.is_empty() => self.missing(shard_id),
                // The plane does not count on it: it was given up, or it was
                // not finished and its placement goes on.
                None => continue,
            };
            if !copy.ready && copy.closed == reason {
                continue;
            }
            let report = ShardReplicaState {
                ready: false,
                closed: reason,
                removed: false,
                ..copy
            };
            let look = || async {
                let is_closed = self.served(&report.shard_id).is_none();
                Ok(is_closed.then(|| report.clone()))
            };
            failed.extend(self.send_report(&mut turn, look).await.err());
        }
        failed
    }

    /// Why a shard that did not fail to open is not served.
    fn missing(&self, shard_id: &str) -> String {
        if self.is_removed(shard_id) {
            return format!(
                "node {:?} has removed its copy of shard {shard_id:?}, and no other active node \
                 has a ready one",
                self.inner.config.node_id
            );
        }
        let place = match self.shard_dir(shard_id) {
            Ok(dir) => format!("no placed.toml in {}", dir.display()),
            Err(error) => error,
        };
        format!(
            "node {:?} is not configured to serve shard {shard_id:?} and has no placed one of \
             that name: {place}. If its disk is not mounted, mount it and start the node again",
            self.inner.config.node_id
        )
    }
}

/// The copies that `plan` wants node `node_id` to make and that it has none of
/// yet, as they are to be: like the primary.
fn wanted_copies<'a>(
    node_id: &'a str,
    plan: &'a ClusterPlan,
) -> impl Iterator<Item = ShardReplicaState> + 'a {
    let copy_of = move |shard_id: &str| {
        let mut copies = plan.replicas.iter().filter(|it| it.shard_id == shard_id);
        if copies.clone().any(|it| it.node_id == node_id) {
            return None;
        }
        let primary = copies.find(|it| it.role() == ShardReplicaRole::Primary)?;
        Some(ShardReplicaState {
            node_id: node_id.into(),
            addr: String::new(),
            role: ShardReplicaRole::Replica as i32,
            ready: false,
            closed: String::new(),
            closed_for: 0,
            asks_to_close_for: 0,
            removed: false,
            first_log_id: None,
            rows_past_position: 0,
            parts_past_position: 0,
            ..primary.clone()
        })
    };
    let actions = plan.actions.iter().filter(move |action| {
        action.kind() == PlacementActionKind::CopyReplica && action.target_node_id == node_id
    });
    actions.filter_map(move |action| copy_of(&action.shard_id))
}
