//! A shard that this node hands over to another one. It stops taking writes
//! from clients once the copy there is ready, so that the last catch-up of the
//! copy has every row, and it takes none after the move. The agent writes that
//! down, `<root>/moves/<shard_id>`, because the node can start again in between,
//! and clients with the old routes can be there before the plane.
//!
//! When the old node is lost before that, the copy takes over with the rows that
//! it has, and takes nothing more from the old one.

use std::path::{Path, PathBuf};

use crate::node::NodeServiceImpl;
use crate::pb::{
    ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind, ShardReplicaRole,
    ShardReplicaState,
};
use crate::replication::{is_behind, ReplicaCursor};

use super::files::{is_absent, leave_mark, remove_mark};
use super::state::{check_path_component, collection_root, MOVES_DIR};
use super::{NodeAgent, ServedShard};

/// Why such a shard takes no writes.
pub(super) const MOVES: &str = "the shard moves to another node";

/// The file that says so of the shard.
pub(super) fn record_of_move(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<PathBuf, String> {
    check_path_component("shard id", shard_id)?;
    Ok(collection_root(data_dir, collection)?
        .join(MOVES_DIR)
        .join(shard_id))
}

/// Close a shard again that was closed for a move. Call it before the shard's
/// listener accepts.
pub(super) fn restore_move_fence(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
    node: &NodeServiceImpl,
) {
    let record = record_of_move(data_dir, collection, shard_id);
    // One that cannot be read counts as well.
    if record.is_ok_and(|record| !is_absent(&record)) {
        node.fence_clients(MOVES.to_string());
    }
}

/// Whether the target of `action` has its copy and waits for the last rows.
pub(crate) fn is_awaited(action: &PlacementAction, plan: &ClusterPlan) -> bool {
    let mut nodes = plan.nodes.iter();
    let is_there = nodes.any(|node| {
        node.node_id == action.target_node_id && node.state() == ClusterNodeState::Active
    });
    let mut copies = plan.replicas.iter();
    action.hands_over
        && is_there
        && copies.any(|copy| {
            copy.shard_id == action.shard_id
                && copy.node_id == action.target_node_id
                && copy.generation == action.target_generation
                && copy.ready
        })
}

impl NodeAgent {
    /// Whether `action` can take long, and a shard that moves to or from this
    /// node waits for its last rows by now. That shard takes no writes until
    /// this node has done its part, so the action has to wait.
    pub(super) async fn waits_for_a_move(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        let can_take_long = match action.kind() {
            PlacementActionKind::CopyReplica => !is_awaited(action, plan),
            PlacementActionKind::SplitShard => true,
            _ => false,
        };
        if !can_take_long {
            return Ok(false);
        }
        // `plan` can be older than a copy that was made in this round.
        let plan = self.plan().await?;
        let node_id = &self.inner.config.node_id;
        let is_here =
            |it: &PlacementAction| [&it.source_node_id, &it.target_node_id].contains(&node_id);
        let mut actions = plan.actions.iter();
        Ok(actions.any(|it| is_here(it) && is_awaited(it, &plan)))
    }

    /// Close each shard that another node is ready to take over, and open one
    /// again whose move was called off.
    pub(super) async fn settle_moves(&self, plan: &ClusterPlan) -> Result<(), String> {
        let mut failed = Vec::new();
        for shard_id in self.shard_ids() {
            if let Some(shard) = self.served(&shard_id) {
                if let Err(error) = self.settle_move(&shard, plan).await {
                    failed.push(format!("move of {shard_id:?}: {error}"));
                }
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(failed.join("; ")),
        }
    }

    async fn settle_move(&self, shard: &ServedShard, plan: &ClusterPlan) -> Result<(), String> {
        let node_id = &self.inner.config.node_id;
        let mut actions = plan
            .actions
            .iter()
            .filter(|action| action.shard_id == shard.shard_id);
        let hands_over = |action: &PlacementAction| {
            &action.source_node_id == node_id && is_awaited(action, plan)
        };
        if actions.clone().any(hands_over) {
            self.close(shard)?;
            // The copy is completed with the counts of this report.
            return self
                .report_shard_with(&shard.shard_id, plan)
                .await
                .map(drop);
        }
        // It has moved.
        let is_to_go = |action: &PlacementAction| {
            &action.target_node_id == node_id && action.kind() == PlacementActionKind::DropReplica
        };
        if actions.any(is_to_go) {
            return self.close(shard);
        }
        let is_closed = shard.node.fence_of_clients().as_deref() == Some(MOVES);
        if is_closed && self.is_primary_of(&shard.shard_id, plan) {
            return self.open_again(shard, plan).await;
        }
        Ok(())
    }

    /// The plane hears of it first. Otherwise it could take a copy for complete
    /// that lacks the next row.
    async fn open_again(&self, shard: &ServedShard, plan: &ClusterPlan) -> Result<(), String> {
        if let Some(mut replica) = self.replica_state(shard, plan).await? {
            replica.takes_no_writes = false;
            self.send_report(replica).await?;
        }
        self.forget_move(&shard.shard_id)?;
        shard.node.lift_ingest_fence(MOVES);
        Ok(())
    }

    /// Every row that a client has written is in the shard after this, or
    /// refused.
    fn close(&self, shard: &ServedShard) -> Result<(), String> {
        // One that a split closed stays so for its reason.
        if shard.node.fence_of_clients().is_none() {
            leave_mark(&self.record_of_move(&shard.shard_id)?)?;
            shard.node.fence_clients(MOVES.to_string());
        }
        Ok(())
    }

    /// The shard takes writes again, or is no longer here.
    pub(super) fn forget_move(&self, shard_id: &str) -> Result<(), String> {
        remove_mark(&self.record_of_move(shard_id)?)
    }

    fn record_of_move(&self, shard_id: &str) -> Result<PathBuf, String> {
        let config = &self.inner.config;
        record_of_move(&config.data_dir, &config.collection, shard_id)
    }

    /// Complete the copy that `action` asked for before it became the primary.
    /// Clients write to it since, so it takes neither the image nor the log of
    /// `source` any more. The plane can have the old copy removed after this, so
    /// it fails while that one has a row that this one lacks.
    pub(super) async fn complete_as_primary(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let shard_id = &action.shard_id;
        let shard = self.served(shard_id);
        let shard = shard.ok_or_else(|| format!("shard {shard_id:?} is not served here"))?;
        let (from, addr) = (&source.node_id, &source.addr);
        let placed = shard.placed.clone().unwrap_or_default();
        if !placed.installed || &placed.image_of != from {
            return Err(format!(
                "the primary of shard {shard_id:?} is not known to have the rows of node {from:?}, \
                 so the old copy there is not given up"
            ));
        }
        let cursor = ReplicaCursor {
            primary: addr.clone(),
            replica: shard.addr.clone(),
            wal_generation: placed.cursor_generation,
            clock: placed.cursor_clock,
        };
        if is_behind(&cursor).await? {
            return Err(format!(
                "node {from:?} has taken writes for shard {shard_id:?} that the primary lacks, so \
                 the old copy there is not given up"
            ));
        }
        let Some(mut output) = self.replica_state(&shard, plan).await? else {
            return Err(format!("shard {shard_id:?} has no hash range"));
        };
        output.role = ShardReplicaRole::Replica as i32;
        self.finish_copy(action, output, addr).await
    }
}
