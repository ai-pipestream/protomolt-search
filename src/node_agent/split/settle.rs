//! What a split leaves behind when its node stops, or when the plane's answer
//! is lost: the fence, which holds before the shard serves again, and the
//! retirement of the source, which any later tick can end.

use std::path::Path;
use std::sync::atomic::Ordering;

use crate::node::NodeServiceImpl;
use crate::pb::{ClusterPlan, ShardReplicaRole, ShardReplicaState};

use super::super::leaving::Goes;
use super::super::moves::restore_move_fence;
use super::super::state::{
    last_split, retired_fence, retired_marker, split_dir, write_retired_marker,
};
use super::super::{NodeAgent, PlacedShard, ServedShard, SplitState};

/// Raise the ingest fence of a configured shard that a split has replaced, or
/// is about to, or that another node takes over, as the records under `data_dir`
/// have it. Call it before the shard's listener accepts: a client that knows the
/// old topology can be there first, and nobody else gets what it writes.
///
/// A record that cannot be read could be the one of a finished split, so it
/// closes the shard too.
pub fn restore_fences(data_dir: &Path, collection: &str, shard_id: &str, node: &NodeServiceImpl) {
    restore_move_fence(data_dir, collection, shard_id, node);
    match retired_fence(data_dir, collection, shard_id) {
        Ok(Some(retired)) => node.fence_ingest(retired),
        Ok(None) => fence_open_split(data_dir, collection, shard_id, None, node),
        Err(error) => fence_unread(node, shard_id, &error),
    }
}

/// [`restore_fences`] for a shard that a plan placed here.
pub(in crate::node_agent) fn restore_placed_fences(
    data_dir: &Path,
    placed: &PlacedShard,
    node: &NodeServiceImpl,
) {
    let (shard_id, collection) = (&placed.shard_id, &placed.collection);
    match placed.open && !placed.may_be_cut_off {
        true => node.lead(),
        false => node.follow_a_primary(None),
    };
    if placed.replaced {
        node.fence_clients(super::super::replaced::REPLACED.to_string());
    }
    restore_move_fence(data_dir, collection, shard_id, node);
    fence_open_split(data_dir, collection, shard_id, Some(placed), node);
}

fn fence_open_split(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
    placed: Option<&PlacedShard>,
    node: &NodeServiceImpl,
) {
    match last_split(data_dir, collection, shard_id) {
        Ok(Some(state)) if state.fenced && state.is_open_for(placed) => {
            node.fence_new_rows(state.fence());
        }
        Ok(_) => {}
        Err(error) => fence_unread(node, shard_id, &error),
    }
}

/// Write down that the last split of `shard_id` is over, if `is_over` finds so
/// and its record does not say it yet. A node can stop after it has put the
/// source out of use, and no tick looks at such a source again.
pub(in crate::node_agent) fn end_split(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
    is_over: impl FnOnce(&SplitState) -> bool,
) -> Result<(), String> {
    let Some(mut state) = last_split(data_dir, collection, shard_id)? else {
        return Ok(());
    };
    if state.completed || !is_over(&state) {
        return Ok(());
    }
    state.completed = true;
    state.write(&split_dir(data_dir, collection, shard_id)?)
}

/// [`end_split`] for a configured shard with the marker of that split. The
/// marker can be one of an earlier split, while a plan has placed a shard with
/// that name here again.
pub(in crate::node_agent) fn end_split_of_retired(
    data_dir: &Path,
    collection: &str,
    shard_id: &str,
) -> Result<(), String> {
    let marker = retired_marker(data_dir, collection, shard_id)?;
    end_split(data_dir, collection, shard_id, |state| {
        std::fs::read_to_string(marker).is_ok_and(|text| text == state.retirement())
    })
}

fn fence_unread(node: &NodeServiceImpl, shard_id: &str, error: &str) {
    node.fence_ingest(format!(
        "what the last split of shard {shard_id:?} left cannot be read, and it may have \
         replaced the shard: {error}"
    ));
}

impl NodeAgent {
    /// End the splits that the plane has taken the children of, and open the
    /// sources again whose splits cannot go on here. The worker runs it before
    /// the plan's actions, and a start before the first report.
    pub(in crate::node_agent) async fn settle_splits(
        &self,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let mut failed = Vec::new();
        for shard_id in self.shard_ids() {
            if let Err(error) = self.settle_split(&shard_id, plan).await {
                failed.push(format!("split of {shard_id:?}: {error}"));
            }
        }
        match failed.is_empty() {
            true => Ok(()),
            false => Err(failed.join("; ")),
        }
    }

    async fn settle_split(&self, shard_id: &str, plan: &ClusterPlan) -> Result<(), String> {
        let Some(shard) = self.served(shard_id) else {
            return Ok(());
        };
        let Some(mut state) = self.last_split_of(&shard)? else {
            return Ok(());
        };
        if !state.is_open_for(shard.placed.as_ref()) {
            // It was one of an image that has been here before.
            shard.node.lift_ingest_fence(&state.fence());
            return Ok(());
        }
        if self.has_taken_the_children(&state, plan) {
            // Under the role of the source, and only by a plan that may decide it.
            let mut role = self.role_of(shard_id).await;
            if !role.admits(plan, self) {
                return Ok(());
            }
            // Its place is cleared once nobody holds it any more.
            drop(shard);
            let retired = self.retire_split_source(&mut state).await;
            role.decided(plan);
            return retired;
        }
        let Some(source) = self.record_here(shard_id, plan) else {
            return Ok(());
        };
        if state.fenced && source.role != ShardReplicaRole::Primary as i32 {
            shard.node.fence_clients(state.fence());
        } else if state.fenced && !is_planned(&state, source, plan) {
            shard.node.lift_ingest_fence(&state.fence());
            state.fenced = false;
            state.write(&self.split_dir(shard_id)?)?;
        }
        Ok(())
    }

    fn last_split_of(&self, shard: &ServedShard) -> Result<Option<SplitState>, String> {
        let config = &self.inner.config;
        last_split(&config.data_dir, &config.collection, &shard.shard_id)
    }

    /// The split of `shard` that has not ended, if there is one.
    fn open_split_of(&self, shard: &ServedShard) -> Result<Option<SplitState>, String> {
        let state = self.last_split_of(shard)?;
        Ok(state.filter(|state| state.is_open_for(shard.placed.as_ref())))
    }

    /// Whether children replaced `shard` in `plan`, and this node has not
    /// finished its part.
    pub(in crate::node_agent) fn is_replaced(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        let split = self.open_split_of(shard)?;
        Ok(split.is_some_and(|state| self.has_taken_the_children(&state, plan)))
    }

    /// The plane takes no report of a child before it has taken the split, so
    /// a child on record says that it has.
    fn has_taken_the_children(&self, state: &SplitState, plan: &ClusterPlan) -> bool {
        state.children.iter().all(|child| {
            self.record_here(&child.shard_id, plan)
                .is_some_and(|record| record.slot_offset == child.slot_offset)
        })
    }

    pub(in crate::node_agent) fn record_here<'a>(
        &self,
        shard_id: &str,
        plan: &'a ClusterPlan,
    ) -> Option<&'a ShardReplicaState> {
        let node_id = &self.inner.config.node_id;
        let mut records = plan.replicas.iter();
        records.find(|record| record.shard_id == shard_id && &record.node_id == node_id)
    }

    /// Mark the children ready and retire the source: it is no longer
    /// reported or served; a configured source keeps its files and a
    /// marker, a placed one is removed like a dropped copy. Each step can be
    /// done again.
    pub(super) async fn retire_split_source(&self, state: &mut SplitState) -> Result<(), String> {
        for child in &state.children {
            self.update_placed(&child.shard_id, |placed| {
                placed.ready = true;
                placed.completed_action = state.action_id;
                placed.split_action = 0;
            })?;
        }
        let config = &self.inner.config;
        let is_placed = self.placed(&state.shard_id).is_some();
        if !is_placed {
            let marker = retired_marker(&config.data_dir, &config.collection, &state.shard_id)?;
            write_retired_marker(&marker, &state.retirement())?;
        }
        let source = self.shards().remove(&state.shard_id);
        match source {
            Some(shard) if is_placed => self.let_go(shard, Goes::SplitSource).await.map(drop),
            _ => self.end_split_of_source(&state.shard_id),
        }
    }

    /// The source is served no more and has left its place, if it had one of the agent.
    pub(in crate::node_agent) fn end_split_of_source(&self, shard_id: &str) -> Result<(), String> {
        let config = &self.inner.config;
        let split = last_split(&config.data_dir, &config.collection, shard_id)?;
        let Some(mut state) = split else {
            return Ok(());
        };
        state.completed = true;
        state.write(&self.split_dir(shard_id)?)?;
        self.inner
            .stats
            .splits_completed
            .fetch_add(1, Ordering::Relaxed);
        eprintln!(
            "node {:?}: shard {:?} split into {} (action {}), source retired",
            config.node_id,
            state.shard_id,
            state.child_names(),
            state.action_id
        );
        Ok(())
    }
}

/// Whether `plan` still has the split of `source`, as this node began it.
fn is_planned(state: &SplitState, source: &ShardReplicaState, plan: &ClusterPlan) -> bool {
    plan.actions.iter().any(|action| {
        action.action_id == state.action_id
            && action.shard_id == state.shard_id
            && action.source_generation == source.generation
    })
}
