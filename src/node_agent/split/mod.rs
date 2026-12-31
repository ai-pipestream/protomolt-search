//! `SPLIT_SHARD`: build two
//! children covering the source range from the source's own WAL, place
//! them here on fresh listeners, tail the source's log into them by
//! stable key until they are within the lag bound, fence ingest on the
//! source, drain the last records, verify the children conserve the
//! source's live rows, complete the action with the children as
//! primaries, and retire the source. Every step is durable in
//! `split.toml`, so a crash resumes where it stopped, with the source
//! fenced if it was; a completion the plane refuses is retried next tick
//! with the source still fenced.

mod build;
#[cfg(test)]
mod build_tests;
mod place;
#[cfg(test)]
pub(in crate::node_agent) mod retry_tests;
mod settle;
#[cfg(test)]
mod unfinished_tests;

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use tonic::{Code, Request};

use crate::node::{open_rows_told, NodeServiceImpl};
use crate::pb::node_service_server::NodeService;
use crate::pb::{
    ClusterPlan, HealthRequest, HealthResponse, PlacementAction, ShardReplicaRole,
    ShardReplicaState,
};
use crate::replication::{catch_up_children_once_within, LiveReshardState};

use super::host::node_health;
use super::{NodeAgent, SplitState, CATCH_UP_ROUNDS};
use crate::slot_range::rows_of;

pub use self::settle::restore_fences;
pub(super) use self::settle::{end_split, end_split_of_retired, restore_placed_fences};

/// The source shard of a split, as served on this node.
struct SplitSource {
    node: NodeServiceImpl,
    addr: String,
}

/// A split in progress: the action, its plan, and its durable state.
struct Split<'a> {
    action: &'a PlacementAction,
    plan: &'a ClusterPlan,
    source: SplitSource,
    dir: PathBuf,
    state: SplitState,
}

impl Split<'_> {
    fn save(&self) -> Result<(), String> {
        self.state.write(&self.dir)
    }
}

impl NodeAgent {
    /// `SPLIT_SHARD`; see the module documentation.
    pub async fn execute_split(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let source = self.split_source(action, plan)?;
        let dir = self.split_dir(&action.shard_id)?;
        let state = self
            .load_or_start_split(action, plan, &source, &dir)
            .await?;
        let mut split = Split {
            action,
            plan,
            source,
            dir,
            state,
        };
        // The tail stops at what no child can take, and the fence would hold
        // off what lets it go on.
        if split.state.fenced {
            self.refuse_what_stays_behind(&mut split).await?;
            self.refuse_an_older_stream(&mut split).await?;
        }
        // 1. Build the baseline children from the source's WAL and place
        //    them on fresh listeners.
        if !split.state.built {
            self.build_split_children(&mut split).await?;
        } else {
            self.require_children_served(&split.state)?;
            self.refresh_addresses(&mut split);
        }
        // 2. Tail the source into the children until within the lag bound.
        self.tail_children(&mut split).await?;
        // 3. Fence the source and drain the last records.
        let drained = self.fence_and_drain(&mut split).await?;
        let outputs = self.split_outputs(&split, &drained).await?;
        // 4. Complete with the children as primaries.
        self.complete_split(&split, outputs).await?;
        // 5. Retire the source.
        let Split {
            source, mut state, ..
        } = split;
        // Its place is cleared once nobody holds it any more.
        drop(source);
        self.retire_split_source(&mut state).await
    }

    /// The source: this node's primary copy at the planned generation,
    /// with a range of more than one hash value.
    fn split_source(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<SplitSource, String> {
        let node_id = &self.inner.config.node_id;
        let record = plan
            .replicas
            .iter()
            .find(|record| {
                record.shard_id == action.shard_id
                    && &record.node_id == node_id
                    && record.role == ShardReplicaRole::Primary as i32
            })
            .ok_or_else(|| {
                format!(
                    "the plan has no primary record of shard {:?} on this node",
                    action.shard_id
                )
            })?;
        if record.generation != action.source_generation {
            return Err(format!(
                "action {} was planned from generation {} but the source is at {}; waiting for \
                 the plane to replan",
                action.action_id, action.source_generation, record.generation
            ));
        }
        if action.hash_lo >= action.hash_hi {
            return Err(format!(
                "shard {:?} covers the single hash value {}; nothing to split",
                action.shard_id, action.hash_lo
            ));
        }
        let shard = self
            .served(&action.shard_id)
            .ok_or_else(|| format!("shard {:?} is not served on this node", action.shard_id))?;
        // The split reads the log beside the index, through the settle step.
        if shard.node.config().index_path.is_none() {
            return Err(format!("shard {:?} has no index path", action.shard_id));
        }
        Ok(SplitSource {
            node: shard.node,
            addr: shard.addr,
        })
    }

    /// The split's durable state: resumed for this action, refused for
    /// another, or started fresh with the children fixed.
    async fn load_or_start_split(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
        source: &SplitSource,
        dir: &Path,
    ) -> Result<SplitState, String> {
        let placed = self.placed(&action.shard_id);
        match SplitState::load(dir)? {
            Some(state) if state.action_id == action.action_id => return Ok(state),
            // The shard that was split is gone, and this one has its name.
            Some(state) if !state.is_open_for(placed.as_ref()) => {}
            Some(state) => {
                return Err(format!(
                    "shard {:?} has split state for action {} on disk; action {} cannot start \
                     until it is resolved ({})",
                    action.shard_id,
                    state.action_id,
                    action.action_id,
                    dir.display()
                ));
            }
            None => {}
        }
        let source_health = node_health(&source.addr, self.keepalive()).await?;
        if source_health.deleted_docs != 0 {
            return Err(format!(
                "shard {:?} has {} tombstones; the live split moves appends only, so compact it \
                 first",
                action.shard_id, source_health.deleted_docs
            ));
        }
        let children = self
            .plan_split_children(action, plan, rows_of(&source_health))
            .await?;
        let state = SplitState {
            action_id: action.action_id,
            shard_id: action.shard_id.clone(),
            source_generation: action.source_generation,
            target_generation: action.target_generation,
            children,
            built: false,
            live: None,
            fenced: false,
            completed: false,
        };
        state.write(dir)?;
        Ok(state)
    }

    /// A restart re-serves the children through `open_placed`; they must
    /// be up before the source is tailed into them.
    fn require_children_served(&self, state: &SplitState) -> Result<(), String> {
        for child in &state.children {
            if self.shard_addr(&child.shard_id).is_none() {
                return Err(format!(
                    "split child {:?} is not served; open the placed shards first",
                    child.shard_id
                ));
            }
        }
        Ok(())
    }

    /// The listeners of a node can have other addresses after a restart than
    /// the cursor of the tail names.
    fn refresh_addresses(&self, split: &mut Split<'_>) {
        let Some(live) = split.state.live.as_mut() else {
            return;
        };
        live.source.clone_from(&split.source.addr);
        for (child, live) in split.state.children.iter().zip(&mut live.children) {
            if let Some(addr) = self.shard_addr(&child.shard_id) {
                live.addr = addr;
            }
        }
    }

    /// One tail of the source into the children, made durable.
    async fn tail_once(&self, split: &mut Split<'_>) -> Result<LiveReshardState, String> {
        let live = split
            .state
            .live
            .clone()
            .ok_or_else(|| "split state has no live cursor".to_string())?;
        let live = catch_up_children_once_within(&live, self.keepalive()).await?;
        split.state.live = Some(live.clone());
        split.save()?;
        Ok(live)
    }

    async fn tail_children(&self, split: &mut Split<'_>) -> Result<(), String> {
        let mut lag = u64::MAX;
        for _ in 0..CATCH_UP_ROUNDS {
            let live = self.tail_once(split).await?;
            let source = node_health(&split.source.addr, self.keepalive()).await?;
            lag = source.wal_high_watermark.saturating_sub(live.source_clock);
            if lag <= self.inner.config.lag_bound {
                return Ok(());
            }
        }
        let waits = Self::open_row_of(split).map(|open| format!(" ({open})"));
        Err(format!(
            "split children of {:?} are still {lag} clocks behind after {CATCH_UP_ROUNDS} \
             rounds{}; continuing next tick",
            split.action.shard_id,
            waits.unwrap_or_default()
        ))
    }

    /// Which rows of the source are not whole, and what they wait for. No child
    /// gets the rows from there on before it is.
    fn open_row_of(split: &Split<'_>) -> Option<String> {
        let open = split.source.node.open_rows()?;
        let source = format!("the source {:?}", split.action.shard_id);
        Some(open_rows_told(&open, &source))
    }

    /// Fence the source and drain the last records: with no append able
    /// to land, the children's rows are the source's rows. Returns the
    /// fenced source's health.
    ///
    /// The fence lets the vector of a document that is there pass while the
    /// source drains. No child could get it later, so a source that still
    /// waits for it is not fenced, or gets its ingest back: it may never
    /// come.
    /// The same goes for a delete, which no child gets at all, and for a log
    /// that was rewritten, which no child can follow.
    async fn fence_and_drain(&self, split: &mut Split<'_>) -> Result<HealthResponse, String> {
        let action = split.action;
        let fence = split.state.fence();
        self.refuse_what_stays_behind(split).await?;
        if let Some(other) = split.source.node.ingest_fence().filter(|up| *up != fence) {
            return Err(format!(
                "the source {:?} is closed for another reason ({other}); continuing next tick",
                action.shard_id
            ));
        }
        split.source.node.fence_new_rows(fence);
        if !split.state.fenced {
            split.state.fenced = true;
            split.save()?;
        }
        // The tail refuses a delete, but that is not what the caller has to
        // hear.
        let live = self.tail_once(split).await;
        self.refuse_what_stays_behind(split).await?;
        let live = live?;
        let source = node_health(&split.source.addr, self.keepalive()).await?;
        if source.ingest_active {
            return Err(format!(
                "a stream that writes to the source {:?} is still open, and what it sends would \
                 not reach the children; continuing next tick",
                action.shard_id
            ));
        }
        if source.wal_high_watermark != live.source_clock {
            return Err(format!(
                "fenced source {:?} still moved: watermark {} past the children's clock {}",
                action.shard_id, source.wal_high_watermark, live.source_clock
            ));
        }
        Ok(source)
    }

    /// Refuse a source whose last row is not whole, that has a deleted row, or
    /// whose log was rewritten, and take the fence off it, from this tick or
    /// an earlier one. Which of these it is, if any, shows only once the rows
    /// that the last stop kept in the log are back.
    async fn refuse_what_stays_behind(&self, split: &mut Split<'_>) -> Result<(), String> {
        let shard = &split.action.shard_id;
        if !split.source.node.has_its_rows() {
            return Err(format!(
                "rows of the source {shard:?} are on their way back from its log; continuing next \
                 tick"
            ));
        }
        let source = node_health(&split.source.addr, self.keepalive()).await?;
        let live = split.state.live.as_ref();
        let refusal = if let Some(open) = Self::open_row_of(split) {
            format!("{open}, so its ingest stays open; continuing next tick")
        } else if source.deleted_docs != 0 {
            format!(
                "rows of the source {shard:?} were deleted since its split began, and the live \
                 split moves appends only, so its ingest stays open"
            )
        } else if live.is_some_and(|live| live.source_wal_generation != source.wal_generation) {
            format!(
                "the log of the source {shard:?} was rewritten since its split began, and the \
                 children cannot follow the new one, so its ingest stays open"
            )
        } else {
            return Ok(());
        };
        Self::take_the_fence_off(split)?;
        Err(refusal)
    }

    /// Refuse a source that an earlier tick fenced, while a stream to it is
    /// still open, and take the fence off for this tick. The stream may never
    /// end, and the fence holds off what every other client sends. The next
    /// tick tails what came meanwhile before it puts the fence up again.
    async fn refuse_an_older_stream(&self, split: &mut Split<'_>) -> Result<(), String> {
        if !node_health(&split.source.addr, self.keepalive())
            .await?
            .ingest_active
        {
            return Ok(());
        }
        Self::take_the_fence_off(split)?;
        Err(format!(
            "a stream that writes to the source {:?} has been open for a tick, so the source \
             takes other writes again; continuing next tick",
            split.action.shard_id
        ))
    }

    fn take_the_fence_off(split: &mut Split<'_>) -> Result<(), String> {
        split.source.node.lift_ingest_fence(&split.state.fence());
        if split.state.fenced {
            split.state.fenced = false;
            split.save()?;
        }
        Ok(())
    }

    /// The children as primaries at the target generation, once they are
    /// shown to hold exactly the fenced source's live rows; the source's
    /// final counts are reported first, so the plane checks the children
    /// against them.
    async fn split_outputs(
        &self,
        split: &Split<'_>,
        source: &HealthResponse,
    ) -> Result<Vec<ShardReplicaState>, String> {
        let mut child_rows = 0u64;
        let mut outputs = Vec::with_capacity(split.state.children.len());
        for child in &split.state.children {
            let served = self
                .served(&child.shard_id)
                .ok_or_else(|| format!("split child {:?} vanished", child.shard_id))?;
            let health = NodeService::health(&served.node, Request::new(HealthRequest {}))
                .await
                .map_err(|e| format!("health of child {:?}: {e}", child.shard_id))?
                .into_inner();
            child_rows = child_rows.saturating_add(rows_of(&health));
            let Some(mut output) = self.replica_state(&served, split.plan).await? else {
                return Err(format!(
                    "split child {:?} has no hash range",
                    child.shard_id
                ));
            };
            output.role = ShardReplicaRole::Primary as i32;
            output.ready = true;
            output.generation = split.action.target_generation;
            outputs.push(output);
        }
        self.report_shard_with(&split.action.shard_id, split.plan)
            .await?;
        let source_live = rows_of(source).saturating_sub(source.deleted_docs);
        if child_rows != source_live {
            return Err(format!(
                "split children of {:?} hold {child_rows} rows, the fenced source {source_live}; \
                 the split does not conserve the source and is not completed",
                split.action.shard_id
            ));
        }
        Ok(outputs)
    }

    /// The cutover: the children take rows from clients now, as primaries of
    /// `plan`. A child whose role a newer plan has decided is left to it, and
    /// the lead loop opens one that this misses.
    async fn open_children(&self, split: &Split<'_>, plan: &ClusterPlan) -> Result<(), String> {
        for child in &split.state.children {
            let mut role = self.role_of(&child.shard_id).await;
            let shard = self.served(&child.shard_id);
            let is_primary = self.is_primary_of(&child.shard_id, plan);
            let Some(shard) = shard.filter(|_| is_primary && role.admits(plan, self)) else {
                continue;
            };
            let mut turn = self.turn().await;
            self.lead_reported(&mut turn, &shard, plan).await?;
            role.decided(plan);
        }
        Ok(())
    }

    /// Complete the action; the plane replaces the source's record and
    /// publishes the topology. A refusal means the plane's record of the
    /// source is behind the fenced source: it is reported again (its
    /// counts no longer move) and the next tick completes.
    async fn complete_split(
        &self,
        split: &Split<'_>,
        outputs: Vec<ShardReplicaState>,
    ) -> Result<(), String> {
        self.before_complete().await;
        let action = split.action;
        let mut turn = self.turn().await;
        let told = self.complete_action(&mut turn, action.action_id, outputs);
        let answer = told.await;
        drop(turn);
        match answer? {
            Ok(plan) => self.open_children(split, &plan).await,
            Err(status) if status.code() == Code::FailedPrecondition => {
                self.inner
                    .stats
                    .completion_refusals
                    .fetch_add(1, Ordering::Relaxed);
                self.report_shard_with(&action.shard_id, split.plan).await?;
                Err(format!(
                    "split of {:?} refused by the plane: {}; the source is fenced and reported, \
                     retrying next tick",
                    action.shard_id,
                    status.message()
                ))
            }
            Err(status) => Err(format!(
                "complete split action {}: {status}",
                action.action_id
            )),
        }
    }
}
