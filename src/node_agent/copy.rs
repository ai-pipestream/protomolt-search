//! `COPY_REPLICA` and `DROP_REPLICA`: bootstrap a replica of a shard
//! here, or remove a retired copy.

use std::path::PathBuf;
use std::sync::atomic::Ordering;

use tonic::{Code, Request};

use crate::node::{open_rows_told, NodeServiceImpl};
use crate::pb::node_service_server::NodeService;
use crate::pb::{ClusterPlan, HealthRequest, PlacementAction, ShardReplicaRole, ShardReplicaState};

use super::host::node_health;
use super::last_rows::Asks;
use super::leaving::Goes;
use super::place::health_here;
use super::reports::Turn;
use super::{NodeAgent, PlacedShard, CATCH_UP_ROUNDS, COMPLETION_ROUNDS};
use crate::slot_range::rows_of;

/// What one completion attempt came to.
enum Completion {
    Done,
    /// The source moved since the last catch-up: sync again first.
    SourceMoved,
}

impl NodeAgent {
    /// `COPY_REPLICA`: place the shard, install the primary's image,
    /// catch up, report ready, and complete with counts that match the
    /// source at the completion clock. When the copy on the source is to go, this
    /// one asks for the last rows (`why_it_does_not_ask`) and waits until
    /// the source takes no more writes. When it fails after that, the source takes
    /// writes again for a while (`Asks::failed`). When this copy has become the
    /// primary before, see `complete_as_primary`.
    pub async fn execute_copy(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let source = copy_source(action, plan)?;
        if source.generation != action.source_generation {
            return Err(format!(
                "action {} was planned from generation {} but the source is at {}; waiting for \
                 the plane to replan",
                action.action_id, action.source_generation, source.generation
            ));
        }
        if self.is_primary_of(&action.shard_id, plan) {
            return self.complete_as_primary(action, source, plan).await;
        }
        let Err(why) = self.copy_from(action, source, plan).await else {
            return Ok(());
        };
        self.asks_of(&action.shard_id, Asks::failed);
        match self.asks_no_more(&action.shard_id, plan).await {
            Ok(()) => Err(why),
            Err(error) => Err(format!("{why}; {error}")),
        }
    }

    async fn copy_from(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let node = self.install_copy(action, source, plan).await?;
        let asks = action.hands_over && source.closed_for != action.action_id;
        let soon = asks.then(|| self.round());
        let behind = self
            .catch_up(&action.shard_id, source, CATCH_UP_ROUNDS, soon)
            .await?;
        let is_level = behind.clocks <= self.inner.config.lag_bound;
        if asks {
            if let Some(why) = self.why_it_does_not_ask(action, source, &behind).await? {
                self.asks_no_more(&action.shard_id, plan).await?;
                return Err(format!("{why}; continuing next tick"));
            }
        } else if !is_level {
            return Err(format!(
                "replica {:?} is still {} clocks behind {} after {CATCH_UP_ROUNDS} rounds{}; \
                 continuing next tick",
                action.shard_id,
                behind.clocks,
                source.addr,
                waits_there(&action.shard_id, &source.addr, self.keepalive()).await?
            ));
        }
        self.asks_of(&action.shard_id, Asks::begin);
        self.update_placed(&action.shard_id, |placed| {
            placed.asks_to_close_for = action.action_id;
            if is_level {
                placed.becomes_ready();
            }
        })?;
        self.report_shard_with(&action.shard_id, plan).await?;
        // The report makes it the primary if the source's node is lost.
        let plan = &self.plan().await?;
        let mut listed = plan.actions.iter();
        let Some(action) = listed.find(|it| it.action_id == action.action_id) else {
            // It goes on under another number, or was called off.
            return Ok(());
        };
        let source = copy_source(action, plan)?;
        if self.is_primary_of(&action.shard_id, plan) {
            return self.complete_as_primary(action, source, plan).await;
        }
        if !is_level || !self.has_the_last_rows(action, source) {
            return Ok(());
        }
        self.complete_caught_up(action, plan, &node, source).await
    }

    /// Complete only with counts that match the source now: a source
    /// that moved since the last catch-up is synced again first, and
    /// a completion the plane refuses (its record of the source is
    /// older or newer than the live source) is retried next tick.
    async fn complete_caught_up(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
        node: &NodeServiceImpl,
        source: &ShardReplicaState,
    ) -> Result<(), String> {
        self.before_complete().await;
        for _ in 0..COMPLETION_ROUNDS {
            match self.complete_copy(action, plan, node, source).await? {
                Completion::Done => return Ok(()),
                Completion::SourceMoved => continue,
            }
        }
        Err(format!(
            "source {} still has other rows than the copy after {COMPLETION_ROUNDS} \
             completion rounds{}; continuing next tick",
            source.addr,
            waits_there(&action.shard_id, &source.addr, self.keepalive()).await?
        ))
    }

    /// A copy of `source` as this node places it: the source's id range,
    /// limit included, so a copy promoted after a failover cannot take
    /// ids past the source's limit.
    pub(super) fn copy_placement(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
    ) -> PlacedShard {
        PlacedShard {
            shard_id: action.shard_id.clone(),
            collection: self.inner.config.collection.clone(),
            slot_offset: source.slot_offset,
            slot_limit: source.slot_limit,
            hash_lo: source.hash_lo,
            hash_hi: source.hash_hi,
            source_generation: action.target_generation,
            ..Default::default()
        }
    }

    /// Place the copy if it is new, and install the source's image when
    /// it has none of that node for the action's generation, or one whose log
    /// has ended. Returns the copy's node.
    ///
    /// A shard of that name can be here from a split that this node did not
    /// finish and another one did, at the same generation: its rows have
    /// other ids than those of the source, so it goes.
    async fn install_copy(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
        plan: &ClusterPlan,
    ) -> Result<NodeServiceImpl, String> {
        if self.awaits_its_split(&action.shard_id, plan) {
            let mut role = self.role_of(&action.shard_id).await;
            if !role.admits(plan, self) {
                return Err(super::worker::not_admitted(action, plan));
            }
            if let Some(shard) = self.served(&action.shard_id) {
                self.may_go(&shard)?;
            }
            let dropped = self.drop_placed(&action.shard_id).await;
            role.decided(plan);
            dropped?;
        }
        let placed = match self.placed(&action.shard_id) {
            Some(placed) => placed,
            None => {
                let placed = self.copy_placement(action, source);
                self.serve_placed(placed).await?;
                self.placed(&action.shard_id).expect("served above")
            }
        };
        let node = self
            .served(&action.shard_id)
            .map(|shard| shard.node)
            .ok_or_else(|| format!("shard {:?} vanished", action.shard_id))?;
        let is_current = placed.installed
            && placed.source_generation == action.target_generation
            && placed.goes_on_from(&source.node_id)
            && !placed.was_put_back(&health_here(&action.shard_id, &node).await?)
            && self.follows_the_log(&placed, source).await?;
        let has_rows = placed.installed || placed.ready;
        if !is_current && !(has_rows && self.is_primary_of(&action.shard_id, plan)) {
            // The source does not stop its writes for as long as this takes.
            self.asks_no_more(&action.shard_id, plan).await?;
            self.take_image(action, source, plan, &node).await?;
        }
        Ok(node)
    }

    /// Whether the log of `source` goes on from where `placed` has read it. A
    /// compaction starts another one, without what came before, and so do a
    /// promotion and a restore: the log's identity tells those apart.
    async fn follows_the_log(
        &self,
        placed: &PlacedShard,
        source: &ShardReplicaState,
    ) -> Result<bool, String> {
        let live = node_health(&source.addr, self.keepalive()).await?;
        Ok(placed.cursor_generation == live.wal_generation && placed.cursor_log == live.wal_log_id)
    }

    /// Whether the plan has the copy of `shard_id` here as the primary. It takes
    /// writes then that no other copy has, so no image goes over it.
    pub(super) fn is_primary_of(&self, shard_id: &str, plan: &ClusterPlan) -> bool {
        let record = self.record_here(shard_id, plan);
        record.is_some_and(|record| record.role() == ShardReplicaRole::Primary)
    }

    /// One completion round: sync once more, and complete when the copy's
    /// counts equal the live source's. The copy is still the one that follows in
    /// the turn of that catch-up then, and stays so until the plane has heard of
    /// it: one that was opened meanwhile has rows of clients.
    async fn complete_copy(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
        node: &NodeServiceImpl,
        source: &ShardReplicaState,
    ) -> Result<Completion, String> {
        let behind = self.catch_up(&action.shard_id, source, 1, None).await?;
        let local = NodeService::health(node, Request::new(HealthRequest {}))
            .await
            .map_err(|e| format!("local health: {e}"))?
            .into_inner();
        let live = node_health(&source.addr, self.keepalive()).await?;
        if rows_of(&local) != rows_of(&live) || local.deleted_docs != live.deleted_docs {
            self.inner
                .stats
                .stale_resyncs
                .fetch_add(1, Ordering::Relaxed);
            return Ok(Completion::SourceMoved);
        }
        let mut role = self.role_of(&action.shard_id).await;
        if !role.admits(plan, self) || node.follow_turn() != Some(behind.turn) {
            return Err(format!(
                "the copy of shard {:?} here does not follow in the turn of its catch-up any \
                 more; it is not reported as a finished copy",
                action.shard_id
            ));
        }
        let mut turn = self.turn().await;
        let shard = self
            .served(&action.shard_id)
            .ok_or_else(|| format!("shard {:?} vanished", action.shard_id))?;
        let Some(mut output) = self.replica_state(&shard, plan).await? else {
            return Err("placed shard has no hash range".to_string());
        };
        output.role = ShardReplicaRole::Replica as i32;
        output.ready = true;
        self.finish_copy((&mut turn, &mut role), action, output, &source.addr)
            .await?;
        Ok(Completion::Done)
    }

    /// Tell the plane that `output` is the copy which `action` asks for, and
    /// write that down. The caller holds the shard's role, which the plane's
    /// answer decides.
    pub(super) async fn finish_copy(
        &self,
        (turn, role): (&mut Turn<'_>, &mut super::roles::Role),
        action: &PlacementAction,
        output: ShardReplicaState,
        source_addr: &str,
    ) -> Result<(), String> {
        let outputs = vec![output];
        let answer = self.complete_action(turn, action.action_id, outputs);
        let plan = match answer.await? {
            Ok(plan) => plan,
            Err(status)
                if status.code() == Code::FailedPrecondition
                    && status.message().contains("differs from its source") =>
            {
                self.inner
                    .stats
                    .completion_refusals
                    .fetch_add(1, Ordering::Relaxed);
                return Err(format!(
                    "completion of action {} refused: {}; the copy is caught up to the live \
                     source and completes once the source's report agrees",
                    action.action_id,
                    status.message()
                ));
            }
            Err(status) => return Err(format!("complete action {}: {status}", action.action_id)),
        };
        self.update_placed(&action.shard_id, |placed| {
            placed.completed_action = action.action_id
        })?;
        self.asks_of(&action.shard_id, |asks| *asks = Asks::default());
        self.inner
            .stats
            .copies_completed
            .fetch_add(1, Ordering::Relaxed);
        eprintln!(
            "node {:?}: replica {:?} bootstrapped from {} (action {})",
            self.inner.config.node_id, action.shard_id, source_addr, action.action_id
        );
        // The writes of the shard wait for this. The completion was built while
        // the copy followed, so it placed the copy in the source's log: the copy
        // reports its own log as the primary first, as after a promotion. If
        // the plane does not hear it, the shard takes no rows, and the lead
        // loop tries again.
        let shard = self.served(&action.shard_id);
        let shard = shard.filter(|_| self.is_primary_of(&action.shard_id, &plan));
        if let Some(shard) = shard.filter(|_| role.admits(&plan, self)) {
            self.lead_reported(turn, &shard, &plan).await?;
            role.decided(&plan);
        }
        Ok(())
    }

    /// `DROP_REPLICA`: remove this node's retired copy. A copy the plane
    /// still lists as primary, or a shard from the configuration, is
    /// refused and the action stays pending.
    pub async fn execute_drop(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let node_id = &self.inner.config.node_id;
        if let Some(record) = plan
            .replicas
            .iter()
            .find(|record| record.shard_id == action.shard_id && &record.node_id == node_id)
        {
            if record.role == ShardReplicaRole::Primary as i32 {
                return Err(format!(
                    "refusing to drop shard {:?}: the plane lists this node's copy as its serving \
                     primary",
                    action.shard_id
                ));
            }
        }
        // Held until the files are gone, so the lead loop does not open the copy
        // meanwhile.
        let mut role = self.role_of(&action.shard_id).await;
        if !role.admits(plan, self) {
            return Err(super::worker::not_admitted(action, plan));
        }
        if let Some(shard) = self.served(&action.shard_id) {
            self.may_go(&shard)?;
        }
        let dropped = self.drop_placed(&action.shard_id).await;
        role.decided(plan);
        drop(role);
        if let Some(dir) = dropped? {
            eprintln!(
                "node {node_id:?}: dropped shard {:?} ({})",
                action.shard_id,
                dir.display()
            );
        }
        if self.is_leaving(&action.shard_id) {
            // A later round completes the action.
            return Ok(());
        }
        let mut turn = self.turn().await;
        self.complete_action(&mut turn, action.action_id, Vec::new())
            .await?
            .map_err(|e| format!("complete drop action {}: {e}", action.action_id))?;
        self.forget_removal(&action.shard_id)?;
        self.inner
            .stats
            .drops_completed
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Stop serving this node's placed copy of `shard_id` and remove its
    /// files, with the records of its split, which has ended without its source, and
    /// of its move. `None` when there is no copy, or when something still works on its
    /// files ([`Self::is_leaving`]). A shard from the configuration is refused, and so
    /// is a closed one.
    pub(super) async fn drop_placed(&self, shard_id: &str) -> Result<Option<PathBuf>, String> {
        let removed = {
            let mut shards = self.shards();
            match shards.get(shard_id) {
                Some(shard) if shard.placed.is_none() => {
                    return Err(format!(
                        "refusing to drop shard {shard_id:?}: it is configured statically on \
                         this node; remove it from the configuration instead"
                    ));
                }
                Some(_) => shards.remove(shard_id),
                None => None,
            }
        };
        match removed {
            None if self.is_leaving(shard_id) => Ok(None),
            None => self.check_not_closed(shard_id).map(|()| None),
            Some(shard) => {
                let is_gone = self.let_go(shard, Goes::Dropped).await?;
                let dir = self.shard_dir(shard_id)?;
                Ok(is_gone.then_some(dir))
            }
        }
    }
}

/// Which rows of the primary at `addr` are not whole, for a message, or nothing.
/// No copy gets the rows from there on before they are.
async fn waits_there(
    shard_id: &str,
    addr: &str,
    keepalive: crate::http2::Keepalive,
) -> Result<String, String> {
    let open = node_health(addr, keepalive).await?.open_rows;
    let told = |open| open_rows_told(&open, &format!("shard {shard_id:?}"));
    Ok(open.map_or_else(String::new, |open| format!(" ({})", told(open))))
}

/// The plan's record of the copy's source: the action's source node,
/// else the shard's primary.
fn copy_source<'a>(
    action: &PlacementAction,
    plan: &'a ClusterPlan,
) -> Result<&'a ShardReplicaState, String> {
    plan.replicas
        .iter()
        .find(|record| {
            record.shard_id == action.shard_id && record.node_id == action.source_node_id
        })
        .or_else(|| {
            plan.replicas.iter().find(|record| {
                record.shard_id == action.shard_id
                    && record.role == ShardReplicaRole::Primary as i32
            })
        })
        .ok_or_else(|| {
            format!(
                "the plan has no record of shard {:?} on source node {:?}",
                action.shard_id, action.source_node_id
            )
        })
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
