//! A shard that this node hands over to another one. It stops taking writes
//! from clients once the copy there has caught up, so that the last catch-up of
//! the copy has every row, and it takes none after the move.
//!
//! It stops for one action, by its number, and the plane completes that action
//! only then. To take writes again it asks the plane, which gives the action
//! another number or says that the shard has moved. So whatever the two nodes
//! and their reports do at the same time, no row comes after what the new
//! primary has gone by.
//!
//! The agent writes the number down, `<root>/moves/<shard_id>`, because the node
//! can start again in between, and clients with the old routes can be there
//! before the plane.
//!
//! When the old node is lost before that, the copy takes over with the rows that
//! it has, and takes nothing more from the old one. That one closes its copy when
//! it is back, and gives it up if the new primary lacks none of its rows.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::node::{Closing, NodeServiceImpl};
use crate::pb::{
    ClusterNodeState, ClusterPlan, PlacementAction, PlacementActionKind, ShardReplicaRole,
    ShardReplicaState,
};
use crate::replication::{is_behind_within, ReplicaCursor};

use super::files::{is_absent, remove_mark};
use super::host::node_health;
use super::reports::Turn;
use super::state::OpenedWith;
use super::state::{check_path_component, collection_root, load_toml, publish_toml, MOVES_DIR};
use super::{NodeAgent, PlacedShard, ServedShard};

/// Why such a shard takes no writes.
pub(super) const MOVES: &str = "the shard moves to another node";

/// The record of a closed shard.
#[derive(Serialize, Deserialize)]
struct Closed {
    /// The action that it is closed for.
    action: u64,
}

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
        node.close_for_a_move(MOVES);
    }
}

/// Whether the target of `action` has caught up and waits for the last rows.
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
                && copy.asks_to_close_for == action.action_id
        })
}

/// The action for which node `node_id` takes no writes for its copy of `shard_id`,
/// if `plan` has one: the target of a move waits for the last rows, another node
/// has taken the shard over while this one was lost, or the copy is to go.
pub(crate) fn closes_for<'a>(
    node_id: &str,
    shard_id: &str,
    plan: &'a ClusterPlan,
) -> Option<&'a PlacementAction> {
    let mut copies = plan.replicas.iter();
    let record = copies.find(|copy| copy.shard_id == shard_id && copy.node_id == node_id);
    let is_replaced = record.is_some_and(|copy| copy.role() != ShardReplicaRole::Primary);
    let gives_up = |action: &&PlacementAction| match action.kind() {
        PlacementActionKind::DropReplica => action.target_node_id == node_id,
        _ => {
            action.hands_over
                && action.source_node_id == node_id
                && (is_replaced || is_awaited(action, plan))
        }
    };
    let mut actions = plan.actions.iter();
    actions.find(|action| action.shard_id == shard_id && gives_up(action))
}

/// Whether nobody can write to the shard of `action` until its target has the
/// last rows.
fn holds_up_writes(action: &PlacementAction, plan: &ClusterPlan) -> bool {
    let mut copies = plan.replicas.iter();
    let is_from_the_primary = copies.any(|copy| {
        copy.shard_id == action.shard_id
            && copy.node_id == action.source_node_id
            && copy.role() == ShardReplicaRole::Primary
    });
    is_from_the_primary && is_awaited(action, plan)
}

/// Whether a node can be busy with `action` for longer than a round.
pub(super) fn can_take_long(action: &PlacementAction, plan: &ClusterPlan) -> bool {
    match action.kind() {
        PlacementActionKind::CopyReplica => !holds_up_writes(action, plan),
        PlacementActionKind::SplitShard => true,
        _ => false,
    }
}

impl NodeAgent {
    /// Whether `action` can take long, and a shard that moves to or from this
    /// node waits for its last rows by now. That shard takes no writes until
    /// this node has done its part, so the action has to wait.
    pub(super) fn waits_for_a_move(&self, action: &PlacementAction, plan: &ClusterPlan) -> bool {
        let node_id = &self.inner.config.node_id;
        let is_here =
            |it: &PlacementAction| [&it.source_node_id, &it.target_node_id].contains(&node_id);
        let mut actions = plan.actions.iter();
        can_take_long(action, plan) && actions.any(|it| is_here(it) && holds_up_writes(it, plan))
    }

    /// Close each shard that another node is ready to take over, and open one
    /// again whose move was called off. A copy takes writes while it is the primary.
    pub(super) async fn settle_moves(&self, plan: &ClusterPlan) -> Result<(), String> {
        self.take_what_is_due(plan).await;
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

    /// [`Self::settle_move_by`], unless the role of the shard was decided by a
    /// plan newer than `plan` in the meantime.
    async fn settle_move(&self, shard: &ServedShard, plan: &ClusterPlan) -> Result<(), String> {
        let mut role = self.role_of(&shard.shard_id).await;
        if !role.admits(plan, self) {
            return Ok(());
        }
        let shard = self
            .served(&shard.shard_id)
            .unwrap_or_else(|| shard.snapshot());
        let settled = self.settle_move_by(&shard, plan).await;
        role.decided(plan);
        settled.map(drop)
    }

    /// Close the shard, open it, or let it follow, as `plan` has it. Whether
    /// that changed what clients can do.
    async fn settle_move_by(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        let (node_id, shard_id) = (&self.inner.config.node_id, &shard.shard_id);
        if let Some(action) = closes_for(node_id, shard_id, plan) {
            if action.kind() == PlacementActionKind::DropReplica {
                self.may_go(shard)?;
            }
            if self.is_primary_of(shard_id, plan) && !self.closes_behind_whole_rows(shard)? {
                return Ok(true);
            }
            self.close(shard, action.action_id)?;
            return match action.kind() {
                PlacementActionKind::DropReplica => Ok(true),
                // The move waits for this report.
                _ => self.report_shard_with(shard_id, plan).await.map(|_| true),
            };
        }
        if self.is_primary_of(shard_id, plan) {
            return self.take_the_lead(shard, plan).await;
        }
        if self.record_here(shard_id, plan).is_none() {
            return Ok(false);
        }
        self.follow(shard, primary_addr(shard_id, plan)).await
    }

    /// The copy here follows another, at `primary_addr` as far as the plan says.
    /// Its node writes down first that it takes no rows of clients any more: one
    /// that starts again in between does not let them in. Whether it took rows
    /// from clients before. The caller holds the shard's [`super::roles::Role`].
    pub(super) async fn follow(
        &self,
        shard: &ServedShard,
        primary_addr: Option<&str>,
    ) -> Result<bool, String> {
        if self
            .placed(&shard.shard_id)
            .is_some_and(|placed| placed.open)
        {
            self.update_placed(&shard.shard_id, |placed| placed.open = false)?;
        }
        follow(&shard.node, primary_addr).await
    }

    /// The copy here is the primary in `plan`, and no move closes it: clients
    /// write to it. Whether they could not before.
    pub(super) async fn take_the_lead(
        &self,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        shard.node.let_new_rows_in();
        let reopened = shard.node.keeps_clients_out(MOVES);
        let mut turn = self.turn().await;
        if reopened {
            // open_again has told the plane, as the primary in its own log. The
            // turn covers the lead too: a report between the two, with a plan
            // from before, would place the copy in the log it followed.
            self.open_again(&mut turn, shard, plan).await?;
            #[cfg(test)]
            self.at_point(super::TestPoint::BeforeTheReopenedLeads)
                .await;
            self.lead(shard).await?;
            return Ok(true);
        }
        self.lead_reported(&mut turn, shard, plan).await
    }

    /// Whether the primary is closed for clients now. While a row lacks its vector
    /// or its document, or a call is under way, they bring that and begin nothing
    /// new. When nothing comes for a row, they are let in again, and this fails.
    fn closes_behind_whole_rows(&self, shard: &ServedShard) -> Result<bool, String> {
        match shard.node.close_after_open_rows(MOVES) {
            Closing::Closed => Ok(true),
            Closing::WaitsForClients => Ok(false),
            Closing::WaitsForItsRows => {
                Err("its rows are on their way back from its log".to_string())
            }
            Closing::GivenUp => Err(
                "a row lacks its vector or its document, and none has become whole for a round. \
                 So the shard takes new rows again, and does not move yet"
                    .to_string(),
            ),
        }
    }

    /// Let clients begin new rows wherever a shard still waited for open ones. The
    /// plane has not heard of that and does not have to.
    pub(super) fn let_new_rows_in(&self) {
        for shard_id in self.shard_ids() {
            if let Some(shard) = self.served(&shard_id) {
                shard.node.let_new_rows_in();
            }
        }
    }

    /// [`Self::lead`], after the plane has heard the copy as the primary in its
    /// own log ([`Self::report_before_leading`]). Every way a copy here comes
    /// to lead goes through this: a promotion, a forced one, a move's hand-over
    /// and a split's children. A copy that leads already reports nothing new,
    /// and one that a move had closed has reported in `open_again`.
    pub(super) async fn lead_reported(
        &self,
        turn: &mut super::reports::Turn<'_>,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<bool, String> {
        self.report_before_leading(turn, shard, plan).await?;
        self.lead(shard).await
    }

    /// The copy here is the primary one. From now on it can have rows that no other
    /// has, so its node writes that down before it lets clients in; what an image
    /// or a catch-up writes after that does not say otherwise, because it goes by
    /// the turn that this ends. Whether the copy followed another before. The
    /// caller holds the shard's [`super::roles::Role`]. Production paths call it
    /// through [`Self::lead_reported`]; a test opens a copy without a plane.
    pub(super) async fn lead(&self, shard: &ServedShard) -> Result<bool, String> {
        let placed = self.placed(&shard.shard_id);
        let followed = placed
            .as_ref()
            .filter(|placed| !placed.leads)
            .map(|placed| (placed.cursor_log.clone(), placed.cursor_generation));
        let wrote = placed
            .is_some_and(|placed| !placed.leads || !placed.open || placed.closed_for_move != 0);
        if wrote {
            self.update_placed(&shard.shard_id, |placed| {
                placed.leads = true;
                placed.open = true;
                placed.closed_for_move = 0;
            })?;
        }
        let node = shard.node.clone();
        let led = tokio::task::spawn_blocking(move || node.lead_holding()).await;
        let held = led.map_err(|error| format!("open the shard: {error}"))?;
        // The copy leads from here on, so no error. Without the counts the copy
        // action of the old primary waits for an operator, as it did before.
        let opened = held
            .zip(followed)
            .filter(|((vectors, documents, _), _)| vectors + documents > 0);
        if let Some(((vector_slots, document_slots, deleted), (log, generation))) = opened {
            let held = OpenedWith {
                log,
                generation,
                vector_slots,
                document_slots,
                deleted,
            };
            let noted = |placed: &mut PlacedShard| placed.opened_with = Some(held);
            if let Err(error) = self.update_placed(&shard.shard_id, noted) {
                eprintln!(
                    "node {:?}: shard {:?} leads, and what it held then is not written down: \
                     {error}. A copy action that the opening cut off waits for an operator",
                    self.node_id(),
                    shard.shard_id
                );
            }
        }
        Ok(held.is_some() || wrote)
    }

    /// The plane hears of it first, and refuses when the shard has moved: `plan`
    /// can be older than that.
    async fn open_again(
        &self,
        turn: &mut Turn<'_>,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let opened = || async {
            let replica = self.replica_state(shard, plan).await?;
            Ok(replica.map(|replica| ShardReplicaState {
                closed_for: 0,
                ..replica
            }))
        };
        self.send_report(turn, opened).await?;
        self.lift(turn, shard)
    }

    /// Under the turn, so the next one who tells the plane of the shard finds it
    /// open.
    fn lift(&self, _turn: &Turn<'_>, shard: &ServedShard) -> Result<(), String> {
        if self.placed(&shard.shard_id).is_some() {
            self.update_placed(&shard.shard_id, |placed| placed.closed_for_move = 0)?;
        }
        self.forget_move(&shard.shard_id)?;
        shard.node.lift_ingest_fence(MOVES);
        Ok(())
    }

    /// Every row that a client has written is in the shard after this, or
    /// refused.
    pub(super) fn close(&self, shard: &ServedShard, action: u64) -> Result<(), String> {
        if self.closed_for(shard) == action {
            return Ok(());
        }
        if self.placed(&shard.shard_id).is_some() {
            self.update_placed(&shard.shard_id, |placed| placed.closed_for_move = action)?;
        }
        let record = self.record_of_move(&shard.shard_id)?;
        let dir = record.parent().expect("it is in the folder of the moves");
        let text = toml::to_string(&Closed { action });
        let text = text.map_err(|error| format!("encode {}: {error}", record.display()))?;
        publish_toml(dir, &record, &text)?;
        shard.node.close_for_a_move(MOVES);
        Ok(())
    }

    /// Why the copy of `shard` here may not be removed, if it may not: clients
    /// write to it. A copy that a move or a takeover replaces is closed, or
    /// follows, before the plane asks for its removal. One that does neither has
    /// its removal from a plan that does not know of its rows, such as one of a
    /// control plane restored from an older backup. One that a plan named as
    /// replaced takes no rows from clients ([`super::replaced`]).
    pub(super) fn may_go(&self, shard: &ServedShard) -> Result<(), String> {
        let placed = self.placed(&shard.shard_id);
        let open = placed.is_some_and(|it| it.open && it.closed_for_move == 0 && !it.replaced);
        match open && self.closed_for(shard) == 0 {
            true => Err(format!(
                "the copy of shard {:?} here takes rows from clients, and no move has closed \
                 it, so it is not removed",
                shard.shard_id
            )),
            false => Ok(()),
        }
    }

    /// The action that `shard` is closed for, and 0 when clients can write to it
    /// or nobody knows any more.
    pub(super) fn closed_for(&self, shard: &ServedShard) -> u64 {
        if !shard.node.keeps_clients_out(MOVES) {
            return 0;
        }
        let record = self.record_of_move(&shard.shard_id);
        let closed = record.and_then(|record| load_toml::<Closed>(&record));
        closed.ok().flatten().map_or(0, |closed| closed.action)
    }

    /// The shard takes writes again, or is no longer here.
    pub(super) fn forget_move(&self, shard_id: &str) -> Result<(), String> {
        remove_mark(&self.record_of_move(shard_id)?)
    }

    fn record_of_move(&self, shard_id: &str) -> Result<PathBuf, String> {
        let config = &self.inner.config;
        record_of_move(&config.data_dir, &config.collection, shard_id)
    }

    /// Whether the plan has `source` as closed for `action`, or its copy stays.
    /// Its node closes it when it sees that this copy waits, so a later plan says
    /// so. However old that plan is: the plane does not take the end of an action
    /// for which the source has let clients in again.
    pub(super) fn has_the_last_rows(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
    ) -> bool {
        if !action.hands_over || source.closed_for == action.action_id {
            return true;
        }
        eprintln!(
            "node {:?}: the copy of shard {:?} waits until node {:?} takes no more writes for it \
             (action {})",
            self.inner.config.node_id, action.shard_id, source.node_id, action.action_id
        );
        false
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
        if !self.has_the_last_rows(action, source) {
            return Ok(());
        }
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
            log_id: placed.cursor_log.clone(),
            log_earlier: Vec::new(),
        };
        // The old primary is asked before the role is taken: it may answer late
        // or not at all, and the lead loop waits for no one's role.
        let role_turn = shard.node.role_turn();
        #[cfg(test)]
        self.at_point(super::TestPoint::BeforeTheQuestion).await;
        let behind = is_behind_within(&cursor, self.keepalive()).await?;
        if behind {
            if let Some(why) = self.why_the_source_has_more(&placed, addr).await? {
                return Err(format!(
                    "node {from:?} has taken writes for shard {shard_id:?} that the primary may \
                     lack ({why}), so the old copy there is not given up"
                ));
            }
        }
        let mut role = self.role_of(shard_id).await;
        if !role.admits(plan, self) {
            return Err(format!(
                "a newer plan has decided the role of shard {shard_id:?} here; continuing next tick"
            ));
        }
        let unchanged = self.placed(shard_id).as_ref() == Some(&placed);
        if !unchanged || shard.node.role_turn() != role_turn {
            return Err(format!(
                "the role or the record of shard {shard_id:?} here changed while node {from:?} was \
                 asked about its rows; continuing next tick"
            ));
        }
        let mut turn = self.turn().await;
        let Some(mut output) = self.replica_state(&shard, plan).await? else {
            return Err(format!("shard {shard_id:?} has no hash range"));
        };
        output.role = ShardReplicaRole::Replica as i32;
        self.finish_copy((&mut turn, &mut role), action, output, addr)
            .await
    }
}

impl NodeAgent {
    /// Why the node at `addr` may have rows that the copy lacks, if it may. A
    /// catch-up that the opening cut off leaves the cursor behind what the copy
    /// applied; [`OpenedWith`] says why the counts in the same log tell what the
    /// cursor does not, and why they tell nothing in another.
    async fn why_the_source_has_more(
        &self,
        placed: &PlacedShard,
        addr: &str,
    ) -> Result<Option<String>, String> {
        let Some(held) = &placed.opened_with else {
            return Ok(Some("its log goes on past the cursor".to_string()));
        };
        let source = node_health(addr, self.keepalive()).await?;
        if !source.wal_clocked
            || source.wal_log_id != held.log
            || source.wal_generation != held.generation
        {
            return Ok(Some(format!(
                "it writes log {:?} generation {} now, and the primary opened on log {:?} \
                 generation {}: a compaction, restart or restore since, so its rows can't be \
                 counted against the primary's",
                source.wal_log_id, source.wal_generation, held.log, held.generation
            )));
        }
        let now = (
            source.num_vectors,
            source.document_slots,
            source.deleted_docs,
        );
        let then = (held.vector_slots, held.document_slots, held.deleted);
        Ok((now != then).then(|| {
            format!(
                "it holds vector slots, document slots and deleted rows {now:?}, and the primary \
                 opened with {then:?} of the same log"
            )
        }))
    }
}

/// Let `node` follow a primary, on a thread that may wait for the shard's
/// writes. Whether it took rows from clients before.
pub(super) async fn follow(
    node: &crate::node::NodeServiceImpl,
    primary_addr: Option<&str>,
) -> Result<bool, String> {
    let (node, primary_addr) = (node.clone(), primary_addr.map(str::to_string));
    tokio::task::spawn_blocking(move || node.follow_a_primary(primary_addr.as_deref()))
        .await
        .map_err(|error| format!("let the shard follow: {error}"))
}

/// Where the primary copy of the shard is, as far as `plan` says.
fn primary_addr<'a>(shard_id: &str, plan: &'a ClusterPlan) -> Option<&'a str> {
    let mut copies = plan.replicas.iter();
    let primary =
        copies.find(|copy| copy.shard_id == shard_id && copy.role() == ShardReplicaRole::Primary);
    primary.map(|primary| primary.addr.as_str())
}
