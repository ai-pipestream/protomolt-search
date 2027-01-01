//! The worker pass: the plan's actions for this node, then the placed
//! replicas kept caught up with their primaries.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::pb::{
    ClusterPlan, HealthResponse, PlacementAction, PlacementActionKind, ShardReplicaRole,
    ShardReplicaState,
};
use crate::replication::{sync_once_within, ReplicaCursor};
use crate::wal::MadeFrom;

use super::host::node_health;
use super::moves::can_take_long;
use super::place::{health_here, Held};
use super::state::PlacedShard;
use super::NodeAgent;

/// A placed copy has read the log of its source up to `cursor`, and holds what `held` says.
fn stands_at(placed: &mut PlacedShard, cursor: &ReplicaCursor, held: Held) {
    // The note belongs to the log it was read for: under another name
    // it says nothing until the source states it for that one.
    if placed.cursor_log != cursor.log_id || placed.cursor_generation != cursor.wal_generation {
        placed.cursor_log_made_from = None;
    }
    placed.cursor_generation = cursor.wal_generation;
    placed.cursor_clock = cursor.clock;
    placed.cursor_log = cursor.log_id.clone();
    // With the records: a copy in a log that states no earlier
    // identity would be compared with none in them.
    placed.cursor_log_earlier.clone_from(&cursor.log_earlier);
    placed.holds(held);
    // The source's live log goes on from where the copy stood (it refuses a
    // place past a cut), so the copy has nothing that the source lacks. A
    // mark left by the image of another node would stay for good: this copy
    // needs no image that would clear it.
    placed.keeps_its_rows.clear();
}

/// Why a copy whose rows were replaced from outside does not read on.
fn put_back(shard_id: &str) -> String {
    format!(
        "the rows of the copy of shard {shard_id:?} here were replaced since it noted how far it \
         had read, as by a backup restored onto it, so nobody knows what it lacks. Give it up to \
         have it copied anew, or promote it by force to keep what it has"
    )
}

/// What a copy lacks after a round of its catch-up.
pub(super) struct Behind {
    /// How far the primary's log is ahead of it, counted in the log's clock.
    pub(super) clocks: u64,
    /// Whether another round would bring the copy closer.
    pub(super) comes_closer: bool,
    /// The turn the copy followed in: that of every round.
    pub(super) turn: u64,
}

impl NodeAgent {
    /// One worker pass: try the closed shards again, read the plan, remove what
    /// was still worked on, end or
    /// reopen what earlier splits left, stop the writes to the shards that move
    /// to another node, execute the actions assigned to this node in order, and
    /// keep placed replicas caught up. Every action runs even after one fails,
    /// but none that can take long while a shard waits for the end of its move;
    /// the first failure is returned.
    pub async fn run_once(&self) -> Result<(), String> {
        self.reopen_closed().await;
        let plan = self.plan().await;
        let plan = plan.inspect_err(|_| self.let_new_rows_in())?;
        let mut first_error = None;
        let node_id = &self.inner.config.node_id;
        let settled = [
            self.end_leaving(),
            self.keep_out_replaced(&plan).await,
            self.settle_splits(&plan).await,
            self.settle_moves(&plan).await,
        ];
        for error in settled.into_iter().filter_map(Result::err) {
            eprintln!("node {node_id:?}: {error}");
            first_error.get_or_insert(error);
        }
        for action in plan
            .actions
            .iter()
            .filter(|action| &action.target_node_id == node_id)
        {
            if let Err(error) = self.execute(action.action_id).await {
                eprintln!(
                    "node {node_id:?}: action {} on shard {:?}: {error}",
                    action.action_id, action.shard_id
                );
                first_error.get_or_insert(error);
            }
        }
        let followed = match self.plan().await {
            Ok(plan) => self.follow_primaries(&plan).await,
            Err(error) => Err(error),
        };
        if let Err(error) = followed {
            first_error.get_or_insert(error);
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The plan of this round can be as old as the copies made in it. The plane
    /// can have taken the action back since, or made a copy here the primary, so
    /// each action goes by a plan of its own.
    async fn execute(&self, action_id: u64) -> Result<(), String> {
        let plan = &self.plan().await?;
        let mut listed = plan.actions.iter();
        match listed.find(|listed| listed.action_id == action_id) {
            Some(action) => self.carry_out(action, plan).await,
            None => Ok(()),
        }
    }

    pub(super) async fn carry_out(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        if self.waits_for_a_move(action, plan) {
            return Ok(());
        }
        // A plan that may not decide the role of the copy here orders nothing
        // for it: after a restore of the plane from a backup, its actions can be
        // undone already. The steps that decide check again when they do.
        if !self.role_of(&action.shard_id).await.admits(plan, self) {
            return Err(not_admitted(action, plan));
        }
        if can_take_long(action, plan) {
            // Nobody looks after them for as long as that.
            self.let_new_rows_in();
        }
        match PlacementActionKind::try_from(action.kind) {
            Ok(PlacementActionKind::CopyReplica) => self.execute_copy(action, plan).await,
            Ok(PlacementActionKind::DropReplica) => self.drop_if_not_needed(action, plan).await,
            Ok(PlacementActionKind::SplitShard) => self.execute_split(action, plan).await,
            other => {
                self.log_unhandled(action, other.ok());
                Ok(())
            }
        }
    }

    /// The plane may have the removal listed because of other copies on this node.
    async fn drop_if_not_needed(
        &self,
        action: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        if let Some(copy) = self.not_ready_after_all(action, plan).await? {
            return Err(format!(
                "shard {:?} is not removed yet: the plane counts on the copy of {copy:?} here, \
                 which is not ready",
                action.shard_id
            ));
        }
        self.execute_drop(action, plan).await
    }

    /// Another shard with rows of the one that `removal` is for, whose copy here
    /// is ready for the plane and not in fact, if there is one. Those are the
    /// copies that the plane can have counted on. One with other rows is no
    /// reason to wait: it can be lost for good.
    async fn not_ready_after_all(
        &self,
        removal: &PlacementAction,
        plan: &ClusterPlan,
    ) -> Result<Option<String>, String> {
        let node_id = &self.inner.config.node_id;
        let has_its_rows = |it: &ShardReplicaState| {
            it.shard_id != removal.shard_id
                && it.hash_lo <= removal.hash_hi
                && removal.hash_lo <= it.hash_hi
        };
        for copy in plan.replicas.iter().filter(|it| &it.node_id == node_id) {
            if !copy.ready || !has_its_rows(copy) {
                continue;
            }
            let state = match self.served(&copy.shard_id) {
                Some(shard) => self.replica_state(&shard, plan).await?,
                None => None,
            };
            if !state.is_some_and(|state| state.ready) {
                return Ok(Some(copy.shard_id.clone()));
            }
        }
        Ok(None)
    }

    /// An action this worker does not handle stays pending; it is logged
    /// once.
    fn log_unhandled(&self, action: &PlacementAction, kind: Option<PlacementActionKind>) {
        let first = self
            .inner
            .unhandled
            .lock()
            .expect("unhandled lock")
            .insert(action.action_id);
        if !first {
            return;
        }
        self.inner
            .stats
            .unhandled_actions
            .fetch_add(1, Ordering::Relaxed);
        eprintln!(
            "node {:?}: action {} ({}) on shard {:?} is not handled by this worker; it stays \
             pending",
            self.inner.config.node_id,
            action.action_id,
            kind.map(|kind| kind.as_str_name().to_string())
                .unwrap_or_else(|| format!("kind {}", action.kind)),
            action.shard_id
        );
    }

    /// Placed replicas that are ready keep following their primary between plan
    /// changes: searches go to them, whether the plane took their copy action as
    /// done, still lists it, or called it off. One that is not ready is looked at for rows
    /// that only it has. Every replica is tried, all at once, so a primary that does not
    /// answer holds up only its own copies; the first failure is returned.
    pub(super) async fn follow_primaries(&self, plan: &ClusterPlan) -> Result<(), String> {
        let node_id = &self.inner.config.node_id;
        let mut following = Vec::new();
        for shard_id in self.shard_ids() {
            let Some(placed) = self.placed(&shard_id) else {
                continue;
            };
            // Without `installed` the cursor can be that of another image.
            if !placed.installed {
                continue;
            }
            let Some(primary) = plan.replicas.iter().find(|record| {
                record.shard_id == shard_id
                    && record.role == ShardReplicaRole::Primary as i32
                    && &record.node_id != node_id
            }) else {
                continue;
            };
            // The primary of a plan that may not decide the role here is no
            // source to follow: after a restore it can be the old one.
            if !self.role_of(&shard_id).await.admits(plan, self) {
                continue;
            }
            if placed.ready {
                self.ends_what_was_called_off(&shard_id, plan);
            }
            let goes_on = placed.goes_on_from(&primary.node_id);
            following.push(Box::pin(async move {
                let followed =
                    match goes_on {
                        _ if !placed.ready => self.looks_for_rows_of_its_own(primary).await,
                        true => self.catch_up(&shard_id, primary, 1, None).await.map(drop),
                        false => Err("it has rows that are not from there, so it needs its image"
                            .to_string()),
                    };
                followed.map_err(|error| {
                    eprintln!(
                        "node {node_id:?}: replica {shard_id:?} catch-up from {}: {error}",
                        primary.addr
                    );
                    error
                })
            }));
        }
        let followed = crate::analyzer::join_all(&mut following).await;
        followed
            .into_iter()
            .find_map(Result::err)
            .map_or(Ok(()), Err)
    }

    /// A copy that waits for the last rows of a hand-over waits no more once `plan`
    /// lists no action for it. How long it waited counts when a hand-over fails
    /// ([`super::last_rows::Asks::failed`]), and a later one has its own time.
    fn ends_what_was_called_off(&self, shard_id: &str, plan: &ClusterPlan) {
        let node_id = &self.inner.config.node_id;
        let mut actions = plan.actions.iter();
        if !actions.any(|it| it.shard_id == shard_id && &it.target_node_id == node_id) {
            self.asks_of(shard_id, |asks| asks.since = None);
        }
    }

    /// Run `sync_once` from the persisted cursor until the primary's
    /// watermark is within the lag bound, at most `rounds` times. With `soon`
    /// also until a round took less than that, or no less than the one before it.
    /// What syncs the files takes the same time in every round, however few rows
    /// are left, so on a slow disk no further round brings the copy closer.
    pub(super) async fn catch_up(
        &self,
        shard_id: &str,
        primary: &ShardReplicaState,
        rounds: u32,
        soon: Option<Duration>,
    ) -> Result<Behind, String> {
        let shard = self
            .served(shard_id)
            .ok_or_else(|| format!("shard {shard_id:?} is not served here"))?;
        // The turn first: a cursor or a count read before it can be of a copy
        // that clients wrote to since.
        let turn = shard.node.follow_turn().ok_or_else(|| {
            format!("the copy of shard {shard_id:?} here is the primary, and follows no other")
        })?;
        let placed = self
            .placed(shard_id)
            .ok_or_else(|| format!("shard {shard_id:?} is configured, not placed"))?;
        if placed.was_put_back(&health_here(shard_id, &shard.node).await?) {
            return Err(put_back(shard_id));
        }
        // sync_once refuses a primary whose live log is not the cursor's:
        // after a promotion the new primary numbers its own log.
        let mut cursor = ReplicaCursor {
            primary: primary.addr.clone(),
            replica: shard.addr,
            wal_generation: placed.cursor_generation,
            clock: placed.cursor_clock,
            log_id: placed.cursor_log,
            log_earlier: placed.cursor_log_earlier,
        };
        let mut behind = Behind {
            clocks: u64::MAX,
            comes_closer: true,
            turn,
        };
        let mut last = Duration::MAX;
        for _ in 0..rounds {
            let began = Instant::now();
            cursor = sync_once_within(&cursor, self.keepalive(), Some(turn)).await?;
            let _role = self.role_of(shard_id).await;
            let health = health_here(shard_id, &shard.node).await?;
            // A backup can have come during the round, and the new note would hide it.
            let noted = self.placed(shard_id);
            if noted.is_some_and(|it| it.was_put_back(&health)) {
                return Err(put_back(shard_id));
            }
            if shard.node.follow_turn() != Some(turn) {
                return Err(format!(
                    "the copy of shard {shard_id:?} here stopped following in turn {turn} during \
                     its catch-up; its cursor stays where it was"
                ));
            }
            self.update_placed(shard_id, |placed| {
                stands_at(placed, &cursor, Held::of(&health))
            })?;
            let source = node_health(&primary.addr, self.keepalive()).await?;
            self.note_origin_of_log(shard_id, &source)?;
            let since = began.elapsed();
            let is_soon = soon.is_some_and(|soon| is_close(since, last, soon));
            last = since;
            let clocks = source.wal_high_watermark.saturating_sub(cursor.clock);
            behind = Behind {
                clocks,
                comes_closer: clocks > self.inner.config.lag_bound && !is_soon,
                turn,
            };
            if !behind.comes_closer {
                break;
            }
        }
        Ok(behind)
    }

    /// Write down which log a compaction made the one from that the copy reads,
    /// by what its source says. When that is in another log by now, it says
    /// nothing about this one.
    pub(super) fn note_origin_of_log(
        &self,
        shard_id: &str,
        source: &HealthResponse,
    ) -> Result<(), String> {
        let placed = self.placed(shard_id);
        let Some(placed) = placed.filter(|placed| {
            placed.cursor_log == source.wal_log_id
                && placed.cursor_generation == source.wal_generation
        }) else {
            return Ok(());
        };
        let from = source.wal_made_from.clone().and_then(MadeFrom::stated);
        if placed.cursor_log_made_from == from {
            return Ok(());
        }
        self.update_placed(shard_id, |placed| {
            placed.cursor_log_made_from.clone_from(&from);
        })?;
        Ok(())
    }
}

/// Why `action` of `plan` is not carried out here.
pub(super) fn not_admitted(action: &PlacementAction, plan: &ClusterPlan) -> String {
    format!(
        "action {} on shard {:?} is not carried out: plan {} may not decide the role of the copy \
         here (the health of the shard says why)",
        action.action_id, action.shard_id, plan.control_revision
    )
}

/// Whether the copy is as close as catch-ups bring it, after one that took `since` and
/// followed one that took `last`: it took less than `soon`, or no less than the one before.
fn is_close(since: Duration, last: Duration, soon: Duration) -> bool {
    since < soon || since >= last
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_comes_closer_while_each_catch_up_is_shorter_than_the_last() {
        let is_close = |since, last| {
            let [since, last, soon] = [since, last, 2].map(Duration::from_secs);
            is_close(since, last, soon)
        };
        assert!(!is_close(30, 60));
        assert!(!is_close(2, 30));
        assert!(is_close(1, 30));
        assert!(is_close(30, 30));
        assert!(is_close(60, 30));
    }
}
