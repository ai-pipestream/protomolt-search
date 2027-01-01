//! How far a copy has read when a round of its catch-up is cut off.
//!
//! A round can bring many rows, and only when it has ended does the copy note its place
//! (`PlacedShard::cursor_clock`), after a flush and a check against its primary. A copy
//! whose round is cut off holds more than that. It states the further place, so that
//! copies are compared by what they have and not by where their last rounds ended, and
//! names it when it takes over. It still reads on from the place of its last whole round.
//!
//! What came in a cut-off round is not flushed, and a restart can take it away. So the
//! further place is stated only while the copy holds as much as it did there.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::node::NodeServiceImpl;
use crate::pb::HealthResponse;
use crate::replication::progress::{Filled, RoundProgress};
use crate::replication::{sync_round, ReplicaCursor};
use crate::wal::EarlierLog;

use super::{health_here, Held, HeldAtCursor};
use crate::node_agent::state::PlacedShard;
use crate::node_agent::worker::put_back;
use crate::node_agent::{NodeAgent, ServedShard};

/// A place past the cursor, in the same log: its source can have given that one another
/// name since, in a restart.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FurtherPlace {
    pub clock: u64,
    pub log_id: String,
    /// The names of that log before its restarts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub log_earlier: Vec<EarlierLog>,
    /// What the copy held there.
    pub held: HeldAtCursor,
}

/// The round that the copy is in, or was in last. No part of the durable record.
#[derive(Clone, Debug, Default)]
pub struct LiveRound(Option<Arc<RoundProgress>>);

impl PartialEq for LiveRound {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for LiveRound {}

impl PlacedShard {
    /// The place past its cursor up to which the copy, which is as `health` says, has every
    /// record of the log that it reads.
    fn further(&self, health: &HealthResponse) -> Option<FurtherPlace> {
        let at_cursor = self.held_at_cursor.as_ref()?;
        let is_its_own = at_cursor.generation == health.wal_generation;
        if self.leads || !is_its_own || self.was_put_back(health) {
            return None;
        }
        let now = Filled::of(health);
        let still_has = |it: &FurtherPlace| {
            it.held.generation == health.wal_generation
                && it.held.filled.is_some_and(|then| now.has_all_of(&then))
        };
        let (log, generation) = (&self.cursor_log, self.cursor_generation);
        let round = self.round.0.as_ref();
        let round = round.filter(|it| it.is_from(log, generation, self.cursor_clock));
        let in_this_round = round.and_then(|round| {
            let place = round.reached(now)?;
            let log = round.log_at(place.clock);
            Some(FurtherPlace {
                clock: place.clock,
                log_id: log.log_id,
                log_earlier: log.earlier,
                held: HeldAtCursor::when(at_cursor.generation, place.filled),
            })
        });
        let noted = self.further.clone().filter(still_has);
        // Of two as far along the noted one, the last here.
        let places = [in_this_round, noted].into_iter().flatten();
        let past = places.filter(|it| it.clock > self.cursor_clock);
        past.max_by_key(|it| it.clock)
    }

    /// The copy with its cursor where it states to stand: at the further place of a
    /// cut-off round, if it has one.
    pub(in crate::node_agent) fn as_stated(&self, health: &HealthResponse) -> Self {
        let mut stated = self.clone();
        if let Some(further) = self.further(health) {
            stated.cursor_clock = further.clock;
            stated.held_at_cursor = Some(further.held);
            if stated.cursor_log != further.log_id {
                stated.cursor_log_made_from = None;
            }
            stated.cursor_log = further.log_id;
            stated.cursor_log_earlier = further.log_earlier;
        }
        stated
    }
}

impl NodeAgent {
    /// The health of a copy whose place still counts, before its next round. A further
    /// place that it lost in a restart is forgotten: the round can bring other records,
    /// after which the copy would hold as much again.
    pub(in crate::node_agent) async fn forgets_what_it_lost(
        &self,
        placed: &PlacedShard,
        node: &NodeServiceImpl,
    ) -> Result<(), String> {
        if placed.further.is_none() {
            return Ok(());
        }
        let restored = node.rows_restored().await;
        restored.map_err(|e| format!("rows of shard {:?}: {e}", placed.shard_id))?;
        let health = health_here(&placed.shard_id, node).await?;
        if placed.further(&health).is_none() {
            self.update_placed(&placed.shard_id, |placed| placed.further = None)?;
        }
        Ok(())
    }

    /// One round of the catch-up of `shard` from `cursor` on, and what the copy holds
    /// after it. When it is cut off, the copy notes how far it has got.
    pub(in crate::node_agent) async fn one_round(
        &self,
        shard: &ServedShard,
        cursor: &ReplicaCursor,
        turn: u64,
    ) -> Result<(ReplicaCursor, Held), String> {
        let shard_id = &shard.shard_id;
        let progress = self.begin_round(shard_id, cursor);
        let done = sync_round(cursor, self.keepalive(), Some(turn), progress).await;
        let _role = self.role_of(shard_id).await;
        let health = health_here(shard_id, &shard.node).await;
        // A backup can have come during the round, and a new note would hide it.
        let noted = self.placed(shard_id);
        let is_put_back = |health: &HealthResponse| noted.is_some_and(|it| it.was_put_back(health));
        if done.is_ok() && health.as_ref().is_ok_and(is_put_back) {
            return Err(put_back(shard_id));
        }
        let is_following = shard.node.follow_turn() == Some(turn);
        match (done, is_following) {
            (Ok(cursor), true) => Ok((cursor, Held::of(&health?))),
            (Ok(_), false) => Err(format!(
                "the copy of shard {shard_id:?} here stopped following in turn {turn} during its \
                 catch-up; its cursor stays where it was"
            )),
            (Err(error), true) => {
                let noted = health.and_then(|health| self.notes_how_far(shard_id, &health));
                Err(match noted {
                    Ok(()) => error,
                    Err(why) => format!("{error}; how far it has got is not noted: {why}"),
                })
            }
            (Err(error), false) => Err(error),
        }
    }

    fn begin_round(&self, shard_id: &str, cursor: &ReplicaCursor) -> Option<Arc<RoundProgress>> {
        let mut shards = self.shards();
        let placed = shards.get_mut(shard_id)?.placed.as_mut()?;
        let held = placed.held_at_cursor.and_then(|it| it.filled)?;
        let round = Arc::new(RoundProgress::new(cursor.clone(), held));
        placed.round = LiveRound(Some(round.clone()));
        Some(round)
    }

    fn notes_how_far(&self, shard_id: &str, health: &HealthResponse) -> Result<(), String> {
        let Some(placed) = self.placed(shard_id) else {
            return Ok(());
        };
        let further = placed.further(health);
        if further != placed.further {
            self.update_placed(shard_id, |placed| placed.further = further)?;
        }
        Ok(())
    }
}
