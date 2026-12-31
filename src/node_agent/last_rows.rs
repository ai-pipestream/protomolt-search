//! When the target of a move asks the old node to take no more writes, and when
//! it takes that back.
//!
//! Clients write all the time, so the copy is hardly ever level with the old one.
//! It asks once it lacks no more than what came in less than a round, which is
//! about how long the writes then stop for. On a slow disk a catch-up takes longer
//! than that, however few rows are left, and when clients write faster than the copy
//! can, each one takes longer than the last. So it also asks once another catch-up
//! takes no less time than the one before: waiting would not make the stop shorter.

use std::time::{Duration, Instant};

use crate::node::open_rows_told;
use crate::pb::{ClusterPlan, PlacementAction, ShardReplicaState};

use super::host::node_health;
use super::worker::Behind;
use super::NodeAgent;

/// While a copy fails to take over, the shard is open for so many times as long as
/// it was closed for that.
const OPEN_FOR_EACH_CLOSED: u32 = 9;

/// How a copy has asked for the last rows.
#[derive(Default)]
pub(super) struct Asks {
    /// How many whole rows the old node had at the last look.
    whole_rows: Option<u64>,
    /// Since when it asks, if it does.
    pub(super) since: Option<Instant>,
    /// It has failed before, and does not ask before this.
    pub(super) not_before: Option<Instant>,
}

impl Asks {
    pub(super) fn begin(&mut self) {
        self.since.get_or_insert_with(Instant::now);
    }

    /// The copy has failed. If it had asked, the shard was closed for nothing, and the
    /// next try can fail as well. A copy that asked again at once would keep the shard
    /// closed for most of the time.
    pub(super) fn failed(&mut self) {
        if let Some(since) = self.since.take() {
            let next = Instant::now() + since.elapsed() * OPEN_FOR_EACH_CLOSED;
            self.not_before = self.not_before.max(Some(next));
        }
    }
}

impl NodeAgent {
    /// How long a round of this worker is.
    pub(super) fn round(&self) -> Duration {
        Duration::from_millis(self.inner.config.reconcile_ms)
    }

    /// Why the copy does not ask `source` for the last rows, if it does not. A row
    /// that lacks its vector or its document is in no copy, and what it waits for may
    /// never come. Then `source` would refuse new rows for nothing, and both nodes
    /// put off what takes long. So with such a row the copy only asks when rows have
    /// become whole since its last look.
    pub(super) async fn why_it_does_not_ask(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
        behind: &Behind,
    ) -> Result<Option<String>, String> {
        let (shard_id, addr, clocks) = (&action.shard_id, &source.addr, behind.clocks);
        let not_before = self.asks_of(shard_id, |asks| asks.not_before);
        let left = not_before.map(|it| it.saturating_duration_since(Instant::now()));
        if let Some(left) = left.filter(|left| !left.is_zero()) {
            return Ok(Some(format!(
                "shard {shard_id:?} on {addr} was closed for nothing when the copy here failed. \
                 It asks again in {left:.1?} at the earliest"
            )));
        }
        if behind.comes_closer {
            return Ok(Some(format!(
                "the copy here still comes closer to shard {shard_id:?} on {addr}: it is {clocks} \
                 clocks behind"
            )));
        }
        let live = node_health(addr, self.keepalive()).await?;
        let whole_rows = live.num_vectors.min(live.document_slots);
        let before = self.asks_of(shard_id, |asks| asks.whole_rows.replace(whole_rows));
        let goes_on = before.is_some_and(|before| whole_rows > before);
        let open = live.open_rows.filter(|_| !goes_on);
        Ok(open.map(|open| {
            let open = open_rows_told(&open, &format!("shard {shard_id:?} on {addr}"));
            format!("{open}, and no row has become whole since the last look")
        }))
    }

    pub(super) fn asks_of<T>(&self, shard_id: &str, then: impl FnOnce(&mut Asks) -> T) -> T {
        let mut asks = self.inner.asks.lock().expect("asks lock");
        then(asks.entry(shard_id.to_string()).or_default())
    }

    /// Tell the plane that the copy does not ask for the last rows any more, if it
    /// did.
    pub(super) async fn asks_no_more(
        &self,
        shard_id: &str,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        self.asks_of(shard_id, |asks| asks.since = None);
        let placed = self.placed(shard_id);
        if placed.is_some_and(|placed| placed.asks_to_close_for != 0) {
            self.update_placed(shard_id, |placed| placed.asks_to_close_for = 0)?;
            self.report_shard_with(shard_id, plan).await?;
        }
        Ok(())
    }
}
