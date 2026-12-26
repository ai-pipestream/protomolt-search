//! When the target of a move asks the old node to take no more writes, and when
//! it takes that back.
//!
//! Clients write all the time, so the copy is hardly ever level with the old one.
//! It asks once it lacks no more than what came in less than a round, which is
//! about how long the writes then stop for.

use std::time::Duration;

use crate::node::open_rows_told;
use crate::pb::{ClusterPlan, PlacementAction, ShardReplicaState};

use super::host::node_health;
use super::worker::Behind;
use super::NodeAgent;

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
        if clocks > self.inner.config.lag_bound && behind.since >= self.round() {
            return Ok(Some(format!(
                "shard {shard_id:?} on {addr} gets more writes than the copy here can follow: it \
                 is {clocks} clocks behind"
            )));
        }
        let live = node_health(addr).await?;
        let whole_rows = live.num_vectors.min(live.document_slots);
        let before = {
            let mut seen = self.inner.whole_rows.lock().expect("whole rows lock");
            seen.insert(shard_id.clone(), whole_rows)
        };
        let goes_on = before.is_some_and(|before| whole_rows > before);
        let open = live.open_rows.filter(|_| !goes_on);
        Ok(open.map(|open| {
            let open = open_rows_told(&open, &format!("shard {shard_id:?} on {addr}"));
            format!("{open}, and no row has become whole since the last look")
        }))
    }

    pub(super) fn forget_whole_rows(&self, shard_id: &str) {
        let mut seen = self.inner.whole_rows.lock().expect("whole rows lock");
        seen.remove(shard_id);
    }

    /// Tell the plane that the copy does not ask for the last rows any more, if it
    /// did.
    pub(super) async fn asks_no_more(
        &self,
        shard_id: &str,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let placed = self.placed(shard_id);
        if placed.is_some_and(|placed| placed.asks_to_close_for != 0) {
            self.update_placed(shard_id, |placed| placed.asks_to_close_for = 0)?;
            self.report_shard_with(shard_id, plan).await?;
        }
        Ok(())
    }
}
