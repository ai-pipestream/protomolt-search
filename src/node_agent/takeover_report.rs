//! A copy that followed another until now tells the plane where its own log
//! stands before clients write to it. Rows it takes from then on are in that
//! log, past that place: a copy made of it later is in the same log, and the
//! plane can see that it has them. Without the report the plane's record still
//! places the new primary in the log of the one before, and a copy that only
//! followed that one would look as far along.
//!
//! The new log also names the one it followed, up to where this copy stood
//! there (`WalManifest::took_in`): a copy still in that one, not past that
//! clock, has no row that the new primary lacks, so the plane can place it.

use crate::pb::ClusterPlan;

use super::place::health_here;
use super::reports::Turn;
use super::{NodeAgent, ServedShard};

impl NodeAgent {
    /// Report `shard` as the primary of `plan` once, while it does not lead yet.
    /// A copy that leads has reported before it took its first row. Fails, and
    /// the copy takes no row, when the plane does not hear it.
    pub(super) async fn report_before_leading(
        &self,
        turn: &mut Turn<'_>,
        shard: &ServedShard,
        plan: &ClusterPlan,
    ) -> Result<(), String> {
        let Some(placed) = self.placed(&shard.shard_id).filter(|it| !it.leads) else {
            return Ok(());
        };
        // The log names the one it followed before the report states it, and
        // before any row of a client is in it: the clock is where this copy
        // stands there, not where that primary last reported.
        // Rows from outside are none of that log's.
        let here = health_here(&shard.shard_id, &shard.node).await?;
        let has_read = match placed.was_put_back(&here) {
            true => Vec::new(),
            false => placed.as_stated(&here).has_read(),
        };
        let node = shard.node.clone();
        // Records past the place it states, from a round cut off before the place
        // was noted: the log is not quiet there.
        let past = placed.as_stated(&here).past_cursor(&here);
        let past_the_end = past.whole_rows + past.parts > 0;
        let named = move || node.takes_in(has_read, past_the_end);
        tokio::task::spawn_blocking(named)
            .await
            .map_err(|error| format!("name the log of the primary before: {error}"))??;
        let look = || async { self.replica_state(shard, plan).await };
        match self.send_report(turn, look).await? {
            true => Ok(()),
            false => Err(format!(
                "shard {:?} has no hash range to report, so it takes no rows from clients",
                shard.shard_id
            )),
        }
    }
}
