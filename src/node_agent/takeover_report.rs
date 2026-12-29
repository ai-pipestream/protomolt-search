//! A copy that followed another until now tells the plane where its own log
//! stands before clients write to it. Rows it takes from then on are in that
//! log, past that place: a copy made of it later is in the same log, and the
//! plane can see that it has them. Without the report the plane's record still
//! places the new primary in the log of the one before, and a copy that only
//! followed that one would look as far along.

use crate::pb::ClusterPlan;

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
        let follows = self.placed(&shard.shard_id).is_some_and(|it| !it.leads);
        if !follows {
            return Ok(());
        }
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
