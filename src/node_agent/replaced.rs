//! A copy of a shard that the plane names as replaced by a split or a merge
//! (`ClusterPlan.replaced_shards`). No search reads it any more, so it takes no
//! rows from clients; it is removed only when the plan lists its removal.
//! A plan with no record of the shard is no such proof, and changes nothing.

use crate::pb::{ClusterPlan, ReplacedShard};

use super::{NodeAgent, PlacedShard};

/// Why a copy that the plane names as replaced keeps clients out.
pub(super) const REPLACED: &str =
    "a split or a merge has replaced this shard, so no search reads this copy any more";

/// Whether `replaced` is the shard of `placed`: the same name, hash range and
/// first document id, at its generation or below. A shard of that name built
/// again later has a higher one, or other document ids.
pub(super) fn is_the_one(replaced: &ReplacedShard, placed: &PlacedShard) -> bool {
    let range = |lo, hi, offset| (lo, hi, offset);
    let held = range(placed.hash_lo, placed.hash_hi, placed.slot_offset);
    replaced.shard_id == placed.shard_id
        && range(replaced.hash_lo, replaced.hash_hi, replaced.slot_offset) == held
        && placed.reported_generation(placed.leads) <= replaced.generation
}

impl NodeAgent {
    /// Keep clients out of each placed copy here that `plan` names as
    /// replaced, and note it, so that it stays so after a start. Only under
    /// a plan that may decide the copy's role: an older one of a restored
    /// plane can know of a shard of that name that is not this one.
    pub(super) async fn keep_out_replaced(&self, plan: &ClusterPlan) -> Result<(), String> {
        for shard_id in self.shard_ids() {
            let Some(placed) = self.placed(&shard_id) else {
                continue;
            };
            if !plan
                .replaced_shards
                .iter()
                .any(|it| is_the_one(it, &placed))
            {
                continue;
            }
            let Some(shard) = self.served(&shard_id) else {
                continue;
            };
            if !self.role_of(&shard_id).await.admits(plan, self) {
                continue;
            }
            if !placed.replaced {
                self.update_placed(&shard_id, |placed| placed.replaced = true)?;
            }
            shard.node.fence_clients(REPLACED.to_string());
        }
        Ok(())
    }
}
