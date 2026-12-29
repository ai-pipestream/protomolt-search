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
/// first document id, at the generation the plan states or below. The plan
/// states the highest of the source's and of the copies that the split or the
/// merge left behind, and outputs start above all of them, so a shard of that
/// name made again later is above it too.
pub(super) fn is_the_one(replaced: &ReplacedShard, placed: &PlacedShard) -> bool {
    let range = |lo, hi, offset| (lo, hi, offset);
    let held = range(placed.hash_lo, placed.hash_hi, placed.slot_offset);
    replaced.shard_id == placed.shard_id
        && range(replaced.hash_lo, replaced.hash_hi, replaced.slot_offset) == held
        && placed.reported_generation(placed.leads) <= replaced.generation
}

impl NodeAgent {
    /// Keep clients out of each placed copy here that `plan` names as
    /// replaced, and note it, so that it stays so after a start. Let them in
    /// again where a plan that does not name it makes this copy the primary,
    /// as one does after ForcePromoteReplica. Only under a plan that may
    /// decide the copy's role: an older one of a restored plane can know of a
    /// shard of that name that is not this one.
    pub(super) async fn keep_out_replaced(&self, plan: &ClusterPlan) -> Result<(), String> {
        for shard_id in self.shard_ids() {
            let Some(placed) = self.placed(&shard_id) else {
                continue;
            };
            let named = (plan.replaced_shards.iter()).any(|it| is_the_one(it, &placed));
            let forced = placed.replaced && !named && self.is_primary_of(&shard_id, plan);
            if !named && !forced {
                continue;
            }
            let Some(shard) = self.served(&shard_id) else {
                continue;
            };
            if !self.role_of(&shard_id).await.admits(plan, self) {
                continue;
            }
            if placed.replaced != named {
                self.update_placed(&shard_id, |placed| placed.replaced = named)?;
            }
            match named {
                true => shard.node.fence_clients(REPLACED.to_string()),
                false => shard.node.lift_ingest_fence(REPLACED),
            }
        }
        Ok(())
    }
}
