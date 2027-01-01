//! A copy begins to lead: from then on it takes the rows of clients.

use crate::pb::{ClusterPlan, ForcedPromotion, ShardReplicaRole, ShardReplicaState};

use super::state::OpenedWith;
use super::{NodeAgent, PlacedShard, ServedShard};

/// Why a copy does not lead yet that the plan has as the primary.
fn not_opened(status: tonic::Status) -> String {
    format!("open the shard for clients: {}", status.message())
}

/// Whether `plan` has the copy `placed` on `node_id` as the primary because an operator
/// said so: what it has is the shard then, also when it never caught up with the primary
/// before. One without a whole image on record is not, whatever a restored plane says.
pub(super) fn is_forced(placed: &PlacedShard, node_id: &str, plan: &ClusterPlan) -> bool {
    let of_the_shard = |it: &&ForcedPromotion| it.shard_id == placed.shard_id;
    let last = plan.forced_promotions.iter().rev().find(of_the_shard);
    let leads = |it: &ShardReplicaState| {
        it.shard_id == placed.shard_id
            && it.node_id == node_id
            && it.role() == ShardReplicaRole::Primary
    };
    placed.installed
        && last.is_some_and(|it| it.node_id == node_id)
        && plan.replicas.iter().any(leads)
}

impl NodeAgent {
    /// An operator had the copy here lead: write down that it is ready.
    pub(super) fn ready_by_force(&self, shard_id: &str, plan: &ClusterPlan) -> Result<(), String> {
        let is_forced = |it: PlacedShard| is_forced(&it, self.node_id(), plan) && !it.ready;
        if self.placed(shard_id).is_some_and(is_forced) {
            self.update_placed(shard_id, |placed| placed.ready = true)?;
        }
        Ok(())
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
        let may_be_cut_off =
            (placed.as_ref()).is_some_and(|placed| !placed.leads || placed.may_be_cut_off);
        let wrote = placed
            .is_some_and(|placed| !placed.leads || !placed.open || placed.closed_for_move != 0);
        if wrote {
            self.update_placed(&shard.shard_id, |placed| {
                placed.leads = true;
                placed.open = true;
                placed.may_be_cut_off = may_be_cut_off;
                placed.closed_for_move = 0;
                // Its rows are the shard's from here on.
                placed.keeps_its_rows.clear();
            })?;
        }
        let node = shard.node.clone();
        if may_be_cut_off {
            node.rows_restored().await.map_err(not_opened)?;
        }
        let led = tokio::task::spawn_blocking(move || node.lead_holding(may_be_cut_off)).await;
        let led = led.map_err(|error| format!("open the shard: {error}"))?;
        let held = led.map_err(not_opened)?;
        let opened_with = held
            .zip(followed)
            .filter(|((vectors, documents, _), _)| vectors + documents > 0)
            .map(
                |((vector_slots, document_slots, deleted), (log, generation))| OpenedWith {
                    log,
                    generation,
                    vector_slots,
                    document_slots,
                    deleted,
                },
            );
        if may_be_cut_off || opened_with.is_some() {
            self.note_lead(&shard.shard_id, opened_with);
        }
        Ok(held.is_some() || wrote)
    }

    /// Write down that the copy has begun to lead, and with what. It leads from here on,
    /// so no error. Without the counts the copy action of the old primary waits for an
    /// operator, as it did before.
    fn note_lead(&self, shard_id: &str, opened_with: Option<OpenedWith>) {
        let noted = |placed: &mut PlacedShard| {
            placed.may_be_cut_off = false;
            if opened_with.is_some() {
                placed.opened_with = opened_with;
            }
        };
        if let Err(error) = self.update_placed(shard_id, noted) {
            eprintln!(
                "node {:?}: shard {shard_id:?} leads, and what it held then is not written down: \
                 {error}. A copy action that the opening cut off waits for an operator",
                self.node_id()
            );
        }
    }
}
