//! The image that a copy starts from, and how another one goes over it.

use std::sync::atomic::Ordering;

use crate::node::{Becomes, NodeServiceImpl, StagedImage};
use crate::pb::install_snapshot_from_request::Source;
use crate::pb::{ClusterPlan, InstallSnapshotFromRequest, PlacementAction, ShardReplicaState};

use super::began_anew::check_same_shard;
use super::place::{health_here, Held, OwnLog};
use super::{NodeAgent, PlacedShard};

/// Keeps clients out of a copy while another image goes over it. A row that
/// they wrote before that would go with the old one.
struct ClientsOut<'a> {
    node: &'a NodeServiceImpl,
    reason: String,
}

impl<'a> ClientsOut<'a> {
    /// `None` when they are kept out already, for as long as it takes.
    fn of(node: &'a NodeServiceImpl, action: &PlacementAction) -> Option<Self> {
        if node.fence_of_clients().is_some() {
            return None;
        }
        let reason = format!("another image goes over it for action {}", action.action_id);
        node.fence_clients(reason.clone());
        Some(Self { node, reason })
    }
}

impl Drop for ClientsOut<'_> {
    fn drop(&mut self) {
        self.node.lift_ingest_fence(&self.reason);
    }
}

impl NodeAgent {
    /// Count an image swapped in. A test can act right after the swap, before
    /// it is written down.
    async fn count_the_install(&self) {
        self.inner.stats.installs.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        self.at_point(super::TestPoint::AfterSwap).await;
    }

    /// Give the copy the image of `source`. One that is ready stays ready
    /// throughout: the plane can make it the primary at any time, and it has
    /// one of the two images as a whole then. It keeps what it has when it has
    /// become the primary before the image is in its place, or when the plane
    /// does not want the image any more: `source` can lack rows by now.
    pub(super) async fn take_image(
        &self,
        action: &PlacementAction,
        source: &ShardReplicaState,
        plan: &ClusterPlan,
        node: &NodeServiceImpl,
    ) -> Result<(), String> {
        let shard_id = &action.shard_id;
        let live = self.lacks_rows_of_source(node, source).await?;
        let image = self.image_for(node, source).await?;
        let is_counted_on = |placed: PlacedShard| {
            let record = self.record_here(shard_id, plan);
            placed.ready || placed.installed && record.is_some_and(|record| record.ready)
        };
        let is_ready = self.placed(shard_id).is_some_and(is_counted_on);
        let turn = match self.follow_for_the_image(source, plan, node).await {
            Ok(turn) => turn,
            Err(error) => {
                image.discard().await;
                return Err(error);
            }
        };
        let _clients_out = is_ready.then(|| ClientsOut::of(node, action)).flatten();
        if is_ready {
            // Asked with the fence up. If the plane makes the copy the primary
            // after this, no client has written to it before the image is there.
            if let Some(refused) = self.no_longer_wanted(action).await {
                image.discard().await;
                return Err(refused);
            }
        }
        if let Err(refused) = self
            .lacks_rows_of_image(node, &image, source, live.as_ref())
            .await
        {
            image.discard().await;
            return Err(refused);
        }
        // A stop before the end of this can leave either image.
        let had_one = self.placed(shard_id).is_some_and(|it| it.installed);
        self.update_placed(shard_id, |placed| placed.installed = false)?;
        let cutoff = (
            image.manifest.wal_generation,
            image.manifest.wal_high_watermark,
            image.manifest.wal_log_id.clone(),
        );
        let earlier = image.manifest.wal_earlier_logs.clone();
        #[cfg(test)]
        self.before_install().await;
        // Refused under the shard's lock when the copy has been opened since.
        if let Err(error) = node.install_image(image, Becomes::ACopy, turn).await {
            if had_one && node.follow_turn() != turn {
                self.update_placed(shard_id, |placed| placed.installed = true)?;
            }
            return Err(format!("install from {}: {error}", source.addr));
        }
        self.count_the_install().await;
        // A copy opened after the swap has rows of clients on this image: it
        // stays on record as leading, and no cursor names its rows.
        let _role = self.role_of(shard_id).await;
        let mut held = Held::of(&health_here(shard_id, node).await?);
        // The copy's own log names the image's as read up to there, unless a backup has come
        // over the image since.
        held.own_log = OwnLog {
            generation: cutoff.0,
            clock: cutoff.1,
            log_id: cutoff.2.clone(),
        };
        let follows = node.follow_turn() == turn;
        let follows = follows.then_some((&cutoff, &earlier[..], held));
        self.update_placed(shard_id, |placed| {
            note_the_image(placed, source, action, is_ready, follows);
        })?;
        Ok(())
    }

    /// The image of `source` for the copy that `node` serves. A copy that has rows takes
    /// none of a shard that began with another log.
    async fn image_for(
        &self,
        node: &NodeServiceImpl,
        source: &ShardReplicaState,
    ) -> Result<StagedImage, String> {
        let shard_id = &source.shard_id;
        let image = fetch_image(node, source).await?;
        if self.placed(shard_id).is_some_and(|placed| placed.installed) {
            let first_log = &image.manifest.wal_first_log_id;
            if let Err(refused) = check_same_shard(shard_id, node, first_log) {
                image.discard().await;
                return Err(refused);
            }
        }
        Ok(image)
    }

    /// Why the image for `action` is no longer wanted, asked of the plane now:
    /// the copy here has become the primary, or the plane took the action back.
    async fn no_longer_wanted(&self, action: &PlacementAction) -> Option<String> {
        let shard_id = &action.shard_id;
        match self.plan().await {
            Ok(now) if self.is_primary_of(shard_id, &now) => Some(format!(
                "the copy of shard {shard_id:?} here has become the primary; it keeps what it has"
            )),
            Ok(now) => is_taken_back(action, &now),
            Err(error) => Some(error),
        }
    }

    /// Let the copy follow before an image goes over it, when `plan` may still
    /// decide its role; the turn that the image is laid in by.
    async fn follow_for_the_image(
        &self,
        source: &ShardReplicaState,
        plan: &ClusterPlan,
        node: &NodeServiceImpl,
    ) -> Result<Option<u64>, String> {
        let (shard_id, primary_addr) = (&source.shard_id, Some(source.addr.as_str()));
        let mut role = self.role_of(shard_id).await;
        if !role.admits(plan, self) {
            return Err(format!(
                "a newer plan has decided the role of shard {shard_id:?} here; it keeps what it \
                 has"
            ));
        }
        match self.served(shard_id) {
            Some(shard) => self.follow(&shard, primary_addr).await?,
            None => super::moves::follow(node, primary_addr).await?,
        };
        role.decided(plan);
        Ok(node.follow_turn())
    }
}

/// Why no image has to come for `action`, if `plan` does not have it any more.
fn is_taken_back(action: &PlacementAction, plan: &ClusterPlan) -> Option<String> {
    let mut listed = plan.actions.iter();
    let is_listed = listed.any(|it| it.action_id == action.action_id);
    (!is_listed).then(|| {
        format!(
            "the plane has taken action {} back; the copy of shard {:?} here keeps what it has",
            action.action_id, action.shard_id
        )
    })
}

/// The image of `source`, beside the shard of `node`, whole and checked.
async fn fetch_image(
    node: &NodeServiceImpl,
    source: &ShardReplicaState,
) -> Result<StagedImage, String> {
    let request = InstallSnapshotFromRequest {
        source: Some(Source::PeerAddr(source.addr.clone())),
        ..Default::default()
    };
    let image = node
        .stage_image(request)
        .await
        .map_err(|e| format!("install from {}: {e}", source.addr))?;
    if !image.manifest.wal_clocked {
        image.discard().await;
        return Err(format!(
            "source {} has no fully clocked WAL; a replica cannot catch up from it",
            source.addr
        ));
    }
    Ok(image)
}

/// Where an image's log ends: its generation, clock and log id.
type Cutoff = (u64, u64, String);

/// What a placed copy records once it has the image of `source`. When it follows the
/// source from there, it no longer leads, and its cursor is at the image's cutoff, with
/// the earlier logs, so a ready copy states where it stands before its next sync.
pub(super) fn note_the_image(
    placed: &mut PlacedShard,
    source: &ShardReplicaState,
    action: &PlacementAction,
    is_ready: bool,
    follows: Option<(&Cutoff, &[crate::wal::EarlierLog], Held)>,
) {
    if is_ready {
        placed
            .generation_before
            .get_or_insert(placed.source_generation);
    }
    // An operator can have made it the primary meanwhile.
    placed.ready |= is_ready;
    placed.installed = true;
    placed.keeps_its_rows.clear();
    placed.image_of = source.node_id.clone();
    placed.source_generation = action.target_generation;
    if let Some((cutoff, earlier, held)) = follows {
        placed.leads = false;
        placed.opened_with = None;
        (
            placed.cursor_generation,
            placed.cursor_clock,
            placed.cursor_log,
        ) = cutoff.clone();
        placed.cursor_log_made_from = None;
        placed.cursor_log_earlier = earlier.to_vec();
        placed.holds(held);
    }
}
