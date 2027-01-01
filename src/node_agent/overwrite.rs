//! The last check before an image goes over a copy here: whatever the plan said when
//! it was made, the image must have every record that the copy can have. The plane
//! makes the same comparisons when it plans ([`crate::control_plane::has_all_of_in_log`]
//! for a copy made before its primary took over, [`crate::control_plane::went_on_before`]
//! for one that follows it); the node makes them again with what both sides hold then.

use tonic::Request;

use crate::node::{NodeServiceImpl, StagedImage};
use crate::pb::node_service_server::NodeService;
use crate::pb::{HealthRequest, HealthResponse, LogPosition, ShardReplicaState};

use super::host::node_health;
use super::place::{end_of_its_log, health_here};
use super::{NodeAgent, PlacedShard};

impl NodeAgent {
    /// Why no image of `source` may go over the copy here, by where `source` stands
    /// now: asked before the image is fetched, so a copy that keeps its rows costs no
    /// transfer. What `source` answers is kept for the check of the image; a source
    /// that does not answer sends no image either, and the fetch says so.
    pub(super) async fn lacks_rows_of_source(
        &self,
        node: &NodeServiceImpl,
        source: &ShardReplicaState,
    ) -> Result<Option<HealthResponse>, String> {
        let Ok(live) = node_health(&source.addr, self.keepalive()).await else {
            return Ok(None);
        };
        // A source that began anew has none of the copy's rows; the image check says the
        // same, and this says it before the transfer, and before the logs are compared.
        if self
            .placed(&source.shard_id)
            .is_some_and(|placed| placed.installed)
        {
            let first_log = &live.wal_first_log_id;
            super::began_anew::check_same_shard(&source.shard_id, node, first_log)?;
        }
        let of_source = end_of_its_log(&live);
        self.lacks_rows_here(node, &of_source, source, leads(&live))
            .await?;
        Ok(Some(live))
    }

    /// Why `image` of `source` must not go over the copy here. Asked after the copy
    /// follows `source` for the image: from then on it takes rows only from there, and
    /// an opening refuses the install, so no row comes in between that the check has
    /// not seen. `live` is what `source` answered before the fetch, which the source
    /// need not be there to give again.
    pub(super) async fn lacks_rows_of_image(
        &self,
        node: &NodeServiceImpl,
        image: &StagedImage,
        source: &ShardReplicaState,
        live: Option<&HealthResponse>,
    ) -> Result<(), String> {
        let manifest = &image.manifest;
        let in_the_log = |live: &&HealthResponse| {
            live.wal_log_id == manifest.wal_log_id && live.wal_generation == manifest.wal_generation
        };
        // Which log a compaction made the image's log from is the source's to say,
        // and only an answer from that log, given before the image, says it.
        let Some(live) = live.filter(in_the_log) else {
            return Err(format!(
                "node {:?} gave no answer in the log of its image (record {} of log {:?}) before \
                 the image came, so nothing shows that the image has every record of the copy \
                 of shard {:?} here; it keeps what it has, and the next round asks again",
                source.node_id, manifest.wal_high_watermark, manifest.wal_log_id, source.shard_id
            ));
        };
        let of_the_image = position_of_image(image, live);
        self.lacks_rows_here(node, &of_the_image, source, leads(live))
            .await
    }

    /// Why a copy at `of_source` can lack records of the copy here, if it can. One that
    /// does not lead yet can't tell, and the copy here stays as ready as it is.
    pub(super) async fn lacks_rows_here(
        &self,
        node: &NodeServiceImpl,
        of_source: &LogPosition,
        source: &ShardReplicaState,
        source_leads: bool,
    ) -> Result<(), String> {
        let Some(why) = self.why_it_can_lack_rows(node, of_source, source).await? else {
            return Ok(());
        };
        if !source_leads {
            return Err(format!(
                "node {:?} is to lead shard {:?} and does not yet, so its log does not name the \
                 one it followed, and nothing shows that it has every record of the copy here; \
                 the next round asks again",
                source.node_id, source.shard_id
            ));
        }
        self.notes_that_it_keeps_them(source, &why)
    }

    /// Note on the copy here that it keeps its rows, for `why`. The error says so.
    fn notes_that_it_keeps_them(
        &self,
        source: &ShardReplicaState,
        why: &str,
    ) -> Result<(), String> {
        let refused = keeps_its_rows(&source.shard_id, source, why, &self.inner.config);
        self.update_placed(&source.shard_id, |placed| {
            placed.keeps_its_rows.clone_from(&refused);
        })?;
        Err(refused)
    }

    /// What the copy here has that a copy at `of_source` can lack, if anything.
    async fn why_it_can_lack_rows(
        &self,
        node: &NodeServiceImpl,
        of_source: &LogPosition,
        source: &ShardReplicaState,
    ) -> Result<Option<String>, String> {
        let shard_id = &source.shard_id;
        let Some(placed) = self.placed(shard_id) else {
            return Ok(None);
        };
        if !(placed.installed || placed.ready) {
            return Ok(None);
        }
        let health = NodeService::health(node, Request::new(HealthRequest {}))
            .await
            .map_err(|e| format!("health of shard {shard_id:?}: {e}"))?
            .into_inner();
        let here = position_here(&placed.as_stated(&health), &health);
        let node_id = &source.node_id;
        Ok(why_it_keeps_its_rows(
            &placed, node_id, here, &health, of_source,
        ))
    }

    /// Whether the copy here, which is whole and not ready, can have records that `primary`
    /// lacks: note it, or take the note back. The plane plans no image for a copy that it
    /// sees to have some, so no check before an image says it, and only a noted copy can be
    /// made the primary by an operator. An answer can be out of date by the time it is
    /// noted, so each round asks again.
    pub(super) async fn looks_for_rows_of_its_own(
        &self,
        primary: &ShardReplicaState,
    ) -> Result<(), String> {
        let shard_id = &primary.shard_id;
        let live = node_health(&primary.addr, self.keepalive()).await;
        // It does not begin to lead meanwhile: its rows are the shard's then.
        let _role = self.role_of(shard_id).await;
        let (Some(shard), Some(placed)) = (self.served(shard_id), self.placed(shard_id)) else {
            return Ok(());
        };
        if !placed.installed || placed.ready || placed.leads {
            return Ok(());
        }
        let is_noted = !placed.keeps_its_rows.is_empty();
        let Ok(live) = live else {
            // Its last report can lack a later name of its log, so only an end before the
            // place of the copy shows something.
            let mut reported = primary.log_position.iter();
            let health = health_here(shard_id, &shard.node).await?;
            let here = placed.as_stated(&health).cursor();
            if is_noted || !reported.any(|it| crate::control_plane::went_on_before(it, &here)) {
                return Ok(());
            }
            let why = format!(
                "stands at record {} of log {:?}, past where the log that node {:?} last reported \
                 went on from it",
                here.clock, here.log_id, primary.node_id
            );
            return self.notes_that_it_keeps_them(primary, &why);
        };
        // One that is to lead and does not yet can't tell what it has, and one that began
        // anew is for the plane to judge.
        let first_log = &live.wal_first_log_id;
        let is_same = super::began_anew::check_same_shard(shard_id, &shard.node, first_log);
        if !leads(&live) || is_same.is_err() {
            return Ok(());
        }
        let of_primary = end_of_its_log(&live);
        let why = self.why_it_can_lack_rows(&shard.node, &of_primary, primary);
        match why.await? {
            Some(why) if !is_noted => self.notes_that_it_keeps_them(primary, &why),
            None if is_noted => {
                self.update_placed(shard_id, |placed| placed.keeps_its_rows.clear())?;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// Whether the shard that is as `health` says takes the writes of clients. The plane names
/// a copy as the primary before its node has heard of it.
fn leads(health: &HealthResponse) -> bool {
    health.follow_turn == 0
}

/// Why no image of node `node_id`, whose log stands at `of_source`, may go over the
/// copy here at `here`, if none may.
///
/// A copy that follows that node, in a log that the node's log names, has records of
/// that log alone, so it lacks none of them unless the node's log went on from it
/// before where the copy stands (as after a restart that cut records): that is the
/// evidence. Any other copy (one that led, followed another node, names none, or
/// stands in a log that the node's log no longer names: a list dropped the name, or
/// the node was restored from an image older than that log) has to be shown to lack
/// nothing, as the plane asks of a copy made before its primary took over. A copy
/// with no row, in a log that names no record, has nothing to lose.
pub(super) fn why_it_keeps_its_rows(
    placed: &PlacedShard,
    node_id: &str,
    here: Option<LogPosition>,
    health: &HealthResponse,
    of_source: &LogPosition,
) -> Option<String> {
    if placed.was_put_back(health) {
        let why = "had its rows replaced since it noted how far it had read, as by a backup \
                   restored onto it,";
        return (health.document_slots > 0).then(|| why.to_string());
    }
    let follows = placed.goes_on_from(node_id);
    let Some(here) = here else {
        let has_rows = health.document_slots > 0;
        return (has_rows && !follows).then(|| "states no place in a log".to_string());
    };
    let named = crate::control_plane::names_the_log_of(of_source, &here);
    if follows && named {
        let went_on = crate::control_plane::went_on_before(of_source, &here);
        return went_on.then(|| {
            format!(
                "stands at record {} of log {:?}, past where the log of node {node_id:?} \
                 (record {} of log {:?}) went on from it",
                here.clock, here.log_id, of_source.clock, of_source.log_id
            )
        });
    }
    let is_empty = crate::control_plane::names_no_record(&here) && health.document_slots == 0;
    if is_empty || crate::control_plane::has_all_of_in_log(of_source, &here, of_source) {
        return None;
    }
    let how = match follows {
        true => format!(
            "follows node {node_id:?}, whose log no longer names the log this copy stands in: \
             most likely node {node_id:?} was restored from a backup or an older image, which \
             can lack what this copy has, or its log dropped the name (it keeps its latest {} \
             identities before restarts and {} other logs),",
            crate::wal::EARLIER_LOGS,
            crate::wal::REMEMBERED
        ),
        false => format!("follows no copy of node {node_id:?},"),
    };
    Some(format!(
        "{how} and stands at record {} of log {:?}, which record {} of log {:?} there does not \
         place behind it",
        here.clock, here.log_id, of_source.clock, of_source.log_id
    ))
}

/// Where the copy here stands: one that led in its own log, as far as its log goes;
/// one that follows, where it states to be.
fn position_here(placed: &PlacedShard, health: &HealthResponse) -> Option<LogPosition> {
    if placed.leads {
        return health.wal_clocked.then(|| end_of_its_log(health));
    }
    (!placed.cursor_log.is_empty()).then(|| placed.cursor())
}

/// Where the image stands, with the log its log was made from as `live`, an answer
/// of the source in that log, names it.
fn position_of_image(image: &StagedImage, live: &HealthResponse) -> LogPosition {
    let manifest = &image.manifest;
    LogPosition {
        wal_generation: manifest.wal_generation,
        clock: manifest.wal_high_watermark,
        log_id: manifest.wal_log_id.clone(),
        made_from: live.wal_made_from.clone(),
        earlier: (manifest.wal_earlier_logs.iter().cloned())
            .map(Into::into)
            .collect(),
        took_in: (manifest.wal_took_in.iter().cloned())
            .map(Into::into)
            .collect(),
        quiet_since: None,
    }
}

/// The refusal: the copy here keeps what it has, and the command by which an operator
/// lets it go.
fn keeps_its_rows(
    shard_id: &str,
    source: &ShardReplicaState,
    why: &str,
    config: &super::NodeAgentConfig,
) -> String {
    format!(
        "the copy of shard {shard_id:?} here {why}, so it can have records that the image from \
         node {:?} lacks, and keeps them: it is reported not ready until an image \
         goes in. If its records are not needed, move its files away (the command fails while \
         anything is in the shard's place, and keeps no file) and run \
         `pipestream-search give-up-copy --data-dir={} --collection={} --shard={shard_id}` \
         here, which records that the copy is given up, so that the node takes an image of \
         the primary",
        source.node_id,
        config.data_dir.display(),
        config.collection
    )
}

#[cfg(test)]
mod spared_tests;
