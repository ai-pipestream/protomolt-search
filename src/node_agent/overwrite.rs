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
        let of_source = LogPosition {
            wal_generation: live.wal_generation,
            clock: live.wal_high_watermark,
            log_id: live.wal_log_id.clone(),
            made_from: live.wal_made_from.clone(),
            earlier: live.wal_earlier_logs.clone(),
            took_in: live.wal_took_in.clone(),
        };
        self.lacks_rows_here(node, &of_source, source).await?;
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
        self.lacks_rows_here(node, &of_the_image, source).await
    }

    /// Why a copy at `of_source` can lack records of the copy here, if it can.
    async fn lacks_rows_here(
        &self,
        node: &NodeServiceImpl,
        of_source: &LogPosition,
        source: &ShardReplicaState,
    ) -> Result<(), String> {
        let shard_id = &source.shard_id;
        let config = &self.inner.config;
        let keeps_its_rows = |why: &str| keeps_its_rows(shard_id, source, why, config);
        let Some(placed) = self.placed(shard_id) else {
            return Ok(());
        };
        if !(placed.installed || placed.ready) {
            return Ok(());
        }
        let health = NodeService::health(node, Request::new(HealthRequest {}))
            .await
            .map_err(|e| format!("health of shard {shard_id:?}: {e}"))?
            .into_inner();
        // A copy that follows `source` has records of its log alone, so it lacks none
        // of them, unless that log went on from the copy's before where the copy
        // stands (as after a restore of the source from an older image). Any other
        // copy (one that led, or followed another node) has to be shown to lack
        // nothing: the plane asks the same of a copy made before its primary took over.
        let follows_the_source =
            follows_with_every_name(&placed, &source.node_id, of_source, crate::wal::REMEMBERED);
        let Some(here) = position_here(&placed, &health) else {
            return match (follows_the_source, health.document_slots) {
                (true, _) | (_, 0) => Ok(()),
                _ => Err(keeps_its_rows("states no place in a log")),
            };
        };
        if follows_the_source {
            if !crate::control_plane::went_on_before(of_source, &here) {
                return Ok(());
            }
            let why = format!(
                "stands at record {} of log {:?}, past where the log of node {:?} (record {} of \
                 log {:?}) went on from it",
                here.clock, here.log_id, source.node_id, of_source.clock, of_source.log_id
            );
            return Err(keeps_its_rows(&why));
        }
        // A copy with no row, in a log that names no record, has nothing to lose.
        let is_empty = crate::control_plane::names_no_record(&here) && health.document_slots == 0;
        if is_empty || crate::control_plane::has_all_of_in_log(of_source, &here, of_source) {
            return Ok(());
        }
        let why = format!(
            "follows no copy of node {:?} and stands at record {} of log {:?}, which record {} \
             of log {:?} there does not place behind it",
            source.node_id, here.clock, here.log_id, of_source.clock, of_source.log_id
        );
        Err(keeps_its_rows(&why))
    }
}

/// Whether the copy follows `node_id`, whose log at `of_source` names every log it went
/// on from: a list of taken-in logs as long as `kept` may have dropped one, and the
/// evidence that the source went on from the copy's log before the copy's place
/// could be among them, so the copy is then compared as one that followed another
/// node.
pub(super) fn follows_with_every_name(
    placed: &PlacedShard,
    node_id: &str,
    of_source: &LogPosition,
    kept: usize,
) -> bool {
    placed.goes_on_from(node_id) && of_source.took_in.len() < kept
}

/// Where the copy here stands: one that led in its own log, as far as its log goes;
/// one that follows, where its cursor is.
fn position_here(placed: &PlacedShard, health: &HealthResponse) -> Option<LogPosition> {
    if placed.leads {
        return health.wal_clocked.then(|| LogPosition {
            wal_generation: health.wal_generation,
            clock: health.wal_high_watermark,
            log_id: health.wal_log_id.clone(),
            made_from: health.wal_made_from.clone(),
            earlier: health.wal_earlier_logs.clone(),
            took_in: health.wal_took_in.clone(),
        });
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
         node {:?} lacks, and keeps them. If they are not needed, move its files away and run \
         `pipestream-search give-up-copy --data-dir={} --collection={} --shard={shard_id}` \
         here",
        source.node_id,
        config.data_dir.display(),
        config.collection
    )
}
