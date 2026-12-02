//! One relayed `SearchShard`'s merged answer: the children's terminal
//! lists, counters, and known flags, and the events that build it.

use tokio::sync::mpsc;
use tonic::Status;

use crate::coordinator::{CoordinatorServiceImpl, ShardReport};
use crate::pb::{
    search_shard_request, search_shard_response, FloorUpdate, QueryStage, SearchShardRequest,
    SearchShardResponse, ShardScanStats,
};

use super::map::MapSnapshot;
use super::merge_util::{add_count, add_count32, KnownFlags};

type ParentTx = mpsc::Sender<Result<SearchShardResponse, Status>>;

#[allow(clippy::large_enum_variant)]
pub(super) enum ShardEvent {
    Child(usize, Result<Option<SearchShardResponse>, Status>),
    Parent(Option<Result<SearchShardRequest, Status>>),
}

pub(super) fn shard_floor(floor: f32) -> SearchShardRequest {
    SearchShardRequest {
        payload: Some(search_shard_request::Payload::FloorUpdate(FloorUpdate {
            floor,
        })),
    }
}

/// The scan's merged answer so far.
pub(super) struct ShardScan {
    pub(super) children: Vec<String>,
    pub(super) hits: Vec<crate::pb::ScoredHit>,
    pub(super) stats: Option<ShardScanStats>,
    pub(super) done: Vec<bool>,
    /// Children the relay went on without; what they still send is ignored.
    pub(super) left_out: Vec<bool>,
    pub(super) remaining: usize,
    pub(super) known: KnownFlags,
    pub(super) mask: Option<crate::placement::ShardMask>,
    pub(super) started: std::time::Instant,
}

/// Add one child's scan counters into the relay's, each with a check.
fn add_scan_stats(
    acc: &mut ShardScanStats,
    share: ShardScanStats,
    child: usize,
) -> Result<(), Status> {
    add_count32(
        &mut acc.chunk_calls,
        share.chunk_calls,
        child,
        "chunk calls",
    )?;
    add_count(
        &mut acc.candidates_collected,
        share.candidates_collected,
        child,
        "candidate count",
    )?;
    add_count(
        &mut acc.floors_published,
        share.floors_published,
        child,
        "published floor count",
    )?;
    add_count(
        &mut acc.floor_updates_applied,
        share.floor_updates_applied,
        child,
        "applied floor count",
    )?;
    add_count(
        &mut acc.floors_offered,
        share.floors_offered,
        child,
        "offered floor count",
    )?;
    add_count32(
        &mut acc.segments_total,
        share.segments_total,
        child,
        "segment count",
    )?;
    add_count32(
        &mut acc.segments_skipped,
        share.segments_skipped,
        child,
        "skipped segment count",
    )?;
    let mut regimes = crate::vector::FilterRegimeCounts::from_proto(acc.filter_regimes.as_ref());
    regimes.add(crate::vector::FilterRegimeCounts::from_proto(
        share.filter_regimes.as_ref(),
    ));
    acc.filter_regimes = regimes.to_proto();
    add_count(
        &mut acc.tail_enumerated_rows,
        share.tail_enumerated_rows,
        child,
        "tail enumerated row count",
    )?;
    add_count32(
        &mut acc.patience_stopped,
        share.patience_stopped,
        child,
        "patience stopped count",
    )?;
    add_count32(
        &mut acc.floor_pruned,
        share.floor_pruned,
        child,
        "floor pruned count",
    )
}

impl ShardScan {
    /// A child's terminal list: once per child, what it says of its own
    /// answer taken over, its flags and counters merged, its hits added to
    /// the union.
    fn accept_done(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        child: usize,
        mut share: crate::pb::SearchShardDone,
    ) -> Result<(), Status> {
        if self.done[child] {
            return Err(Status::internal(format!(
                "relay: child {child} ({}) sent a terminal message twice",
                self.children[child]
            )));
        }
        coordinator.shard_reported(
            child,
            share.status,
            share.coverage.take(),
            std::mem::take(&mut share.issues),
        )?;
        coordinator.shard_answered(ShardReport {
            shard: child,
            stage: QueryStage::Dense,
            by_replica: false,
            rows: share.hits.len() as u64,
            elapsed: self.started.elapsed(),
        });
        self.done[child] = true;
        self.remaining -= 1;
        self.known.merge(
            child,
            self.mask.as_ref(),
            &share.geo_columns_known,
            &share.filter_columns_known,
        )?;
        if let Some(stats) = share.stats {
            add_scan_stats(
                self.stats.get_or_insert_with(Default::default),
                stats,
                child,
            )?;
        }
        self.hits.extend(share.hits);
        Ok(())
    }

    /// A child failed or timed out before its terminal list. The relay
    /// goes on without it when its parent accepts a partial answer and the
    /// error is one a child may be left out for; otherwise the error ends
    /// the scan.
    pub(super) fn child_failed(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        child: usize,
        error: Status,
    ) -> Result<(), Status> {
        let waited = self.started.elapsed();
        if self.done[child] || !coordinator.lose_shard(child, QueryStage::Dense, &error, waited) {
            return Err(error);
        }
        self.left_out[child] = true;
        self.done[child] = true;
        self.remaining -= 1;
        Ok(())
    }
}

/// Act on one event; `Ok(false)` ends the scan without an answer (the
/// parent is gone).
pub(super) async fn on_shard_event(
    event: ShardEvent,
    scan: &mut ShardScan,
    coordinator: &CoordinatorServiceImpl,
    senders: &[Option<mpsc::Sender<SearchShardRequest>>],
    tx: &ParentTx,
) -> Result<bool, Status> {
    use search_shard_request::Payload as Down;
    use search_shard_response::Payload as Up;
    match event {
        // Whatever a child the relay went on without still had queued.
        ShardEvent::Child(child, _) if scan.left_out[child] => Ok(true),
        ShardEvent::Parent(Some(Ok(SearchShardRequest {
            payload: Some(Down::FloorUpdate(update)),
        }))) => {
            if !update.floor.is_nan() {
                for sender in senders.iter().flatten() {
                    // Floors are monotone: a raise a full channel drops is
                    // superseded by the next, and a closed child is done.
                    let _ = sender.try_send(shard_floor(update.floor));
                }
            }
            Ok(true)
        }
        ShardEvent::Parent(Some(Ok(SearchShardRequest {
            payload: Some(Down::Start(_)),
        }))) => Err(Status::invalid_argument(
            "relay: a stream carries one StartShardSearch; another arrived",
        )),
        ShardEvent::Parent(Some(Ok(_))) | ShardEvent::Parent(None) => Ok(true),
        ShardEvent::Parent(Some(Err(status))) => Err(Status::cancelled(format!(
            "relay: the parent's request leg failed: {}",
            status.message()
        ))),
        ShardEvent::Child(
            _,
            Ok(Some(SearchShardResponse {
                payload: Some(Up::FloorUpdate(update)),
            })),
        ) => {
            // A closed parent: nobody reads what the children still scan for.
            let up = SearchShardResponse {
                payload: Some(Up::FloorUpdate(update)),
            };
            Ok(tx.send(Ok(up)).await.is_ok())
        }
        ShardEvent::Child(
            child,
            Ok(Some(SearchShardResponse {
                payload: Some(Up::Done(share)),
            })),
        ) => {
            scan.accept_done(coordinator, child, share)?;
            Ok(true)
        }
        ShardEvent::Child(_, Ok(Some(_))) => Ok(true),
        ShardEvent::Child(child, Ok(None)) if !scan.done[child] => Err(Status::data_loss(format!(
            "relay: child {child} ({}) closed its stream before Done",
            scan.children[child]
        ))),
        ShardEvent::Child(_, Ok(None)) => Ok(true),
        ShardEvent::Child(child, Err(status)) => {
            scan.child_failed(coordinator, child, status).map(|()| true)
        }
    }
}

pub(super) fn map_moved(pinned: &MapSnapshot, revision: u64) -> Status {
    Status::failed_precondition(format!(
        "relay: the shard map moved from revision {} (generation {}) to revision {revision} \
         during SearchShard; the scan was opened under the older map and is not completed; \
         retry under the current one",
        pinned.control_revision, pinned.topology_generation
    ))
}
