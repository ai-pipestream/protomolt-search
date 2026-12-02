//! Shared dispatch of one unary vector fan-out and its reply stream.

use super::*;
use crate::coordinator::request_entry::ShardReport;
use crate::coordinator::stream_transport::shard_failure;
use crate::pb::QueryStage;

type ShardReply = (u32, Duration, Result<hedge::ShardAnswered, Status>);

/// One vector fan-out in flight. The workers abort when this drops.
pub(in crate::coordinator) struct ShardDispatch {
    done_rx: mpsc::Receiver<ShardReply>,
    _workers: tokio::task::JoinSet<()>,
    pub(in crate::coordinator) known: FilterKnown,
    /// Shards the mask did not skip; each sends exactly one reply.
    pub(in crate::coordinator) active: usize,
    pub(in crate::coordinator) hedges: Arc<AtomicU64>,
    pub(in crate::coordinator) hedge_wins: Arc<AtomicU64>,
    pub(in crate::coordinator) shard_hits: Vec<(u32, Vec<(u64, f32)>)>,
    pub(in crate::coordinator) shard_stats: Vec<Option<ShardScanStats>>,
    pub(in crate::coordinator) shard_wall_ms: Vec<(u32, f32)>,
    /// Shards the mask skipped, in shard order.
    pub(in crate::coordinator) skipped: Vec<u32>,
}

impl ShardDispatch {
    /// The next shard's terminal reply with its filter flags merged, or
    /// `None` for a shard the request goes on without. Any other shard
    /// failure, or a lost worker, ends the fan-out.
    pub(in crate::coordinator) async fn next_done(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<Option<(u32, f32, SearchShardDone)>, Status> {
        let Some((shard, elapsed, reply)) = self.done_rx.recv().await else {
            return Err(Status::internal("fan-out completed without all shards"));
        };
        let wall_ms = elapsed.as_secs_f32() * 1e3;
        let mut answered = match reply {
            Ok(answered) => answered,
            Err(e) if coordinator.lose_shard(shard as usize, QueryStage::Dense, &e, elapsed) => {
                return Ok(None);
            }
            Err(e) => return Err(shard_failure(shard as usize, &e)),
        };
        let done = &mut answered.done;
        self.known.merge_shard(
            shard as usize,
            &done.geo_columns_known,
            &done.filter_columns_known,
        )?;
        coordinator.shard_reported(
            shard as usize,
            done.status,
            done.coverage.take(),
            std::mem::take(&mut done.issues),
        )?;
        if let Some(primary_error) = &answered.primary_error {
            coordinator.shard_failed_over(shard as usize, QueryStage::Dense, primary_error);
        }
        coordinator.shard_answered(ShardReport {
            shard: shard as usize,
            stage: QueryStage::Dense,
            by_replica: answered.by_replica,
            rows: answered.done.hits.len() as u64,
            elapsed,
        });
        Ok(Some((shard, wall_ms, answered.done)))
    }
}

impl CoordinatorServiceImpl {
    /// Start one `SearchShard` attempt (hedged, deadline-bound) per shard the
    /// mask keeps.
    pub(in crate::coordinator) async fn dispatch_vector_shards(
        &self,
        request_id: &str,
        vector: &[f32],
        k: u32,
        tie_complete: bool,
        collapse: bool,
        filters: &RequestFilters,
    ) -> Result<ShardDispatch, Status> {
        let n_nodes = self.node_addrs.len();
        if n_nodes == 0 {
            return Err(Status::failed_precondition("no shard nodes configured"));
        }

        self.ensure_shard_vector_rows().await?;
        let mask = self.vector_scan_mask(filters.tree.as_ref());
        let ctx = ShardQueryCtx {
            admission: self.vector_read_barrier()?,
            request_id: Arc::from(request_id),
            vector: Arc::new(vector.to_vec()),
            k,
            tie_complete,
            collapse,
            filters: Arc::new(filters.clone()),
            shard_filters: Arc::new(self.shard_filter_trees(filters, mask.as_ref())),
            shard_floor_shares: Arc::new(self.shard_floor_share_ppms(filters, mask.as_ref())),
            tracker: Arc::new(Mutex::new(FloorTracker::new())),
            gfloor: Arc::new(watch::channel(f32::NEG_INFINITY).0),
            hedges: Arc::new(AtomicU64::new(0)),
            hedge_wins: Arc::new(AtomicU64::new(0)),
            terms: self.fanout_terms(),
        };
        let (hedges, hedge_wins) = (Arc::clone(&ctx.hedges), Arc::clone(&ctx.hedge_wins));
        let known = Self::filter_known(filters, mask.as_ref());
        let (done_tx, done_rx) = mpsc::channel::<ShardReply>(n_nodes);
        let workers = self.spawn_shard_workers(&ctx, mask.as_ref(), done_tx)?;
        let active = workers.len();

        let mut shard_hits: Vec<(u32, Vec<(u64, f32)>)> = Vec::with_capacity(n_nodes);
        let mut shard_stats: Vec<Option<ShardScanStats>> = Vec::with_capacity(n_nodes);
        let mut shard_wall_ms: Vec<(u32, f32)> = Vec::with_capacity(n_nodes);
        let mut skipped = Vec::new();
        // A skipped shard is a shard with no matching row: no hits, no
        // stats, no wall time.
        for shard in 0..n_nodes {
            if mask.as_ref().is_some_and(|m| m.skipped[shard]) {
                shard_hits.push((shard as u32, Vec::new()));
                shard_stats.push(None);
                shard_wall_ms.push((shard as u32, 0.0));
                skipped.push(shard as u32);
            }
        }
        Ok(ShardDispatch {
            done_rx,
            _workers: workers,
            known,
            active,
            hedges,
            hedge_wins,
            shard_hits,
            shard_stats,
            shard_wall_ms,
            skipped,
        })
    }

    /// One hedged worker per shard the mask keeps and the request has not
    /// already gone on without; each sends its terminal reply on `done_tx`,
    /// which closes once every worker has.
    fn spawn_shard_workers(
        &self,
        ctx: &ShardQueryCtx,
        mask: Option<&crate::placement::ShardMask>,
        done_tx: mpsc::Sender<ShardReply>,
    ) -> Result<tokio::task::JoinSet<()>, Status> {
        let mut workers = tokio::task::JoinSet::new();
        for shard in 0..self.node_addrs.len() {
            if mask.is_some_and(|m| m.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let primary = self.node_client(&self.node_addrs[shard])?;
            let replica = match self.replica_addrs.get(shard).and_then(|r| r.as_deref()) {
                Some(addr) => Some(self.node_client(addr)?),
                None => None,
            };
            let ctx = ctx.clone();
            let hedge_delay = self.knobs.hedge_delay();
            let done_tx = done_tx.clone();
            workers.spawn(async move {
                let t0 = std::time::Instant::now();
                let (admission, terms) = (ctx.admission.clone(), ctx.terms.clone());
                let result =
                    run_shard_with_hedge(shard as u32, primary, replica, ctx, hedge_delay).await;
                if let (Some(admission), Err(error)) = (admission, &result) {
                    terms.settle(&admission, shard, error);
                }
                let _ = done_tx.send((shard as u32, t0.elapsed(), result)).await;
            });
        }
        Ok(workers)
    }
}
