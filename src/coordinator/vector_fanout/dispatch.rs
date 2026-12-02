//! Shared dispatch of one unary vector fan-out and its reply stream.

use super::*;
use crate::coordinator::request_entry::ShardReport;
use crate::coordinator::stream_transport::shard_failure;
use crate::pb::QueryStage;

type ShardReply = (u32, Duration, Result<hedge::ShardAnswered, Status>);

/// Whether the answers of a pass stand without the shards it lost. Those
/// shards raised the shared floor as high as `pruned_under`, and the shards
/// that answered dropped rows under it that only the lost shards' rows
/// outranked. None of those rows can reach the best `top` when that many
/// answered rows score above it. Two kinds of pass stand only when no lost
/// shard raised the floor: one that keeps groups, not rows, and one in
/// which a graph walk ended at the floor or on patience, since rows above
/// the floor may lie beyond a candidate the walk skipped under it. A walk
/// that skipped under the floor and then ran out of patience reports only
/// the patience, so either ending counts.
fn stands_without_the_lost(
    answered: &[(u32, Duration, hedge::ShardAnswered)],
    pruned_under: f32,
    top: Option<usize>,
) -> bool {
    if pruned_under == f32::NEG_INFINITY {
        return true;
    }
    let walk_may_have_skipped = |(_, _, answer): &(u32, Duration, hedge::ShardAnswered)| {
        let stats = answer.done.stats.as_ref();
        stats.is_some_and(|stats| stats.floor_pruned > 0 || stats.patience_stopped > 0)
    };
    let Some(top) = top.filter(|_| !answered.iter().any(walk_may_have_skipped)) else {
        return false;
    };
    let lists = answered.iter().map(|(shard, _, answer)| {
        let rows = answer.done.hits.iter();
        (*shard, rows.map(|hit| (hit.vector_id, hit.score)).collect())
    });
    let best = crate::merge::merge_topk(lists, top);
    best.len() == top && best.last().is_some_and(|hit| hit.score > pruned_under)
}

/// A shard, how long it took in milliseconds, and its terminal list.
pub(in crate::coordinator) type ShardDone = (u32, f32, SearchShardDone);

/// One vector fan-out in flight. The workers abort when this drops.
pub(in crate::coordinator) struct ShardDispatch {
    done_rx: mpsc::Receiver<ShardReply>,
    _workers: tokio::task::JoinSet<()>,
    raised_to: Arc<Vec<AtomicU32>>,
    pub(in crate::coordinator) known: FilterKnown,
    /// The consulted shards' colocation answers; a collapse fan-out folds
    /// each terminal reply in.
    pub(in crate::coordinator) colocation: crate::colocation::FleetColocation,
    /// Shards this pass asks: those the mask did not skip and the request
    /// has not gone on without. Each sends exactly one reply.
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
    /// Every shard's terminal reply in arrival order, each with its filter
    /// flags merged and its answer reported to the request. A shard the
    /// request goes on without sends none. `None` when this pass cannot
    /// stand without such a shard and the shards that are left must be
    /// asked again; `top` is the number of rows the caller keeps, where it
    /// keeps the best rows and not the best groups. Any other shard
    /// failure, or a lost worker, ends the fan-out.
    pub(in crate::coordinator) async fn replies(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        top: Option<usize>,
    ) -> Result<Option<Vec<ShardDone>>, Status> {
        let mut answered = Vec::with_capacity(self.active);
        let mut pruned_under = f32::NEG_INFINITY;
        for _ in 0..self.active {
            let Some((shard, elapsed, reply)) = self.done_rx.recv().await else {
                return Err(Status::internal("fan-out completed without all shards"));
            };
            match reply {
                Ok(reply) => answered.push((shard, elapsed, reply)),
                Err(e)
                    if coordinator.lose_shard(shard as usize, QueryStage::Dense, &e, elapsed) =>
                {
                    let raised = self.raised_to[shard as usize].load(AtomicOrdering::Acquire);
                    pruned_under = pruned_under.max(f32::from_bits(raised));
                }
                Err(e) => return Err(shard_failure(shard as usize, &e)),
            }
        }
        if answered.is_empty() && self.active > 0 {
            coordinator.require_an_answer()?;
        }
        if !stands_without_the_lost(&answered, pruned_under, top) {
            return Ok(None);
        }
        let mut done = Vec::with_capacity(answered.len());
        for (shard, elapsed, reply) in answered {
            done.push(self.accept(coordinator, shard, elapsed, reply)?);
        }
        Ok(Some(done))
    }

    /// Merge one answer's filter flags and report it to the request.
    fn accept(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: u32,
        elapsed: Duration,
        mut answered: hedge::ShardAnswered,
    ) -> Result<ShardDone, Status> {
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
        Ok((shard, elapsed.as_secs_f32() * 1e3, answered.done))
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
        let asked = |shard: usize| mask.as_ref().is_none_or(|mask| !mask.skipped[shard]);
        if !(0..n_nodes).any(|shard| asked(shard) && !self.shard_lost(shard)) {
            self.require_an_answer()?;
        }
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
            raised_to: Arc::new(
                (0..n_nodes)
                    .map(|_| AtomicU32::new(f32::NEG_INFINITY.to_bits()))
                    .collect(),
            ),
            raised_by: Arc::new((0..n_nodes).map(|_| RaisedBy::default()).collect()),
            hedges: Arc::new(AtomicU64::new(0)),
            hedge_wins: Arc::new(AtomicU64::new(0)),
            terms: self.fanout_terms(),
        };
        let (hedges, hedge_wins) = (Arc::clone(&ctx.hedges), Arc::clone(&ctx.hedge_wins));
        let raised_to = Arc::clone(&ctx.raised_to);
        let known = Self::filter_known(filters, mask.as_ref());
        // A shard the request already goes on without answers nothing, so
        // the fold stays unproven for it.
        let colocation = crate::colocation::FleetColocation::new(
            n_nodes,
            mask.as_ref().map(|mask| mask.skipped.as_slice()),
        );
        let (done_tx, done_rx) = mpsc::channel::<ShardReply>(n_nodes);
        let workers = self.spawn_shard_workers(&ctx, mask.as_ref(), done_tx)?;
        let active = workers.len();

        // A skipped shard is a shard with no matching row: no hits, no
        // stats, no wall time.
        let skipped: Vec<u32> = (0..n_nodes as u32)
            .filter(|shard| !asked(*shard as usize))
            .collect();
        let shard_hits = skipped.iter().map(|shard| (*shard, Vec::new())).collect();
        let shard_stats = vec![None; skipped.len()];
        let shard_wall_ms = skipped.iter().map(|shard| (*shard, 0.0)).collect();
        Ok(ShardDispatch {
            done_rx,
            _workers: workers,
            raised_to,
            known,
            colocation,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::ScoredHit;

    /// A shard's answer: its rows, and how many of its graph walks ended at
    /// the floor and on patience.
    fn answered(
        shard: u32,
        scores: &[f32],
        (floor_pruned, patience_stopped): (u32, u32),
    ) -> (u32, Duration, hedge::ShardAnswered) {
        let hit = |(row, score): (usize, &f32)| ScoredHit {
            vector_id: u64::from(shard) * 100 + row as u64,
            score: *score,
            ..Default::default()
        };
        let done = SearchShardDone {
            hits: scores.iter().enumerate().map(hit).collect(),
            stats: Some(ShardScanStats {
                floor_pruned,
                patience_stopped,
                ..Default::default()
            }),
            ..Default::default()
        };
        let answer = hedge::ShardAnswered {
            done,
            by_replica: false,
            primary_error: None,
        };
        (shard, Duration::ZERO, answer)
    }

    #[test]
    fn a_pass_stands_when_the_rows_it_keeps_all_outrank_the_lost_shards_floor() {
        let pass = [
            answered(0, &[0.9, 0.5], (0, 0)),
            answered(1, &[0.8, 0.3], (0, 0)),
        ];
        let never_raised = f32::NEG_INFINITY;
        assert!(stands_without_the_lost(&pass, never_raised, Some(5)));
        assert!(stands_without_the_lost(&pass, never_raised, None));
        assert!(stands_without_the_lost(&pass, 0.7, Some(2)), "0.9, 0.8");
        assert!(
            !stands_without_the_lost(&pass, 0.8, Some(2)),
            "a row at the floor is not above it"
        );
        assert!(
            !stands_without_the_lost(&pass, 0.2, Some(5)),
            "fewer rows than the caller keeps"
        );
        assert!(
            !stands_without_the_lost(&pass, 0.2, None),
            "the caller keeps groups"
        );
    }

    #[test]
    fn a_pass_in_which_a_graph_walk_ended_at_the_floor_or_on_patience_does_not_stand() {
        for walks in [(1, 0), (0, 1)] {
            let pass = [
                answered(0, &[0.9, 0.5], (0, 0)),
                answered(1, &[0.8, 0.3], walks),
            ];
            assert!(!stands_without_the_lost(&pass, 0.7, Some(2)), "{walks:?}");
            assert!(stands_without_the_lost(&pass, f32::NEG_INFINITY, Some(2)));
        }
    }
}
