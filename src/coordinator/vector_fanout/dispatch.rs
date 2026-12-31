//! Shared dispatch of one unary vector fan-out and its reply stream.

use super::*;
use crate::coordinator::request_entry::{KeptRows, ShardReport};
use crate::coordinator::stream_transport::shard_failure;
use crate::pb::QueryStage;

type ShardReply = (
    u32,
    Duration,
    Result<hedge::ShardAnswered, hedge::ShardFailed>,
);

/// Whether the answers of a pass stand without the shards it lost and the
/// copies whose answers it did not take. Those raised the shared floor as
/// high as `pruned_under`, and the shards that answered dropped rows under
/// it that only their rows outranked. None of those rows can reach the best
/// `top` when that many answered rows score above it. Two kinds of pass
/// stand only when nothing of the kind raised the floor: one that keeps
/// groups, not rows, and one in which a graph walk ended at the floor or on
/// patience, since rows above the floor may lie beyond a candidate the walk
/// skipped under it. A walk that skipped under the floor and then ran out
/// of patience reports only the patience, so either ending counts.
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

/// What a vector fan-out asks of every shard, in each of its passes.
#[derive(Clone, Copy)]
pub(in crate::coordinator) struct VectorAsk<'a> {
    pub(in crate::coordinator) request_id: &'a str,
    pub(in crate::coordinator) vector: &'a [f32],
    pub(in crate::coordinator) k: u32,
    pub(in crate::coordinator) tie_complete: bool,
    /// Keep the best row of each parent, not the best rows.
    pub(in crate::coordinator) collapse: bool,
    pub(in crate::coordinator) filters: &'a RequestFilters,
    /// The stage the shards' answers report under. A seed pass shares no
    /// floor between its shards, so its answers never depend on timing.
    pub(in crate::coordinator) stage: QueryStage,
    pub(in crate::coordinator) copies: CopiesAsked<'a>,
}

/// Which copies of its shards a pass may ask, and which of two first.
#[derive(Clone, Copy)]
pub(in crate::coordinator) enum CopiesAsked<'a> {
    /// The primary first, unless the request waited for it in vain, and its replica by
    /// failover or hedge.
    Both,
    /// The copy that answered an earlier pass first, then the other.
    AfterPass(&'a AnsweredBy),
}

impl CopiesAsked<'_> {
    fn first(self, shard: u32) -> Leg {
        match self {
            Self::AfterPass(answered_by) => answered_by.get(&shard).copied(),
            Self::Both => None,
        }
        .unwrap_or(Leg::Primary)
    }
}

/// Per shard, the copy whose answer a pass took.
pub(in crate::coordinator) type AnsweredBy = HashMap<u32, Leg>;

/// Per shard, the copy the later passes of a fan-out ask alone, with the
/// error of its other copy when that one had failed. A pass dropped over a
/// floor of the copy that did not answer leaves the shard here: asked
/// again as a pair, its copies could end the same way.
#[derive(Default)]
pub(in crate::coordinator) struct AskedAlone(HashMap<u32, (Leg, Option<Status>)>);

impl AskedAlone {
    /// The copies of `shard` a pass asks, `first` before the other where it
    /// asks both.
    fn copies(
        &self,
        (shard, first): (u32, Leg),
        primary: crate::link::NodeLink,
        replica: Option<crate::link::NodeLink>,
    ) -> hedge::Copies {
        match (self.0.get(&shard), replica) {
            (Some((Leg::Replica, primary_error)), Some(replica)) => {
                hedge::Copies::Alone(Leg::Replica, replica, primary_error.clone())
            }
            (Some((Leg::Primary, replica_error)), _) => {
                hedge::Copies::Alone(Leg::Primary, primary, replica_error.clone())
            }
            (_, Some(replica)) if first == Leg::Replica => {
                hedge::Copies::Both(Leg::Replica, replica, Some(primary))
            }
            (_, replica) => hedge::Copies::Both(Leg::Primary, primary, replica),
        }
    }
}

/// The passes of a fan-out that it dropped and ran again: how many, how
/// many of them the floors of shards' other copies would have dropped on
/// their own, and the hedges they fired and won. Carried into the pass that
/// stands, which reports the fan-out as a whole.
#[derive(Clone, Copy, Default)]
pub(in crate::coordinator) struct DroppedPasses {
    pub(in crate::coordinator) passes: u64,
    pub(in crate::coordinator) other_copy: u64,
    hedges: u64,
    hedge_wins: u64,
}

impl DroppedPasses {
    /// None yet, with the hedges a seed pass `fired` and those that `won`.
    pub(super) fn after_seed((fired, won): (u64, u64)) -> Self {
        Self {
            hedges: fired,
            hedge_wins: won,
            ..Default::default()
        }
    }

    /// Count `scan`, a pass that could not stand, and those it carries.
    pub(super) fn note(&mut self, scan: &ShardDispatch) {
        self.passes += 1 + scan.dropped.passes;
        self.other_copy += u64::from(scan.under_other_copy) + scan.dropped.other_copy;
        self.hedges += scan.hedges.load(AtomicOrdering::Relaxed);
        self.hedge_wins += scan.hedge_wins.load(AtomicOrdering::Relaxed);
        crate::metrics::record_dense_pass_dropped(scan.under_other_copy);
    }

    /// Hand the dropped passes to `scan`, the pass that stood, beside any it
    /// already carries.
    pub(super) fn carry_into(self, scan: &mut ShardDispatch) {
        scan.hedges.fetch_add(self.hedges, AtomicOrdering::Relaxed);
        scan.hedge_wins
            .fetch_add(self.hedge_wins, AtomicOrdering::Relaxed);
        scan.dropped.passes += self.passes;
        scan.dropped.other_copy += self.other_copy;
    }
}

/// One vector fan-out in flight. The workers abort when this drops.
pub(in crate::coordinator) struct ShardDispatch {
    done_rx: mpsc::Receiver<ShardReply>,
    _workers: tokio::task::JoinSet<()>,
    raised: Arc<Vec<Raised>>,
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
    /// Whether this pass could not stand under the floors of the copies
    /// of shards whose answers it did not take alone, whatever the shards
    /// it lost raised.
    under_other_copy: bool,
    /// The passes of this fan-out dropped before this one stood.
    pub(in crate::coordinator) dropped: DroppedPasses,
    pub(super) answered_by: AnsweredBy,
    /// The stage the shards' answers and losses report under.
    stage: QueryStage,
    /// Per shard, the beam `SearchRequest.shard_beam_multiple` gave it.
    beams: Vec<Option<u32>>,
}

impl ShardDispatch {
    /// Every shard's terminal reply in arrival order, each with its filter
    /// flags merged and its answer reported to the request. A shard the
    /// request goes on without sends none. `None` when this pass cannot
    /// stand and the shards that are left must be asked again: without a
    /// shard it lost, or under a floor of the copy of a shard that did not
    /// give that shard's answer, which is judged as a lost shard's floor is
    /// and leaves the shard in `alone`. `top` is the number of rows the
    /// caller keeps, where it keeps the best rows and not the best groups.
    /// Any other shard failure, or a lost worker, ends the fan-out.
    pub(in crate::coordinator) async fn replies(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        top: Option<usize>,
        alone: &mut AskedAlone,
    ) -> Result<Option<Vec<ShardDone>>, Status> {
        let mut answered = Vec::with_capacity(self.active);
        let mut pruned_under = f32::NEG_INFINITY;
        let mut under_the_other_copy = Vec::new();
        let mut by_other_copies = f32::NEG_INFINITY;
        for _ in 0..self.active {
            let Some((shard, elapsed, reply)) = self.done_rx.recv().await else {
                return Err(Status::internal("fan-out completed without all shards"));
            };
            let raised = &self.raised[shard as usize];
            match reply {
                Ok(reply) => {
                    let by_the_other = raised.by(reply.leg().other());
                    if by_the_other > f32::NEG_INFINITY {
                        pruned_under = pruned_under.max(by_the_other);
                        by_other_copies = by_other_copies.max(by_the_other);
                        let asked = (reply.leg(), reply.other_error.clone());
                        under_the_other_copy.push((shard, asked));
                    }
                    answered.push((shard, elapsed, reply));
                }
                Err(hedge::ShardFailed { error, by_replica }) => {
                    let keeping = KeptRows {
                        held: Vec::new(),
                        rows: 0,
                        elapsed,
                        by_replica,
                    };
                    let shard = shard as usize;
                    if !coordinator.lose_shard_keeping(shard, self.stage, &error, keeping) {
                        return Err(shard_failure(shard, &error));
                    }
                    pruned_under = pruned_under.max(raised.by_either());
                }
            }
        }
        if answered.is_empty() && self.active > 0 {
            coordinator.require_an_answer()?;
        }
        if !stands_without_the_lost(&answered, pruned_under, top) {
            self.under_other_copy = !stands_without_the_lost(&answered, by_other_copies, top);
            alone.0.extend(under_the_other_copy);
            return Ok(None);
        }
        if let Some(top) = top {
            self.report_full_beams(coordinator, &answered, top);
        }
        let mut done = Vec::with_capacity(answered.len());
        for (shard, elapsed, reply) in answered {
            done.push(self.accept(coordinator, shard, elapsed, reply)?);
        }
        Ok(Some(done))
    }

    /// Report every shard that walked a beam narrower than `top`, returned
    /// a reply as long as that beam, and whose lowest row still made the
    /// best `top` of the pass: rows of the best `top` past its beam may be
    /// missing. When the pass has fewer than `top` rows, every row made it.
    fn report_full_beams(
        &self,
        coordinator: &CoordinatorServiceImpl,
        answered: &[(u32, Duration, hedge::ShardAnswered)],
        top: usize,
    ) {
        if self.beams.iter().all(Option::is_none) {
            return;
        }
        let lists = answered.iter().map(|(shard, _, answer)| {
            let rows = answer.done.hits.iter();
            (*shard, rows.map(|hit| (hit.vector_id, hit.score)).collect())
        });
        let best = crate::merge::merge_topk(lists, top);
        let last_kept = match best.last() {
            Some(hit) if best.len() == top => hit.score,
            _ => f32::NEG_INFINITY,
        };
        for (shard, _, answer) in answered {
            let Some(beam) = self.beams.get(*shard as usize).copied().flatten() else {
                continue;
            };
            let rows = &answer.done.hits;
            let full = rows.len() >= beam as usize && rows.len() < top;
            let lowest = rows
                .iter()
                .map(|hit| hit.score)
                .fold(f32::INFINITY, f32::min);
            if full && lowest >= last_kept {
                coordinator.shard_beam_full(*shard as usize, self.stage, beam, rows.len());
            }
        }
    }

    /// Merge one answer's filter flags and report it to the request.
    fn accept(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        shard: u32,
        elapsed: Duration,
        mut answered: hedge::ShardAnswered,
    ) -> Result<ShardDone, Status> {
        self.answered_by.insert(shard, answered.leg());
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
        if let Some(primary_error) = answered.primary_error() {
            coordinator.shard_failed_over(shard as usize, self.stage, primary_error);
        }
        coordinator.shard_answered(ShardReport {
            shard: shard as usize,
            stage: self.stage,
            by_replica: answered.by_replica,
            rows: answered.done.hits.len() as u64,
            elapsed,
        });
        Ok((shard, elapsed.as_secs_f32() * 1e3, answered.done))
    }
}

impl CoordinatorServiceImpl {
    /// Ask the shards until a pass stands; its dispatch and every shard's
    /// terminal reply. A pass that cannot stand runs again over the shards
    /// that are left, each asked through the copies `replies` left it.
    pub(in crate::coordinator) async fn standing_vector_pass(
        &self,
        ask: &VectorAsk<'_>,
    ) -> Result<(ShardDispatch, Vec<ShardDone>), Status> {
        let top = (!ask.collapse).then_some(ask.k as usize);
        let mut alone = AskedAlone::default();
        let mut dropped = DroppedPasses::default();
        // Every pass skips the shards of this one reading, so the pass that
        // stands reports the skips the whole fan-out made.
        #[cfg(test)]
        open_hooks::reach(ask.request_id, open_hooks::Point::BeforeMask);
        let mask = self.vector_scan_mask(ask.filters.tree.as_ref());
        #[cfg(test)]
        open_hooks::reach(ask.request_id, open_hooks::Point::AfterMask);
        loop {
            let mut scan = self
                .dispatch_vector_shards(ask, mask.as_ref(), &alone)
                .await?;
            #[cfg(test)]
            let stands = !open_hooks::drops_pass(ask.request_id);
            #[cfg(not(test))]
            let stands = true;
            let replies = if stands {
                scan.replies(self, top, &mut alone).await?
            } else {
                None
            };
            if let Some(replies) = replies {
                dropped.carry_into(&mut scan);
                return Ok((scan, replies));
            }
            dropped.note(&scan);
            #[cfg(test)]
            open_hooks::reach(ask.request_id, open_hooks::Point::AfterDroppedPass);
        }
    }

    /// Refuse a request whose every shard to be `asked` is lost already.
    fn require_a_shard_of(&self, asked: impl Fn(usize) -> bool) -> Result<(), Status> {
        let mut shards = 0..self.node_addrs.len();
        match shards.any(|shard| asked(shard) && !self.shard_lost(shard)) {
            true => Ok(()),
            false => self.require_an_answer(),
        }
    }

    /// Start one `SearchShard` attempt (hedged, deadline-bound) per shard
    /// `mask` keeps.
    async fn dispatch_vector_shards(
        &self,
        ask: &VectorAsk<'_>,
        mask: Option<&crate::placement::ShardMask>,
        alone: &AskedAlone,
    ) -> Result<ShardDispatch, Status> {
        let (filters, n_nodes) = (ask.filters, self.node_addrs.len());
        if n_nodes == 0 {
            return Err(Status::failed_precondition("no shard nodes configured"));
        }

        self.ensure_shard_vector_rows().await?;
        let asked = |shard: usize| mask.is_none_or(|mask| !mask.skipped[shard]);
        self.require_a_shard_of(asked)?;
        #[cfg(test)]
        open_hooks::record_opened(ask.request_id, (0..n_nodes).map(asked).collect());
        let ctx = self.shard_query_ctx(ask, mask, n_nodes)?;
        let (hedges, hedge_wins) = (Arc::clone(&ctx.hedges), Arc::clone(&ctx.hedge_wins));
        let raised = Arc::clone(&ctx.raised);
        let known = Self::filter_known(filters, mask);
        // A shard the request already goes on without answers nothing, so
        // the fold stays unproven for it.
        let colocation = crate::colocation::FleetColocation::new(
            n_nodes,
            mask.map(|mask| mask.skipped.as_slice()),
        );
        let (done_tx, done_rx) = mpsc::channel::<ShardReply>(n_nodes);
        let workers = self.spawn_shard_workers(&ctx, mask, (alone, ask.copies), done_tx)?;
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
            raised,
            known,
            colocation,
            active,
            hedges,
            hedge_wins,
            shard_hits,
            shard_stats,
            shard_wall_ms,
            skipped,
            under_other_copy: false,
            dropped: DroppedPasses::default(),
            answered_by: AnsweredBy::new(),
            stage: ask.stage,
            beams: shard_beams(&ctx, n_nodes),
        })
    }

    /// What every shard worker of one dispatch shares.
    fn shard_query_ctx(
        &self,
        ask: &VectorAsk<'_>,
        mask: Option<&crate::placement::ShardMask>,
        n_nodes: usize,
    ) -> Result<ShardQueryCtx, Status> {
        let filters = ask.filters;
        Ok(ShardQueryCtx {
            vector_field: Arc::from(self.vector_field()?),
            embedding_model: Arc::from(self.embedding_model()?),
            admission: self.vector_read_barrier(mask)?,
            as_of: Arc::new((0..n_nodes).map(|shard| self.pinned_rows(shard)).collect()),
            request_id: Arc::from(ask.request_id),
            vector: Arc::new(ask.vector.to_vec()),
            k: ask.k,
            tie_complete: ask.tie_complete,
            collapse: ask.collapse,
            filters: Arc::new(filters.clone()),
            share_floors: ask.stage != QueryStage::DenseSeed,
            shard_filters: Arc::new(self.shard_filter_trees(filters, mask)),
            left_out: Arc::new(self.left_out_by_shard()),
            every_child: self.asks_every_shard,
            shard_floor_shares: Arc::new(self.shard_floor_share_ppms(filters, mask)),
            tracker: Arc::new(Mutex::new(FloorTracker::new())),
            gfloor: Arc::new(watch::channel(f32::NEG_INFINITY).0),
            raised: Arc::new((0..n_nodes).map(|_| Raised::default()).collect()),
            hedges: Arc::new(AtomicU64::new(0)),
            hedge_wins: Arc::new(AtomicU64::new(0)),
            terms: self.fanout_terms(),
            asked: Arc::from(""),
            until: None,
        })
    }

    /// One hedged worker per shard the mask keeps and the request has not
    /// already gone on without; each sends its terminal reply on `done_tx`,
    /// which closes once every worker has.
    fn spawn_shard_workers(
        &self,
        ctx: &ShardQueryCtx,
        mask: Option<&crate::placement::ShardMask>,
        (alone, asked): (&AskedAlone, CopiesAsked<'_>),
        done_tx: mpsc::Sender<ShardReply>,
    ) -> Result<tokio::task::JoinSet<()>, Status> {
        let replicas_first = match asked {
            CopiesAsked::Both => self.replicas_first(),
            CopiesAsked::AfterPass(_) => Vec::new(),
        };
        let mut workers = tokio::task::JoinSet::new();
        for shard in 0..self.node_addrs.len() {
            if mask.is_some_and(|m| m.skipped[shard]) || self.shard_lost(shard) {
                continue;
            }
            let primary = self.node_client(&self.node_addrs[shard])?;
            let replica = self.replica_addrs.get(shard).and_then(|r| r.as_deref());
            let replica = replica.map(|addr| self.node_client(addr)).transpose()?;
            let first = match replicas_first.contains(&(shard as u32)) {
                true => Leg::Replica,
                false => asked.first(shard as u32),
            };
            let copies = alone.copies((shard as u32, first), primary, replica);
            let ctx = ShardQueryCtx {
                asked: Arc::from(self.copy_address(shard, first == Leg::Replica)),
                ..ctx.clone()
            };
            let hedge_delay = self.knobs.hedge_delay();
            let done_tx = done_tx.clone();
            workers.spawn(async move {
                let t0 = std::time::Instant::now();
                let (admission, terms) = (ctx.admission.clone(), ctx.terms.clone());
                let run = hedge::run_shard_with_hedge(shard as u32, copies, ctx, hedge_delay);
                let result = run.await;
                if let (Some(admission), Err(failed)) = (admission, &result) {
                    terms.settle(&admission, shard, &failed.error);
                }
                let _ = done_tx.send((shard as u32, t0.elapsed(), result)).await;
            });
        }
        Ok(workers)
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
