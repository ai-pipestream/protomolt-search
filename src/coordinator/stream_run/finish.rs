//! Turning a collected stream into its result, and telling the request
//! which shards answered and which it went on without.

use super::*;
use crate::coordinator::request_entry::{KeptRows, ShardReport};
use crate::coordinator::request_scope::KeptRow;
use crate::coordinator::stream_search::HeldRow;
use crate::pb::{DocumentIdentity, QueryStage};

/// The rows of a finished answer that the request was not told of yet.
pub(super) struct Resolved {
    result: StreamRunResult,
    /// Per shard the query went on without, the rows the answer keeps.
    kept: Vec<Vec<KeptRow>>,
}

impl StreamRun<'_> {
    /// The floor the shards pruned under at the end: the last one shared,
    /// or the seeded cap when that is higher.
    pub(super) fn shared_floor(&self) -> f32 {
        let cap = self.seeded_cap().unwrap_or(f32::NEG_INFINITY);
        self.completion.last_floor.max(cap)
    }

    /// Turn the collected rows into the answer: [`Self::resolve`] and
    /// [`Self::answer`] in one, for a run that no other follows.
    pub(super) async fn finish(
        mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<StreamRunResult, Status> {
        match self.resolve(coordinator).await {
            Ok(resolved) => Ok(self.answer(coordinator, resolved)),
            Err(status) => Err(self.end(status)),
        }
    }

    /// The rows of the answer, with the rerank candidates the shards still
    /// hold for them.
    pub(super) async fn resolve(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<Resolved, Status> {
        self.refuse_unknown_columns(coordinator)?;
        self.refuse_short(coordinator)?;
        self.collector.publish(
            coordinator,
            self.scoring_fingerprint.as_deref().unwrap_or_default(),
        );
        let mut result = StreamRunResult::empty();
        // Per shard the query went on without, the rows the answer keeps.
        let mut kept: Vec<Vec<KeptRow>> = self.completion.lost.iter().map(|_| Vec::new()).collect();
        let lost = &self.completion.lost;
        let empty = StreamCollector::new(self.query.k, self.query.collect);
        let mut keep = |shard: u32, id: u64, identity: Option<&DocumentIdentity>| {
            if lost[shard as usize].is_some() {
                kept[shard as usize].push(KeptRow {
                    id,
                    identity: Some(identity.cloned()),
                });
            }
        };
        let rows = match std::mem::replace(&mut self.collector, empty) {
            StreamCollector::Rows(mut rows) => {
                // No floor counted these, so none of a lost shard's stay.
                let mut extras = rows.take_opportunistic();
                extras.retain(|(shard, _)| lost[*shard as usize].is_none());
                let all = rows.finish()?;
                for HeldRow { hit, identity } in &all {
                    keep(hit.shard, hit.vector_id, identity.as_deref());
                }
                result.shards = all.iter().map(|row| row.hit.shard).collect();
                let rows = all.iter().map(|row| row.hit).collect();
                result.hits = all.into_iter().map(streamed_hit).collect();
                result.opportunistic = crate::coordinator::opportunistic::beside(
                    &result.hits,
                    self.query.k,
                    extras.into_iter().map(|(_, hit)| hit),
                );
                rows
            }
            StreamCollector::Parents(parents) => {
                let parents = parents.finish(self.query.k);
                for chunk in parents.groups.iter().flatten() {
                    keep(chunk.shard, chunk.id, chunk.identity.as_deref());
                }
                let (rows, hits) = parents.hits();
                result.hits = hits;
                result.chunk_floor = parents.chunk_floor;
                result.groups = parents.into_groups();
                rows
            }
        };
        if let Some(opened) = &self.identity_limits {
            let limits = coordinator.exchange_limits(opened);
            let exchange = HitExchange {
                fanout: &mut self.fanout,
                scans: &self.completion.summaries,
                terminal: &mut self.completion.terminal,
                limits: &limits,
            };
            exchange.fill(&rows, &mut result.hits).await?;
        }
        Ok(Resolved { result, kept })
    }

    /// Refuse a filter on a column no shard knows, unless no scan finished
    /// that could say so: with every shard lost, no column is misspelled.
    fn refuse_unknown_columns(&self, coordinator: &CoordinatorServiceImpl) -> Result<(), Status> {
        let done = &self.completion;
        let scanned = |(asked, scan): (&bool, &Option<StreamSearchSummary>)| {
            *asked && scan.as_ref().is_some_and(|scan| !scan.no_scan_finished())
        };
        if !done.asked.iter().zip(&done.summaries).any(scanned) {
            // A relay may have rows of shards that broke off, and no finished
            // scan below it: it knows as little as a shard that was lost.
            let broken = |scan: &StreamSearchSummary| scan.no_scan_finished();
            let mut scans = done.summaries.iter().flatten();
            if done.lost.iter().any(Option::is_some) || scans.any(broken) {
                return Ok(());
            }
            // The shards were lost before this scan, or a filter's placement
            // left none to ask.
            coordinator.require_an_answer()?;
        }
        self.known.refuse_unknown(self.query.filters)
    }

    /// The finished answer, told to the request.
    pub(super) fn answer(
        mut self,
        coordinator: &CoordinatorServiceImpl,
        Resolved { result, kept }: Resolved,
    ) -> StreamRunResult {
        self.fanout.hand_over_held();
        // Not `shared_floor()`: a seeded cap is proven before the run gets
        // here (k rows at or over it), so only the last shared cutoff can
        // leave the answer short. Taking the max with the cap again would
        // count a proven answer as short.
        let shared_floor = self.completion.last_floor;
        let rows_kept: Vec<usize> = kept.iter().map(Vec::len).collect();
        let above = result.hits.iter().filter(|hit| hit.score >= shared_floor);
        let short = above.count() < self.query.k as usize;
        self.completion
            .report(coordinator, kept, short, self.started.elapsed());
        self.completion.finish(result, &rows_kept)
    }
}

fn streamed_hit(HeldRow { hit, identity }: HeldRow) -> ScoredHit {
    ScoredHit {
        vector_id: hit.vector_id,
        score: hit.score,
        parent_id: 0,
        identity: identity.map(|identity| *identity),
        rerank_candidate: None,
        ..Default::default()
    }
}

/// The post-scan exchange for the hits of the answer.
struct HitExchange<'a> {
    fanout: &'a mut StreamFanout,
    scans: &'a [Option<StreamSearchSummary>],
    terminal: &'a mut [Option<StreamSearchSummary>],
    limits: &'a crate::pb::StreamIdentityLimits,
}

impl HitExchange<'_> {
    /// Give each hit its rerank candidate. The shards still answering are
    /// asked for the `rows` the hits are, and the identity they resolve must
    /// be the one they streamed.
    async fn fill(self, rows: &[MergedHit], hits: &mut [ScoredHit]) -> Result<(), Status> {
        let (resolved, mut candidates) = self
            .fanout
            .resolve_identities_and_candidates(rows, self.scans, self.terminal, self.limits)
            .await?;
        for (row, hit) in rows.iter().zip(hits) {
            let key = (row.shard, row.vector_id);
            if resolved
                .get(&key)
                .is_some_and(|found| *found != hit.identity)
            {
                return Err(Status::failed_precondition(format!(
                    "shard {} resolved another identity for row {} than it streamed",
                    row.shard, row.vector_id
                )));
            }
            hit.rerank_candidate = candidates.remove(&key).flatten();
        }
        Ok(())
    }
}

impl StreamCompletion {
    /// Tell the request what each asked shard did: answered its scan in
    /// full, or was left out with `kept` of its rows still in the answer.
    /// A shared floor proves that k rows score above it, so an answer `short`
    /// of k such rows after rows that raised it were set aside is short
    /// because of them: a graph walk of the replica may miss a row its
    /// primary had found. The place may stay empty, or go to a row below the
    /// floor that a shard had sent before the floor reached it, while the
    /// floor pruned better ones.
    pub(super) fn report(
        &self,
        coordinator: &CoordinatorServiceImpl,
        kept: Vec<Vec<KeptRow>>,
        short: bool,
        elapsed: Duration,
    ) {
        for (shard, held) in kept.into_iter().enumerate() {
            if !self.asked[shard] {
                continue;
            }
            match (&self.lost[shard], &self.summaries[shard]) {
                (Some((error, given)), _) => {
                    let keeping = KeptRows {
                        rows: held.len() as u64,
                        held,
                        elapsed: *given,
                        by_replica: self.by_replica[shard],
                    };
                    let lost =
                        coordinator.lose_shard_keeping(shard, QueryStage::Dense, error, keeping);
                    if lost && self.pruned_with[shard] {
                        coordinator.shard_pruned_by_dropped_rows(shard, QueryStage::Dense);
                    }
                }
                (None, Some(summary)) => {
                    // A primary that answered after its replica failed is
                    // no failover, as on the unary route.
                    let primary_error = self.failed_over[shard].as_ref();
                    if let Some(primary_error) = primary_error.filter(|_| self.by_replica[shard]) {
                        coordinator.shard_failed_over(shard, QueryStage::Dense, primary_error);
                    }
                    coordinator.shard_answered(ShardReport {
                        shard,
                        stage: QueryStage::Dense,
                        by_replica: self.by_replica[shard],
                        rows: summary.emitted,
                        elapsed,
                    });
                    if short && self.pruned_with[shard] {
                        coordinator.shard_pruned_by_dropped_rows(shard, QueryStage::Dense);
                    }
                    // Its first walk is all the shard gave: the answer says so.
                    let widening = summary.widening.as_ref();
                    if let Some(widening) = widening.filter(|it| it.skipped() > 0) {
                        coordinator.shard_skipped_widening(shard, QueryStage::Dense, widening);
                    }
                }
                (None, None) => {}
            }
        }
    }
}
