//! Turning a collected stream into its result, and telling the request
//! which shards answered and which it went on without.

use super::*;
use crate::coordinator::request_entry::{KeptRows, ShardReport};
use crate::coordinator::request_scope::KeptRow;
use crate::coordinator::stream_search::RowIdentities;
use crate::pb::QueryStage;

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
            Err(status) => Err(self.end(coordinator, status)),
        }
    }

    /// The rows of the answer, with the rerank candidates the shards still
    /// hold for them.
    pub(super) async fn resolve(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
    ) -> Result<Resolved, Status> {
        self.known.refuse_unknown(self.query.filters)?;
        self.refuse_short(coordinator)?;
        self.collector.publish(
            coordinator,
            self.scoring_fingerprint.as_deref().unwrap_or_default(),
        );
        let mut result = StreamRunResult::empty();
        // Per shard the query went on without, the rows the answer keeps.
        let mut kept: Vec<Vec<KeptRow>> = self.completion.lost.iter().map(|_| Vec::new()).collect();
        let lost = &self.completion.lost;
        let empty = StreamCollector::new(self.query.k, self.query.collapse);
        match std::mem::replace(&mut self.collector, empty) {
            StreamCollector::Rows(rows) => {
                let (all, identities) = rows.finish();
                for hit in all.iter().filter(|hit| lost[hit.shard as usize].is_some()) {
                    let identity = identities.get(&(hit.shard, hit.vector_id)).cloned();
                    kept[hit.shard as usize].push(KeptRow {
                        id: hit.vector_id,
                        identity: Some(identity.flatten()),
                    });
                }
                let limits = self.identity_limits.as_ref();
                let limits = limits.map(|opened| coordinator.exchange_limits(opened));
                let exchange = RowExchange {
                    fanout: &mut self.fanout,
                    scans: &self.completion.summaries,
                    terminal: &mut self.completion.terminal,
                    limits: limits.as_ref(),
                };
                result.hits = exchange.hits(all, identities).await?;
            }
            StreamCollector::Parents(parents) => {
                let seen;
                (result.hits, result.groups, result.chunk_floor, seen) =
                    parents.finish(self.query.k);
                let chunks = result.groups.iter().flat_map(|group| &group.chunks);
                for hit in result.hits.iter().chain(chunks) {
                    for (shard, kept) in kept.iter_mut().enumerate() {
                        let held = seen.contains(&(shard as u32, hit.vector_id));
                        let listed = kept.iter().any(|row| row.id == hit.vector_id);
                        if lost[shard].is_some() && held && !listed {
                            // A collapse stream carries no identities.
                            kept.push(KeptRow {
                                id: hit.vector_id,
                                identity: None,
                            });
                        }
                    }
                }
            }
        }
        Ok(Resolved { result, kept })
    }

    /// The finished answer, told to the request.
    pub(super) fn answer(
        self,
        coordinator: &CoordinatorServiceImpl,
        Resolved { result, kept }: Resolved,
    ) -> StreamRunResult {
        let shared_floor = self.shared_floor();
        let rows_kept: Vec<usize> = kept.iter().map(Vec::len).collect();
        let above = result.hits.iter().filter(|hit| hit.score >= shared_floor);
        let short = above.count() < self.query.k as usize;
        self.completion
            .report(coordinator, kept, short, self.started.elapsed());
        self.completion.finish(result, &rows_kept)
    }
}

/// The post-scan exchange of a row stream.
struct RowExchange<'a> {
    fanout: &'a mut StreamFanout,
    scans: &'a [Option<StreamSearchSummary>],
    terminal: &'a mut [Option<StreamSearchSummary>],
    limits: Option<&'a crate::pb::StreamIdentityLimits>,
}

impl RowExchange<'_> {
    /// The kept rows with the identity each arrived with. When the stream
    /// resolves rerank candidates, the shards still answering are asked for
    /// them, and the identity they resolve must be the one they streamed.
    async fn hits(
        self,
        all: Vec<MergedHit>,
        identities: RowIdentities,
    ) -> Result<Vec<ScoredHit>, Status> {
        let (resolved, mut candidates) = match self.limits {
            Some(limits) => {
                self.fanout
                    .resolve_identities_and_candidates(&all, self.scans, self.terminal, limits)
                    .await?
            }
            None => Default::default(),
        };
        let mut hits = Vec::with_capacity(all.len());
        for hit in all {
            let key = (hit.shard, hit.vector_id);
            let identity = identities.get(&key).cloned().flatten();
            if resolved.get(&key).is_some_and(|found| found != &identity) {
                return Err(Status::failed_precondition(format!(
                    "shard {} resolved another identity for row {} than it streamed",
                    hit.shard, hit.vector_id
                )));
            }
            hits.push(ScoredHit {
                vector_id: hit.vector_id,
                score: hit.score,
                parent_id: 0,
                identity,
                rerank_candidate: candidates.remove(&key).flatten(),
            });
        }
        Ok(hits)
    }
}

impl StreamCompletion {
    /// Tell the request what each asked shard did: answered its scan in
    /// full, or was left out with `kept` of its rows still in the answer.
    /// A shared floor or a seeded cap proves that k rows score above it, so
    /// an answer `short` of k such rows after rows that raised it were set
    /// aside is short because of them: a graph walk of the replica may miss
    /// a row its primary had found. The place may stay empty, or go to a row
    /// below the floor that a shard had sent before the floor reached it,
    /// while the floor pruned better ones.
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
                }
                (None, None) => {}
            }
        }
    }
}
