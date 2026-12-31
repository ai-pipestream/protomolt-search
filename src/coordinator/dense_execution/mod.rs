//! Dense provider selection, quality checks, and exact rescoring.

use super::*;

mod at_pin;
mod beside;
mod exact;
mod fleet;
mod provider;
mod quality;
mod resolve;
mod transport;
#[cfg(test)]
mod without_vectors_tests;

pub(crate) use transport::{plan_is_staged, DenseTransport};
pub use transport::{BM25_STREAM_BY_DEFAULT, STREAM_HNSW_BY_DEFAULT, STREAM_SEARCH_BY_DEFAULT};

pub(in crate::coordinator) use at_pin::BackendsAtPin;
pub(in crate::coordinator) use provider::is_configured_ann;

pub(crate) struct ExactRerankScores {
    pub scores: HashMap<u64, f32>,
    pub rows: u64,
    pub logical_bytes: u64,
    pub pages_touched: u64,
    pub tasks: u32,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DenseScanExecution {
    pub(crate) evidence: crate::dense_execution::Evidence,
    pub(crate) fp32_logical_bytes: u64,
    pub(crate) fp32_pages_touched: u64,
    pub(crate) fp32_tasks: u32,
    /// Shards the fan-out's placement mask kept the request from.
    pub(crate) shards_skipped: u32,
}

/// Test instrumentation, not a metric: the times resolving an `AUTO` plan on
/// `coordinator`, or on a clone of it, found the policy it serves drifted
/// from the live fleet. A request run again at a deeper pool resolves its
/// plan again and counts again, and a request whose fallback is then refused
/// has counted already. The process metric counts every coordinator's drifts
/// as one total; a coordinator given a policy of its own counts apart.
#[doc(hidden)]
pub fn dense_policy_drifts(coordinator: &CoordinatorServiceImpl) -> u64 {
    coordinator.dense_execution_policy.drifts()
}

pub(crate) fn dense_status(error: crate::dense_execution::DenseExecutionError) -> Status {
    use crate::dense_execution::DenseExecutionError as Err;
    match error {
        Err::InvalidRequest(msg) => Status::invalid_argument(msg),
        Err::FailedPrecondition(msg) => Status::failed_precondition(msg),
        Err::ReceiptContradiction(msg) => Status::internal(msg),
    }
}

impl CoordinatorServiceImpl {
    pub(crate) fn shard_is_nonempty(&self, shard: usize) -> bool {
        let Some(addr) = self.node_addrs.get(shard) else {
            return true;
        };
        let cache = self
            .shard_vector_rows
            .lock()
            .expect("shard vector row cache poisoned");
        cache.get(addr).copied().unwrap_or(1) > 0
    }

    /// The evidence of one unary fan-out: its consulted shards' scan stats,
    /// and the shards its mask skipped.
    pub(in crate::coordinator) fn evidence_from_fanout(
        &self,
        result: &FanoutResult,
        rows: u64,
    ) -> DenseScanExecution {
        DenseScanExecution {
            shards_skipped: result.shards_skipped.len() as u32,
            ..self.evidence_from_shard_stats(&result.consulted_stats(), rows)
        }
    }

    pub(in crate::coordinator) fn evidence_from_shard_stats(
        &self,
        shard_stats: &[(usize, Option<&ShardScanStats>)],
        rows: u64,
    ) -> DenseScanExecution {
        let mut exec = DenseScanExecution::default();
        let mut regimes = crate::vector::FilterRegimeCounts::default();
        for &(shard, stats) in shard_stats {
            let without = stats.is_some_and(ShardScanStats::states_no_vectors);
            let nonempty = (self.shard_is_nonempty(shard) && !without)
                || stats.is_some_and(|s| s.parts_total > 0);
            if nonempty {
                exec.evidence.consulted_shards += 1;
            }
            let Some(s) = stats else {
                continue;
            };
            if nonempty && s.parts_total > 0 {
                exec.evidence.reported_shards += 1;
            }
            exec.evidence
                .shards
                .push(crate::dense_execution::ShardPartEvidence {
                    parts_total: s.parts_total,
                    parts_skipped: s.parts_skipped,
                    parts_walked: s.parts_walked,
                    parts_enumerated: s.parts_enumerated,
                    parts_scanned: s.parts_scanned,
                    parts_staged: s.parts_staged,
                    fp32_rows_scored: s.fp32_rows_scored,
                });
            regimes.add(crate::vector::FilterRegimeCounts::from_proto(
                s.filter_regimes.as_ref(),
            ));
            exec.evidence.parts_total = exec.evidence.parts_total.saturating_add(s.parts_total);
            exec.evidence.parts_skipped =
                exec.evidence.parts_skipped.saturating_add(s.parts_skipped);
            exec.evidence.parts_walked = exec.evidence.parts_walked.saturating_add(s.parts_walked);
            exec.evidence.parts_enumerated = exec
                .evidence
                .parts_enumerated
                .saturating_add(s.parts_enumerated);
            exec.evidence.parts_scanned =
                exec.evidence.parts_scanned.saturating_add(s.parts_scanned);
            exec.evidence.parts_staged = exec.evidence.parts_staged.saturating_add(s.parts_staged);
            exec.evidence.tail_enumerated_rows = exec
                .evidence
                .tail_enumerated_rows
                .saturating_add(s.tail_enumerated_rows);
            exec.evidence.widest_beam = exec.evidence.widest_beam.max(s.widest_beam);
            exec.evidence.beam_doublings = exec.evidence.beam_doublings.max(s.beam_doublings);
            exec.evidence.entry_restarts = exec
                .evidence
                .entry_restarts
                .saturating_add(s.entry_restarts);
            exec.evidence.patience_stopped = exec
                .evidence
                .patience_stopped
                .saturating_add(s.patience_stopped);
            if s.floor_pruned > 0 {
                exec.evidence.shards_floor_pruned += 1;
            }
            exec.evidence.fp32_rows_scored = exec
                .evidence
                .fp32_rows_scored
                .saturating_add(s.fp32_rows_scored);
            exec.fp32_logical_bytes = exec.fp32_logical_bytes.saturating_add(s.fp32_logical_bytes);
            exec.fp32_pages_touched = exec.fp32_pages_touched.saturating_add(s.fp32_pages_touched);
            exec.fp32_tasks = exec.fp32_tasks.saturating_add(s.fp32_tasks);
        }
        exec.evidence.regimes = regimes.to_proto();
        exec.evidence.rows = rows;
        exec
    }

    /// The evidence of a streamed fan-out. A shard the mask skipped was not
    /// asked, and one the request goes on without sent no certificate, nor
    /// did a relay under which no scan finished.
    pub(in crate::coordinator) fn evidence_from_summaries(
        &self,
        summaries: &[StreamSearchSummary],
        skipped: Option<&[bool]>,
        rows: u64,
        shards_floor_pruned: u32,
    ) -> DenseScanExecution {
        let mut exec = DenseScanExecution::default();
        let mut regimes = crate::vector::FilterRegimeCounts::default();
        for (shard, s) in summaries.iter().enumerate() {
            if skipped.is_some_and(|mask| mask.get(shard).copied().unwrap_or(false))
                || self.shard_lost(shard)
                || s.no_scan_finished()
            {
                continue;
            }
            let nonempty =
                (self.shard_is_nonempty(shard) && !s.states_no_vectors()) || s.parts_total > 0;
            if nonempty {
                exec.evidence.consulted_shards += 1;
                if s.parts_total > 0 {
                    exec.evidence.reported_shards += 1;
                }
            }
            exec.evidence
                .shards
                .push(crate::dense_execution::ShardPartEvidence {
                    parts_total: s.parts_total,
                    parts_skipped: s.parts_skipped,
                    parts_walked: s.parts_walked,
                    parts_enumerated: s.parts_enumerated,
                    parts_scanned: s.parts_scanned,
                    parts_staged: s.parts_staged,
                    fp32_rows_scored: s.fp32_rows_scored,
                });
            regimes.add(crate::vector::FilterRegimeCounts::from_proto(
                s.filter_regimes.as_ref(),
            ));
            exec.evidence.parts_total = exec.evidence.parts_total.saturating_add(s.parts_total);
            exec.evidence.parts_skipped =
                exec.evidence.parts_skipped.saturating_add(s.parts_skipped);
            exec.evidence.parts_walked = exec.evidence.parts_walked.saturating_add(s.parts_walked);
            exec.evidence.parts_enumerated = exec
                .evidence
                .parts_enumerated
                .saturating_add(s.parts_enumerated);
            exec.evidence.parts_scanned =
                exec.evidence.parts_scanned.saturating_add(s.parts_scanned);
            exec.evidence.parts_staged = exec.evidence.parts_staged.saturating_add(s.parts_staged);
            exec.evidence.tail_enumerated_rows = exec
                .evidence
                .tail_enumerated_rows
                .saturating_add(s.tail_enumerated_rows);
            exec.evidence.widest_beam = exec.evidence.widest_beam.max(s.widest_beam);
            exec.evidence.beam_doublings = exec.evidence.beam_doublings.max(s.beam_doublings);
            exec.evidence.entry_restarts = exec
                .evidence
                .entry_restarts
                .saturating_add(s.entry_restarts);
            exec.evidence.widenings_skipped += s.widening.map_or(0, |it| it.skipped());
            exec.evidence.widenings_at_once += s.widening.map_or(0, |it| it.at_once);
            exec.evidence.patience_stopped = exec
                .evidence
                .patience_stopped
                .saturating_add(s.patience_stopped);
            exec.evidence.fp32_rows_scored = exec
                .evidence
                .fp32_rows_scored
                .saturating_add(s.fp32_rows_scored);
            exec.fp32_logical_bytes = exec.fp32_logical_bytes.saturating_add(s.fp32_logical_bytes);
            exec.fp32_pages_touched = exec.fp32_pages_touched.saturating_add(s.fp32_pages_touched);
            exec.fp32_tasks = exec.fp32_tasks.saturating_add(s.fp32_tasks);
        }
        exec.evidence.regimes = regimes.to_proto();
        exec.evidence.shards_floor_pruned = shards_floor_pruned;
        exec.evidence.rows = rows;
        exec.shards_skipped = skipped.map_or(0, |mask| mask.iter().filter(|&&s| s).count() as u32);
        exec
    }
}

pub(crate) fn clustered_scan_execution(rows: u64) -> DenseScanExecution {
    DenseScanExecution {
        evidence: crate::dense_execution::Evidence {
            rows,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// The provider-mismatch line of a cluster health report: empty when
/// every reachable, configured shard scores under one backend kind and
/// scoring fingerprint, else every distinct pair with the shards that
/// serve it.
pub(super) fn provider_mismatch_of(targets: &[ShardHealth]) -> String {
    let mut seen: Vec<((String, String), Vec<String>)> = Vec::new();
    for target in targets {
        let Some(health) = &target.health else {
            continue;
        };
        if health.vector_backend.is_empty() {
            continue;
        }
        let key = (
            health.vector_backend.clone(),
            health.scoring_fingerprint.clone(),
        );
        let who = format!("shard {} ({})", target.shard, target.addr);
        match seen.iter_mut().find(|(k, _)| *k == key) {
            Some((_, shards)) => shards.push(who),
            None => seen.push((key, vec![who])),
        }
    }
    if seen.len() <= 1 {
        return String::new();
    }
    seen.iter()
        .map(|((kind, fingerprint), shards)| format!("{kind}/{fingerprint}: {}", shards.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
}

/// One provider identity the shard fleet agrees on
/// (`CoordinatorServiceImpl::fleet_vector_identity`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FleetVectorIdentity {
    pub provider: String,
    pub scoring_fingerprint: String,
    pub dimensions: u32,
    pub rows: u64,
    /// Whether the provider answers a plain search by walking a graph.
    pub walks: bool,
}

/// Execution transport of the query route resolving a dense leaf.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum DenseRouteMode {
    /// Single dense leaf: streams under `--stream-search`.
    #[default]
    SingleLeaf,
    /// Composite `RRF` / `ScoreBlend` whose vector leg can stream: streams
    /// under `--stream-search`, as a single leaf does.
    CompositeStreamed,
    /// Composite `Cascade`, and an `RRF` / `ScoreBlend` whose request needs
    /// both legs in one call: always executes unary leg rounds.
    CompositeUnary,
    /// Composite `Decomposed`: always streams its vector leg via
    /// `StreamSearch`.
    CompositeDecomposed,
}

/// Request-side key for dense execution policy lookup: raw `k`, optional
/// `candidate_depth` (`selection_k`), route transport mode, and compiled
/// filters for live selectivity.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DenseRequestKey<'a> {
    pub(crate) k: u32,
    pub(crate) candidate_depth: u32,
    pub(crate) route_mode: DenseRouteMode,
    pub(crate) filters: Option<&'a RequestFilters>,
}

/// Hold every shard to one embedding, naming both when two differ. A shard
/// that states none differs from one that states one, unless it holds no
/// vectors: an empty unbound shard (a reshard child before its bind) adds
/// no vector to any answer.
fn hold_embedding(
    held: &mut Option<Option<crate::pb::VectorEmbedding>>,
    backend: &crate::pb::GetVectorBackendResponse,
    shard: usize,
) -> Result<(), Status> {
    let seen = backend.vector_embedding.clone();
    if seen.is_none() && backend.num_vectors == 0 {
        return Ok(());
    }
    let named = |e: Option<&crate::pb::VectorEmbedding>| {
        e.map_or("no embedding".to_string(), crate::mapped_vector::describe)
    };
    match held {
        Some(first) if *first != seen => Err(Status::failed_precondition(format!(
            "shard {shard} holds {}, but an earlier shard holds {}; one collection holds one \
             embedding",
            named(seen.as_ref()),
            named(first.as_ref())
        ))),
        Some(_) => Ok(()),
        None => {
            *held = Some(seen);
            Ok(())
        }
    }
}

/// Hold `actual` as the fleet-wide value on first sight, and refuse with
/// `mismatch` when a later shard reports a different one.
fn hold_uniform<T: PartialEq>(
    held: &mut Option<T>,
    actual: T,
    mismatch: &str,
) -> Result<(), Status> {
    match held {
        Some(value) if *value != actual => Err(Status::failed_precondition(mismatch)),
        Some(_) => Ok(()),
        None => {
            *held = Some(actual);
            Ok(())
        }
    }
}
