//! The raw legs of a `GLOBAL_RANK` or `SCORE_BLEND` round as the shards
//! send them.

use super::super::hybrid_context::HybridQuery;
use super::super::stream_run::StreamRunResult;
use super::dispatch::HybridTask;
use super::*;

/// Where a round's vector leg comes from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum VectorLeg {
    /// The call that serves the shard's lexical leg.
    WithLexical,
    /// A clustered vector provider, before any shard is asked.
    Clustered,
    /// A stream of its own, beside the lexical calls.
    Streamed,
}

/// Both legs of every shard that answered so far.
pub(super) struct RawLegs<'a> {
    query: HybridQuery<'a>,
    vector_leg: VectorLeg,
    pub(super) merged: GlobalHybrid,
    pub(super) known: FilterKnown,
    pub(super) debug: Vec<HybridShardDebug>,
    /// The vector scan of each shard whose one call served both legs.
    pub(super) scans: Vec<(usize, Option<ShardScanStats>)>,
    /// Per shard, the rows of a vector leg that came another way.
    pub(super) vector_counts: Vec<u32>,
    pub(super) answered: usize,
    /// Per shard that answered, the state of its data under the call.
    data_versions: Vec<(usize, Vec<u8>)>,
}

impl<'a> RawLegs<'a> {
    pub(super) fn new(
        coordinator: &CoordinatorServiceImpl,
        query: HybridQuery<'a>,
        mask: Option<&crate::placement::ShardMask>,
        vector_leg: VectorLeg,
    ) -> Self {
        Self {
            query,
            vector_leg,
            merged: GlobalHybrid::default(),
            known: CoordinatorServiceImpl::filter_known(query.input().filters(), mask),
            debug: Vec::new(),
            scans: Vec::new(),
            vector_counts: vec![0; coordinator.node_addrs.len()],
            answered: 0,
            data_versions: Vec::new(),
        }
    }

    /// Take the reply of every shard's call.
    pub(super) async fn collect(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
        tasks: Vec<HybridTask<crate::pb::ShardLegsResponse>>,
    ) -> Result<(), Status> {
        let rows =
            |legs: &crate::pb::ShardLegsResponse| legs.vector_hits.len() + legs.bm25_hits.len();
        for task in tasks {
            let reply = coordinator.hybrid_reply(task, admission, rows).await?;
            let Some((shard, elapsed, mut response)) = reply else {
                continue;
            };
            let issues = std::mem::take(&mut response.issues);
            coordinator.round_told(shard as usize, response.coverage.take(), issues)?;
            self.answered += 1;
            let with_lexical = self.vector_leg == VectorLeg::WithLexical;
            if with_lexical {
                accept_hybrid_receipt(
                    admission,
                    shard,
                    response.read_receipt.as_ref(),
                    "hybrid leg read receipt mismatch",
                )?;
            }
            self.known.merge_shard(
                shard as usize,
                &response.geo_columns_known,
                &response.filter_columns_known,
            )?;
            if self.query.debug() {
                self.debug.push(HybridShardDebug {
                    shard,
                    rpc_ms: elapsed.as_secs_f32() * 1e3,
                    vector_hits: if with_lexical {
                        response.vector_hits.len() as u32
                    } else {
                        self.vector_counts[shard as usize]
                    },
                    bm25_hits: response.bm25_hits.len() as u32,
                    scan: response.vector_scan,
                });
            }
            if with_lexical {
                self.scans.push((shard as usize, response.vector_scan));
                self.merged.collect_raw(shard, response.vector_hits, true);
            }
            self.merged.collect_raw(shard, response.bm25_hits, false);
            self.data_versions
                .push((shard as usize, response.data_version));
        }
        // A relay tells what its lists lack only after they counted as an answer. Unless
        // that is noted, each run finds a copy of it that was not asked yet.
        coordinator.gave_parts();
        Ok(())
    }

    /// Whether every shard's two calls read the same data. A row's number is
    /// its place in the shard, so a compaction between them gives it to
    /// another row, and a row written between them is in one leg only.
    pub(super) fn read_as_one(&self, run: &StreamRunResult) -> bool {
        self.data_versions
            .iter()
            .all(|(shard, version)| same_data(version, &run.summaries[*shard].data_version))
    }

    /// Take the streamed vector leg, and tell what its scan did. A shard's
    /// `vector_hits` are its rows in the leg.
    pub(super) fn take_stream(
        &mut self,
        coordinator: &CoordinatorServiceImpl,
        run: StreamRunResult,
    ) -> DenseScanExecution {
        let exec = coordinator.evidence_from_summaries(
            &run.summaries,
            run.skipped.as_deref(),
            0,
            run.shards_floor_pruned,
        );
        let mut by_shard = vec![Vec::new(); self.vector_counts.len()];
        for (hit, shard) in run.hits.into_iter().zip(run.shards) {
            by_shard[shard as usize].push(crate::pb::RawLegHit {
                doc_id: hit.vector_id,
                score: hit.score,
                rerank_candidate: None,
            });
        }
        for debug in &mut self.debug {
            debug.vector_hits = by_shard[debug.shard as usize].len() as u32;
            debug.scan = Some(scan_stats(&run.summaries[debug.shard as usize]));
        }
        for (shard, rows) in by_shard.into_iter().enumerate() {
            self.merged.collect_raw(shard as u32, rows, true);
        }
        exec
    }
}

/// A stream's summary in the terms of the one call's scan report.
fn scan_stats(summary: &crate::pb::StreamSearchSummary) -> ShardScanStats {
    ShardScanStats {
        candidates_collected: summary.emitted,
        floor_updates_applied: summary.floor_raises_applied,
        segments_total: summary.segments_total,
        segments_skipped: summary.segments_skipped,
        filter_regimes: summary.filter_regimes,
        tail_enumerated_rows: summary.tail_enumerated_rows,
        patience_stopped: summary.patience_stopped,
        floor_pruned: summary.floor_pruned,
        parts_total: summary.parts_total,
        parts_skipped: summary.parts_skipped,
        parts_walked: summary.parts_walked,
        parts_enumerated: summary.parts_enumerated,
        parts_scanned: summary.parts_scanned,
        parts_staged: summary.parts_staged,
        without_vectors: summary.without_vectors,
        ..Default::default()
    }
}

/// Whether two calls that gave these `data_version`s read the same data, and from
/// a relay that of the same children. An empty one says nothing.
fn same_data(one: &[u8], other: &[u8]) -> bool {
    !one.is_empty() && one == other
}

#[cfg(test)]
mod tests {
    use super::same_data;

    #[test]
    fn two_calls_without_a_version_are_not_known_to_have_read_the_same_data() {
        assert!(same_data(b"a", b"a"));
        assert!(!same_data(b"a", b"b"));
        assert!(!same_data(b"a", b""));
        assert!(!same_data(b"", b""));
    }
}
