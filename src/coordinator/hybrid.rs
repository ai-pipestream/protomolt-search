//! Validated hybrid execution with shared shard dispatch and ranked fusion.

mod dispatch;
mod raw_legs;
mod streamed_leg;

use self::dispatch::LocalHybridReply;
use self::raw_legs::{RawLegs, VectorLeg};
use super::hybrid_context::{HybridQuery, HybridRound};
use super::hybrid_reduce::{finish_two_level, fuse_clustered_shard, hybrid_debug, GlobalHybrid};
use super::lexical_leg::{HybridAnswer, HybridText};
use super::*;

/// The fused hits of a hybrid round, its profile and what its vector scan
/// did.
type FusedRound = (Vec<HybridHit>, Option<HybridDebug>, DenseScanExecution);

/// How a round of raw legs ended.
enum RawRound {
    Fused(Box<FusedRound>),
    /// A shard was lost while the vector leg streamed.
    LostShard,
    /// A shard's data changed between its two calls.
    Written,
}

impl CoordinatorServiceImpl {
    /// Hybrid vector + BM25 search:
    ///
    /// 1. analyze `text` into query terms (same analysis options as
    ///    ingest, as in [`Self::fanout_bm25`]);
    /// 2. TermStats fan-out and merge into GLOBAL corpus stats;
    /// 3. fuse per `legs.fusion_mode`: GLOBAL_RANK and SCORE_BLEND fetch
    ///    raw shard legs and fuse once on the coordinator (RRF over
    ///    global ranks, or normalize-and-combine over global scores);
    ///    TWO_LEVEL lets each shard RRF-fuse locally and RRF-merges the
    ///    shard lists (the fallback for incomparable scores).
    pub async fn fanout_hybrid_context(
        &self,
        query: HybridQuery<'_>,
    ) -> Result<(Vec<HybridHit>, Option<HybridDebug>), Status> {
        let answer = self.fanout_hybrid_with_terms(query).await?;
        Ok((answer.hits, answer.debug))
    }

    pub(super) async fn fanout_hybrid_with_terms(
        &self,
        query: HybridQuery<'_>,
    ) -> Result<HybridAnswer<HybridHit>, Status> {
        let input = query.input();
        self.check_vector_scan(input.filters(), false)?;
        if self.scoped_vector_scan() && self.query_read_versions.is_none() {
            let (pinned, reads) = self.pin_read_versions().await?;
            let result = Box::pin(pinned.fanout_hybrid_with_terms(query)).await;
            pinned.validate_read_versions(&reads).await?;
            return result;
        }
        if input.k() == 0 || input.vector().is_empty() {
            return Ok(HybridAnswer::default());
        }
        if !self.hybrid_is_clustered() && query.legs().vector_weight > 0.0 {
            self.ensure_shard_vector_rows().await?;
        }
        let total_started = std::time::Instant::now();
        let (text, analysis_ms) = self.analyze_hybrid_input(input, true).await?;
        let (hits, mut debug, stats_ms, exec) = self.hybrid_stats_rounds(query, &text).await?;
        if let Some(debug) = debug.as_mut() {
            debug.analysis_ms = analysis_ms;
            debug.stats_ms = stats_ms;
            debug.total_ms = total_started.elapsed().as_secs_f32() * 1e3;
        }
        Ok(HybridAnswer {
            hits,
            debug,
            exec,
            expansions: text.into_expansions(),
        })
    }

    /// Run rounds until one is answered under statistics no shard has moved
    /// past. Statistics that turn out stale are fetched again once. A round
    /// whose vector leg streams asks a shard twice, so writes have twice the
    /// chance to spoil it: when they do, both legs come in one call instead,
    /// which then has the same two tries as if it had been asked first.
    async fn hybrid_stats_rounds(
        &self,
        query: HybridQuery<'_>,
        text: &HybridText,
    ) -> Result<(Vec<HybridHit>, Option<HybridDebug>, f32, DenseScanExecution), Status> {
        let started = std::time::Instant::now();
        if query.legs().fusion_mode == FusionMode::Decomposed {
            self.require_every_shard("decomposed hybrid")?;
        }
        let mut vector_leg = self.raw_vector_leg(query);
        let mut fresh = false;
        loop {
            let (lexical, claims) = text.resolve(self, fresh).await?;
            let stats_ms = started.elapsed().as_secs_f32() * 1e3;
            let round = HybridRound::new(query, &lexical, &claims, self.node_addrs.len())?;
            let result = match query.legs().fusion_mode {
                FusionMode::TwoLevel => self.fanout_hybrid_two_level(round).await.map(Some),
                FusionMode::Decomposed => self.fanout_hybrid_decomposed(round).await.map(Some),
                _ => self.fanout_hybrid_global_rank(round, vector_leg).await,
            };
            let streamed = vector_leg == VectorLeg::Streamed;
            match result {
                Ok(None) => {
                    self.stats_cache.invalidate_all();
                    (vector_leg, fresh) = (VectorLeg::WithLexical, false);
                }
                Err(error) if fresh && streamed && is_stale_stats(&error) => {
                    self.stats_cache.invalidate_all();
                    (vector_leg, fresh) = (VectorLeg::WithLexical, false);
                }
                Err(error) if !fresh && is_stale_stats(&error) => {
                    self.stats_cache.invalidate_all();
                    fresh = true;
                }
                Err(error) => return Err(error),
                Ok(Some((hits, mut debug, exec))) => {
                    if let Some(debug) = debug.as_mut() {
                        debug.terms = lexical.terms.clone();
                    }
                    // A signal asks for the body's statistics, not another
                    // field's.
                    if lexical.field.is_empty() {
                        self.remember_lexical_basis(super::request_scope::LexicalBasis {
                            terms: lexical.terms,
                            analysis_fingerprint: lexical.analysis_fingerprint,
                            global: lexical.global,
                            claims,
                        });
                    }
                    return Ok((hits, debug, stats_ms, exec));
                }
            }
        }
    }
}

impl CoordinatorServiceImpl {
    fn hybrid_is_clustered(&self) -> bool {
        #[cfg(feature = "net")]
        {
            self.clustered_vectors.is_some()
        }
        #[cfg(not(feature = "net"))]
        {
            false
        }
    }

    /// The clustered provider's per-shard vector legs, filtered under the
    /// round's own mask.
    async fn hybrid_clustered_vectors(
        &self,
        round: HybridRound<'_>,
        two_level: bool,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Vec<Vec<(u64, f64)>>, Status> {
        #[cfg(feature = "net")]
        {
            let ranges = self
                .product_label_ranges(mask, crate::pb::QueryStage::Hybrid)
                .await?;
            let query = round.query();
            if !two_level && query.legs().vector_weight == 0.0 {
                return Ok(vec![Vec::new(); self.node_addrs.len()]);
            }
            // The leg of a two-level round is cut where it is fused.
            let tie_complete = !two_level && query.legs().cut_is_tie_complete();
            self.clustered_local_vector_legs(
                query.input().request_id(),
                query.input().vector(),
                fusion::LegCut::raw(query.legs().leg_k as usize, tie_complete),
                query.input().filters(),
                &ranges,
                mask,
            )
            .await
        }
        #[cfg(not(feature = "net"))]
        {
            let _ = (round, two_level, mask);
            unreachable!("clustered vectors require the net feature")
        }
    }

    /// The dense read barrier and shard mask of one hybrid round; a clustered
    /// provider scans no product shard, so it takes no barrier. The mask is
    /// the round's one reading of `shard_pruning`: both legs, the clustered
    /// provider's filter pass, the known-column handshake and the receipt
    /// take it.
    fn hybrid_admission(
        &self,
        query: HybridQuery<'_>,
        clustered: bool,
    ) -> Result<HybridAdmission, Status> {
        let admission = if clustered {
            None
        } else {
            self.vector_read_barrier()?
        };
        #[cfg(test)]
        open_hooks::reach(query.input().request_id(), open_hooks::Point::BeforeMask);
        let mask = if clustered {
            self.shard_mask(query.input().filters().tree.as_ref())
        } else {
            self.vector_scan_mask(query.input().filters().tree.as_ref())
        };
        #[cfg(test)]
        open_hooks::reach(query.input().request_id(), open_hooks::Point::AfterMask);
        Ok((admission, mask))
    }

    /// Fold the clustered provider's per-shard vector legs into `merged`;
    /// returns each shard's vector hit count.
    async fn collect_clustered_legs(
        &self,
        round: HybridRound<'_>,
        merged: &mut GlobalHybrid,
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<Vec<u32>, Status> {
        let mut vector_counts = vec![0u32; self.node_addrs.len()];
        for (shard, hits) in self
            .hybrid_clustered_vectors(round, false, mask)
            .await?
            .into_iter()
            .enumerate()
        {
            vector_counts[shard] = u32::try_from(hits.len()).unwrap_or(u32::MAX);
            for &(id, _) in &hits {
                merged.owners.insert(id, shard as u32);
            }
            merged.vector.push((shard as u32, hits));
        }
        Ok(vector_counts)
    }

    /// The round's execution receipt: the vector leg's evidence, and the
    /// shards the round's mask kept both legs from.
    async fn hybrid_leg_execution(
        &self,
        clustered: bool,
        vector_weight: f32,
        scans: &[(usize, Option<ShardScanStats>)],
        mask: Option<&crate::placement::ShardMask>,
    ) -> Result<DenseScanExecution, Status> {
        let exec = if vector_weight == 0.0 {
            DenseScanExecution::default()
        } else if clustered {
            let rows = self
                .clustered_quality_identity()
                .await?
                .map_or(0, |id| id.rows);
            clustered_scan_execution(rows)
        } else {
            let refs: Vec<(usize, Option<&ShardScanStats>)> =
                scans.iter().map(|(s, st)| (*s, st.as_ref())).collect();
            self.evidence_from_shard_stats(&refs, 0)
        };
        Ok(DenseScanExecution {
            shards_skipped: mask.map_or(0, |mask| mask.skipped_count()),
            ..exec
        })
    }

    /// Where the vector leg of a `GLOBAL_RANK` or `SCORE_BLEND` round comes
    /// from.
    fn raw_vector_leg(&self, query: HybridQuery<'_>) -> VectorLeg {
        if self.hybrid_is_clustered() {
            VectorLeg::Clustered
        } else if self.hybrid_vector_leg_streams(query.legs(), query.input().filters()) {
            VectorLeg::Streamed
        } else {
            VectorLeg::WithLexical
        }
    }

    /// `GLOBAL_RANK` and `SCORE_BLEND`: both legs of every shard, merged by
    /// raw score and fused once. A round whose vector leg streamed and that
    /// lost a shard runs again over the shards that are left: the others
    /// pruned that leg under a floor the lost shard's rows had a part in.
    /// `None` when a shard was written to between its two calls: one call
    /// for both legs reads them under one lock.
    async fn fanout_hybrid_global_rank(
        &self,
        round: HybridRound<'_>,
        vector_leg: VectorLeg,
    ) -> Result<Option<FusedRound>, Status> {
        loop {
            match self.raw_legs_round(round, vector_leg).await? {
                RawRound::Fused(answer) => return Ok(Some(*answer)),
                RawRound::LostShard => {}
                RawRound::Written => return Ok(None),
            }
        }
    }

    /// One round of raw legs, fused if its legs belong together.
    async fn raw_legs_round(
        &self,
        round: HybridRound<'_>,
        vector_leg: VectorLeg,
    ) -> Result<RawRound, Status> {
        let started = std::time::Instant::now();
        let query = round.query();
        let clustered = vector_leg == VectorLeg::Clustered;
        let (admission, mask) = self.hybrid_admission(query, clustered)?;
        let mut legs = RawLegs::new(self, query, mask.as_ref(), vector_leg);
        if clustered {
            let mask = mask.as_ref();
            legs.vector_counts = self
                .collect_clustered_legs(round, &mut legs.merged, mask)
                .await?;
        }
        let tasks = self.spawn_global_hybrid(
            round,
            mask.as_ref(),
            &admission,
            vector_leg != VectorLeg::WithLexical,
        )?;
        let exec = if vector_leg == VectorLeg::Streamed {
            let lost = self.lost_shards();
            let (stream, ()) = tokio::try_join!(
                self.stream_vector_leg(round, mask.as_ref()),
                legs.collect(self, &admission, tasks)
            )?;
            let Some(stream) = stream.filter(|_| self.lost_shards() == lost) else {
                return Ok(RawRound::LostShard);
            };
            if !legs.read_as_one(&stream) {
                return Ok(RawRound::Written);
            }
            Some(legs.take_stream(self, stream))
        } else {
            legs.collect(self, &admission, tasks).await?;
            None
        };
        if clustered {
            legs.merged
                .forget_shards(|shard| self.shard_lost(shard as usize));
        }
        self.hybrid_round_closed(&admission, legs.answered).await?;
        legs.known.refuse_unknown(query.input().filters())?;
        let exec = match exec {
            Some(exec) => DenseScanExecution {
                shards_skipped: mask.as_ref().map_or(0, |mask| mask.skipped_count()),
                ..exec
            },
            None => {
                let weight = query.legs().vector_weight;
                self.hybrid_leg_execution(clustered, weight, &legs.scans, mask.as_ref())
                    .await?
            }
        };
        let legs_ms = started.elapsed().as_secs_f32() * 1e3;
        let fusion_started = std::time::Instant::now();
        let hits = legs.merged.finish(query);
        let debug = hybrid_debug(query, legs.debug, legs_ms, fusion_started);
        Ok(RawRound::Fused(Box::new((hits, debug, exec))))
    }

    /// The shards the request goes on without.
    fn lost_shards(&self) -> Vec<usize> {
        let shards = 0..self.node_addrs.len();
        shards.filter(|&shard| self.shard_lost(shard)).collect()
    }

    pub(super) async fn fanout_hybrid_two_level(
        &self,
        round: HybridRound<'_>,
    ) -> Result<(Vec<HybridHit>, Option<HybridDebug>, DenseScanExecution), Status> {
        let started = std::time::Instant::now();
        let query = round.query();
        let clustered = self.hybrid_is_clustered();
        let (admission, mask) = self.hybrid_admission(query, clustered)?;
        let vector_legs = if clustered {
            self.hybrid_clustered_vectors(round, true, mask.as_ref())
                .await?
        } else {
            Vec::new()
        };
        let tasks =
            self.spawn_local_hybrid(round, mask.as_ref(), &admission, clustered, &vector_legs)?;
        let mut known = Self::filter_known(query.input().filters(), mask.as_ref());
        let mut shard_debug = Vec::new();
        let mut lists = Vec::new();
        let mut scans = Vec::new();
        let rows = |reply: &LocalHybridReply| match reply {
            LocalHybridReply::Clustered { response, vector } => {
                vector.len() + response.bm25_hits.len()
            }
            LocalHybridReply::Plain(response) => response.hits.len(),
        };
        for task in tasks {
            let Some((shard, elapsed, reply)) = self.hybrid_reply(task, &admission, rows).await?
            else {
                continue;
            };
            let (hits, scan) =
                unpack_two_level_reply(shard, reply, query, &admission, &mut known, &mut scans)?;
            if query.debug() {
                shard_debug.push(HybridShardDebug {
                    shard,
                    rpc_ms: elapsed.as_secs_f32() * 1e3,
                    vector_hits: hits.iter().filter(|hit| hit.vector_rank.is_some()).count() as u32,
                    bm25_hits: hits.iter().filter(|hit| hit.bm25_rank.is_some()).count() as u32,
                    scan,
                });
            }
            lists.push((shard, hits));
        }
        self.hybrid_round_closed(&admission, lists.len()).await?;
        known.refuse_unknown(query.input().filters())?;
        let exec = self
            .hybrid_leg_execution(clustered, query.legs().vector_weight, &scans, mask.as_ref())
            .await?;
        let legs_ms = started.elapsed().as_secs_f32() * 1e3;
        let fusion_started = std::time::Instant::now();
        let hits = finish_two_level(lists, query);
        Ok((
            hits,
            hybrid_debug(query, shard_debug, legs_ms, fusion_started),
            exec,
        ))
    }
}

fn unpack_two_level_reply(
    shard: u32,
    reply: LocalHybridReply,
    query: HybridQuery<'_>,
    admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
    known: &mut FilterKnown,
    scans: &mut Vec<(usize, Option<ShardScanStats>)>,
) -> Result<(Vec<crate::pb::HybridLegHit>, Option<ShardScanStats>), Status> {
    let (mut hits, scan) = match reply {
        LocalHybridReply::Clustered { response, vector } => {
            known.merge_shard(
                shard as usize,
                &response.geo_columns_known,
                &response.filter_columns_known,
            )?;
            (
                fuse_clustered_shard(vector, response.bm25_hits, query.legs()),
                None,
            )
        }
        LocalHybridReply::Plain(response) => {
            accept_hybrid_receipt(
                admission,
                shard,
                response.read_receipt.as_ref(),
                "hybrid fusion read receipt mismatch",
            )?;
            known.merge_shard(
                shard as usize,
                &response.geo_columns_known,
                &response.filter_columns_known,
            )?;
            scans.push((shard as usize, response.vector_scan));
            (response.hits, response.vector_scan)
        }
    };
    if query.legs().min_vector_score > 0.0 {
        hits.retain(|hit| {
            hit.vector_rank.is_some() && hit.vector_score >= query.legs().min_vector_score
        });
    }
    Ok((hits, scan))
}

type HybridAdmission = (
    Option<Arc<crate::vector_read::VectorReadBarrier>>,
    Option<crate::placement::ShardMask>,
);

pub(super) fn accept_hybrid_receipt(
    admission: &Option<Arc<crate::vector_read::VectorReadBarrier>>,
    shard: u32,
    receipt: Option<&crate::pb::VectorReadReceipt>,
    mismatch: &str,
) -> Result<(), Status> {
    match (admission, receipt) {
        (Some(admission), Some(receipt)) => admission.accept(shard as usize, receipt),
        (None, None) => Ok(()),
        _ => Err(Status::failed_precondition(mismatch)),
    }
}
