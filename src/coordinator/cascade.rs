//! Tie-complete vector candidate selection followed by lexical cascade reranking.

use super::hybrid_context::{CascadeQuery, HybridInput};
use super::lexical_leg::{HybridAnswer, HybridText, LexicalLeg};
use super::*;

type CascadePool = Vec<(u64, u32, f64)>;

/// What a stage of a cascade came to.
enum CascadeStage<T> {
    Done(T),
    /// The request goes on without a shard, or a node below a relay, whose rows
    /// the stage may have held.
    LostShard,
}

/// The vector half of a cascade: its candidates, and the pool they make.
struct CascadeScan {
    candidates: FanoutResult,
    exec: DenseScanExecution,
    pool: CascadePool,
    millis: f32,
}

impl CascadeScan {
    /// The pool's rows by their shard.
    fn by_shard(&self) -> HashMap<u32, Vec<u64>> {
        let mut by_shard: HashMap<u32, Vec<u64>> = HashMap::new();
        for (doc_id, shard, _) in &self.pool {
            by_shard.entry(*shard).or_default().push(*doc_id);
        }
        by_shard
    }
}

/// The pool's lexical scores, and each shard's time and scored rows.
struct CascadeScores {
    started: std::time::Instant,
    scores: HashMap<u64, f64>,
    shards: HashMap<u32, (f32, u32)>,
}

struct CascadeRescore {
    /// The terms the pool was scored with.
    terms: Vec<String>,
    stats_ms: f32,
    scored: CascadeScores,
}

struct CascadeTiming {
    total: std::time::Instant,
    fusion: std::time::Instant,
    analysis_ms: f32,
    legs_ms: f32,
}

impl CoordinatorServiceImpl {
    /// Vector candidates rescored by the lexical leg; see [`CascadeQuery`].
    pub async fn fanout_cascade_context(
        &self,
        query: CascadeQuery<'_>,
    ) -> Result<(Vec<CascadeHit>, Option<HybridDebug>), Status> {
        let answer = self.fanout_cascade_with_terms(query).await?;
        Ok((answer.hits, answer.debug))
    }

    pub(super) async fn fanout_cascade_with_terms(
        &self,
        query: CascadeQuery<'_>,
    ) -> Result<HybridAnswer<CascadeHit>, Status> {
        let input = query.input();
        if input.k() == 0 || input.vector().is_empty() {
            return Ok(HybridAnswer::default());
        }
        let total = std::time::Instant::now();
        let (text, analysis_ms) = self.analyze_hybrid_input(input, false).await?;
        let (scan, rescore) = self.cascade_rounds(query, &text).await?;
        let CascadeScan {
            mut candidates,
            exec,
            pool,
            millis,
        } = scan;
        let legs_ms = millis + rescore.scored.started.elapsed().as_secs_f32() * 1e3;
        let fusion = std::time::Instant::now();
        let hits = rank_cascade(
            pool,
            &rescore.scored.scores,
            &mut candidates.rerank_candidates,
            input.k(),
        );
        let debug = cascade_debug(
            query,
            &candidates,
            &rescore,
            CascadeTiming {
                total,
                fusion,
                analysis_ms,
                legs_ms,
            },
        );
        Ok(HybridAnswer {
            hits,
            debug,
            exec,
            expansions: text.into_expansions(),
        })
    }

    async fn cascade_candidates(
        &self,
        input: HybridInput<'_>,
    ) -> Result<CascadeStage<(FanoutResult, DenseScanExecution)>, Status> {
        #[cfg(feature = "net")]
        if self.clustered_vectors.is_some() {
            return self.clustered_cascade_candidates(input).await;
        }
        self.ensure_shard_vector_rows().await?;
        let result = self
            .fanout_search(
                input.request_id(),
                input.vector(),
                input.k(),
                true,
                input.filters(),
            )
            .await?;
        let exec = self.evidence_from_fanout(&result, 0);
        Ok(CascadeStage::Done((result, exec)))
    }

    /// The candidates of the clustered provider, which are lost when a shard is
    /// that no longer says which of them are its own.
    #[cfg(feature = "net")]
    async fn clustered_cascade_candidates(
        &self,
        input: HybridInput<'_>,
    ) -> Result<CascadeStage<(FanoutResult, DenseScanExecution)>, Status> {
        self.check_vector_scan(input.filters(), false)?;
        let rows = self
            .clustered_quality_identity()
            .await?
            .map_or(0, |id| id.rows);
        let candidates = self
            .clustered_vector_candidates(
                input.request_id(),
                input.vector(),
                input.k(),
                None,
                true,
                input.filters(),
            )
            .await?;
        let losses = self.losses();
        let ranges = self
            .product_label_ranges(candidates.mask.as_ref(), crate::pb::QueryStage::Hybrid)
            .await?;
        if self.losses() != losses {
            return Ok(CascadeStage::LostShard);
        }
        let mut shard_hits: Vec<(u32, Vec<(u64, f32)>)> = (0..self.node_addrs.len())
            .map(|shard| (shard as u32, Vec::new()))
            .collect();
        let shards_skipped = candidates.shards_skipped();
        for (doc_id, score) in candidates.hits {
            let owner = Self::product_owner(&ranges, doc_id)?;
            shard_hits[owner as usize].1.push((doc_id, score));
        }
        let exec = DenseScanExecution {
            shards_skipped,
            ..clustered_scan_execution(rows)
        };
        let candidates = FanoutResult {
            opportunistic: Vec::new(),
            shard_stats: vec![None; self.node_addrs.len()],
            shard_wall_ms: (0..self.node_addrs.len())
                .map(|shard| (shard as u32, 0.0))
                .collect(),
            shard_hits,
            hits: Vec::new(),
            hedges_fired: 0,
            hedge_wins: 0,
            passes_dropped: 0,
            passes_dropped_other_copy: 0,
            rerank_candidates: HashMap::new(),
            shards_skipped: Vec::new(),
            parents_colocated: false,
            seeded_cap: None,
            seeded_cap_dropped: false,
            seeded_cap_lowered: false,
        };
        Ok(CascadeStage::Done((candidates, exec)))
    }

    /// Read the statistics, scan for the pool and score it, every shard at the
    /// version its statistics counted. When one was written to since cached
    /// statistics counted it, all of it runs again under fresh ones. It also runs
    /// again when the request goes on without a shard that the pool had rows of, or
    /// may have had: other rows take their places.
    async fn cascade_rounds(
        &self,
        query: CascadeQuery<'_>,
        text: &HybridText,
    ) -> Result<(CascadeScan, CascadeRescore), Status> {
        let mut stats_ms = 0.0;
        let mut labels = None;
        let mut fresh = false;
        loop {
            let started = std::time::Instant::now();
            let (lexical, claims) = text.resolve(self, fresh).await?;
            stats_ms += started.elapsed().as_secs_f32() * 1e3;
            let round = self.cascade_round(query, &lexical, claims, &mut labels);
            match round.await {
                Err(error) if !fresh && is_stale_stats(&error) => {
                    self.stats_cache.invalidate_all();
                    fresh = true;
                }
                Err(error) => return Err(error),
                Ok(CascadeStage::LostShard) => self.forget_dropped_run(),
                Ok(CascadeStage::Done((scan, scored))) => {
                    let rescore = CascadeRescore {
                        terms: lexical.terms,
                        stats_ms,
                        scored,
                    };
                    return Ok((scan, rescore));
                }
            }
        }
    }

    /// Statistics just read name their rows, and the scan and the scoring read
    /// those. Cached ones may be long out of date: the scan goes out under
    /// their claim, and the shards that take it are scored at the counted
    /// rows. A shard the filter rules out is not scanned, only asked for its
    /// version. Through a relay no claim goes with the scan, so every shard that was
    /// scanned has to score, if only no row, and refuses if it moved on.
    ///
    /// `labels` keeps a clustered provider's scan for a second round: its
    /// labels outlive a shard's row numbers.
    async fn cascade_round(
        &self,
        query: CascadeQuery<'_>,
        lexical: &LexicalLeg,
        claims: Vec<StatsClaim>,
        labels: &mut Option<CascadeScan>,
    ) -> Result<CascadeStage<(CascadeScan, CascadeScores)>, Status> {
        let (mut reader, mut claims) = self.reading_at(claims, false);
        let unproven = !reader.reads_at_pin;
        let mask = self.vector_scan_mask(query.input().filters().tree.as_ref());
        let scan = if let Some(scan) = labels.take() {
            CascadeStage::Done(scan)
        } else if let Some(checked) = reader.scanning_under(&claims).filter(|_| unproven) {
            let unasked = self.check_unasked_shards(mask.as_ref(), &claims);
            let (scan, ()) = tokio::try_join!(checked.cascade_scan(query), unasked)?;
            claims = claims.into_iter().map(StatsClaim::naming).collect();
            (reader, claims) = self.reading_at(claims, true);
            scan
        } else {
            reader.cascade_scan(query).await?
        };
        let CascadeStage::Done(scan) = scan else {
            return Ok(CascadeStage::LostShard);
        };
        let started = std::time::Instant::now();
        let by_shard = scan.by_shard();
        if !self.can_score(&by_shard) {
            return Ok(CascadeStage::LostShard);
        }
        let reader = reader.ruling_out(mask);
        let filters = Some(query.input().filters());
        let scored = reader.bm25_rescore_or_loss(lexical, &claims, &by_shard, &[], filters);
        match scored.await {
            Ok(None) => Ok(CascadeStage::LostShard),
            Ok(Some((scores, shards))) => {
                let scored = CascadeScores {
                    started,
                    scores,
                    shards,
                };
                Ok(CascadeStage::Done((scan, scored)))
            }
            Err(error) => {
                *labels = self.has_clustered_vectors().then_some(scan);
                Err(error)
            }
        }
    }

    /// Whether every row of a pool is on a shard the request still asks. A scan
    /// that lost a shard may have kept the rows it had of it, which nobody can
    /// score.
    fn can_score(&self, by_shard: &HashMap<u32, Vec<u64>>) -> bool {
        let scored = |(shard, ids): (&u32, &Vec<u64>)| {
            !self.shard_lost(*shard as usize) && self.refuse_kept_rows(ids, "cascade").is_ok()
        };
        by_shard.iter().all(scored)
    }

    async fn cascade_scan(
        &self,
        query: CascadeQuery<'_>,
    ) -> Result<CascadeStage<CascadeScan>, Status> {
        let started = std::time::Instant::now();
        let candidates = self.cascade_candidates(query.input()).await?;
        let CascadeStage::Done((candidates, exec)) = candidates else {
            return Ok(CascadeStage::LostShard);
        };
        Ok(CascadeStage::Done(CascadeScan {
            millis: started.elapsed().as_secs_f32() * 1e3,
            pool: cascade_pool(&candidates, query),
            candidates,
            exec,
        }))
    }
}

pub(super) fn cascade_pool(candidates: &FanoutResult, query: CascadeQuery<'_>) -> CascadePool {
    let k = query.input().k();
    let mut all = Vec::new();
    for (shard, hits) in &candidates.shard_hits {
        for &(doc, score) in hits {
            all.push((doc, *shard, f64::from(score)));
        }
    }
    all.sort_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    let boundary = if all.len() >= k as usize {
        all[k as usize - 1].2
    } else {
        f64::NEG_INFINITY
    };
    let boundary = boundary.max(if query.min_vector_score() > 0.0 {
        f64::from(query.min_vector_score())
    } else {
        f64::NEG_INFINITY
    });
    all.into_iter().filter(|hit| hit.2 >= boundary).collect()
}

pub(super) fn rank_cascade(
    pool: CascadePool,
    scores: &HashMap<u64, f64>,
    candidates: &mut HashMap<u64, crate::pb::RerankCandidatePayload>,
    k: u32,
) -> Vec<CascadeHit> {
    let mut ranked: Vec<CascadeHit> = pool
        .into_iter()
        .map(|(doc_id, shard, vector_score)| CascadeHit {
            doc_id,
            rank: 0,
            shard,
            vector_score: vector_score as f32,
            bm25_score: scores.get(&doc_id).copied().unwrap_or(0.0) as f32,
            boost_score: 0.0,
            rerank_candidate: candidates.remove(&doc_id),
        })
        .collect();
    ranked.sort_by(|a, b| {
        b.bm25_score
            .total_cmp(&a.bm25_score)
            .then_with(|| b.vector_score.total_cmp(&a.vector_score))
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    });
    ranked.truncate(k as usize);
    for (index, hit) in ranked.iter_mut().enumerate() {
        hit.rank = index as u32 + 1;
    }
    ranked
}

fn cascade_debug(
    query: CascadeQuery<'_>,
    candidates: &FanoutResult,
    rescore: &CascadeRescore,
    timing: CascadeTiming,
) -> Option<HybridDebug> {
    query.debug().then(|| {
        let mut walls: HashMap<u32, f32> = candidates.shard_wall_ms.iter().copied().collect();
        let mut scans: HashMap<u32, Option<ShardScanStats>> = candidates
            .shard_hits
            .iter()
            .zip(&candidates.shard_stats)
            .map(|((shard, _), stats)| (*shard, *stats))
            .collect();
        let mut shards: Vec<HybridShardDebug> = candidates
            .shard_hits
            .iter()
            .map(|(shard, hits)| {
                let (rescore_wall, rescored) = rescore
                    .scored
                    .shards
                    .get(shard)
                    .copied()
                    .unwrap_or((0.0, 0));
                HybridShardDebug {
                    shard: *shard,
                    rpc_ms: walls.remove(shard).unwrap_or(0.0) + rescore_wall,
                    vector_hits: hits.len() as u32,
                    bm25_hits: rescored,
                    scan: scans.remove(shard).flatten(),
                }
            })
            .collect();
        shards.sort_by_key(|shard| shard.shard);
        HybridDebug {
            fusion_mode: FusionMode::Cascade as i32,
            leg_k: query.input().k(),
            terms: rescore.terms.clone(),
            analysis_ms: timing.analysis_ms,
            stats_ms: rescore.stats_ms,
            legs_ms: timing.legs_ms,
            fusion_ms: timing.fusion.elapsed().as_secs_f32() * 1e3,
            total_ms: timing.total.elapsed().as_secs_f32() * 1e3,
            shards,
            boost_ms: 0.0,
            boost_terms: Vec::new(),
        }
    })
}
