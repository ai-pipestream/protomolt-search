//! The rounds of one hybrid search: statistics, then both legs under them.

use super::*;

/// The round that answered.
pub(super) struct Answered {
    pub(super) fused: FusedRound,
    pub(super) stats_ms: f32,
    /// Whether every call of the round named the rows it was to read.
    pub(super) at_named_rows: bool,
}

impl CoordinatorServiceImpl {
    /// Run rounds until one reads every shard as its statistics counted it.
    ///
    /// Every call of a round reads the rows its statistics counted, whatever is
    /// written meanwhile. Under cached statistics the lexical leg takes their
    /// claim instead, so a write since then refuses the round and the
    /// statistics are read again once.
    ///
    /// A relay names no rows. Its vector leg streams beside the lexical one
    /// only while nothing is written between the two, so writes that spoil
    /// such a round again leave a last way: both legs in one call, with the
    /// same two tries.
    pub(super) async fn hybrid_stats_rounds(
        &self,
        query: HybridQuery<'_>,
        text: &HybridText,
    ) -> Result<Answered, Status> {
        let started = std::time::Instant::now();
        if query.legs().fusion_mode == FusionMode::Decomposed {
            self.require_every_shard("decomposed hybrid")?;
        }
        let mut vector_leg = self.raw_vector_leg(query);
        let mut fresh = false;
        loop {
            let (lexical, claims) = text.resolve(self, fresh).await?;
            let stats_ms = started.elapsed().as_secs_f32() * 1e3;
            // Every mode's lexical calls take the claims themselves, except that
            // a decomposed search without terms makes none.
            let checked =
                query.legs().fusion_mode != FusionMode::Decomposed || !lexical.terms.is_empty();
            let (reader, claims) = self.reading_at(claims, checked);
            let round = HybridRound::new(query, &lexical, &claims, self.node_addrs.len())?;
            let legs = async {
                match query.legs().fusion_mode {
                    FusionMode::TwoLevel => reader.fanout_hybrid_two_level(round).await.map(Some),
                    FusionMode::Decomposed => {
                        reader.fanout_hybrid_decomposed(round).await.map(Some)
                    }
                    _ => reader.fanout_hybrid_global_rank(round, vector_leg).await,
                }
            };
            let mask = self.vector_scan_mask(query.input().filters().tree.as_ref());
            let unasked = self.check_unasked_shards(mask.as_ref(), &claims);
            let result = tokio::try_join!(legs, unasked).map(|(fused, ())| fused);
            let spoiled = match &result {
                Ok(fused) => fused.is_none(),
                Err(error) => is_stale_stats(error),
            };
            if spoiled && (!fresh || vector_leg == VectorLeg::Streamed) {
                self.stats_cache.invalidate_all();
                if fresh {
                    vector_leg = VectorLeg::WithLexical;
                }
                fresh = !fresh;
                continue;
            }
            let mut fused = result?.ok_or_else(|| {
                Status::internal("a hybrid round of one call per shard read two versions")
            })?;
            if let Some(debug) = fused.1.as_mut() {
                debug.terms = lexical.terms.clone();
            }
            // A signal asks for the body's statistics, not another field's.
            if lexical.field.is_empty() {
                self.remember_lexical_basis(super::super::request_scope::LexicalBasis {
                    terms: lexical.terms,
                    analysis_fingerprint: lexical.analysis_fingerprint,
                    global: lexical.global,
                    claims,
                });
            }
            return Ok(Answered {
                fused,
                stats_ms,
                at_named_rows: reader.reads_at_pin,
            });
        }
    }
}
