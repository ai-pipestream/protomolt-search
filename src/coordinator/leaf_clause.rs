//! A lexical query outside the single lexical leaf, with a phrase, term
//! prefixes or synonym rules: a clause of a `BooleanQuery`, the lexical leg
//! of a hybrid search, or a boost. It gets the leaf's analysis and phrase
//! routing, resolved into one lexical leg.

use super::lexical_context::FusedLexicalQuery;
use super::lexical_fused_plan::FusedProbe;
use super::lexical_leg::LexicalLeg;
use super::*;

/// What a query's prefixes and synonym rules added to its terms.
#[derive(Clone, Default)]
pub(crate) struct Expansions {
    pub(crate) prefixes: Vec<crate::pb::PrefixExpansion>,
    pub(crate) synonyms: Vec<crate::pb::SynonymExpansion>,
}

impl Expansions {
    pub(super) fn sink(&mut self) -> LexicalExpansions<'_> {
        LexicalExpansions {
            prefixes: &mut self.prefixes,
            synonyms: &mut self.synonyms,
        }
    }

    pub(crate) fn extend(&mut self, more: Self) {
        self.prefixes.extend(more.prefixes);
        self.synonyms.extend(more.synonyms);
    }
}

/// One analyzed clause. A phrase's route, the source field's token positions
/// or its bigram column, depends on what every shard holds, so each
/// statistics round chooses it again.
pub(crate) struct LeafClause {
    request: Bm25SearchRequest,
    probe: FusedProbe,
    pub(crate) expansions: Expansions,
}

impl LeafClause {
    /// Whether `query` asks for more than its text's own terms.
    pub(crate) fn needed(query: &crate::pb::LexicalQuery) -> bool {
        query.phrase.is_some() || !query.prefixes.is_empty() || !query.synonyms.is_empty()
    }

    /// Analyze a lexical query and expand its prefixes and synonyms. The
    /// server's synonym table expands a clause with a phrase; one without
    /// gets the rules it carries, as a clause of plain text gets none.
    pub(crate) async fn analyze(
        coordinator: &CoordinatorServiceImpl,
        query: &crate::pb::LexicalQuery,
    ) -> Result<Self, Status> {
        let request = Bm25SearchRequest {
            text: query.text.clone(),
            analysis: query.analysis.clone(),
            phrase: query.phrase,
            prefixes: query.prefixes.clone(),
            synonyms: query.synonyms.clone(),
            synonyms_off: query.synonyms_off || query.phrase.is_none(),
            ..Default::default()
        };
        let query = FusedLexicalQuery::body(&request, 0, &[], None)?;
        let mut expansions = Expansions::default();
        let analyzed = coordinator
            .analyze_fused_query(&query, expansions.sink())
            .await?;
        let probe = FusedProbe::new(coordinator, &query, analyzed);
        Ok(Self {
            request,
            probe,
            expansions,
        })
    }

    /// Choose the phrase's route from the fleet's statistics. Returns the
    /// leg the clause is scored as and the claims the statistics were read
    /// under.
    pub(crate) async fn resolve(
        &self,
        coordinator: &CoordinatorServiceImpl,
        fresh: bool,
    ) -> Result<(LexicalLeg, Vec<StatsClaim>), Status> {
        let globals = coordinator
            .fused_stats_probing(self.probe.stats_fields(), fresh, self.probe.probe_from())
            .await?;
        let query = FusedLexicalQuery::body(&self.request, 0, &[], None)?;
        let mut resolved = self.probe.resolve(query.fields(), &globals)?;
        let leg = LexicalLeg {
            field: resolved.fields.remove(0).field,
            terms: resolved.terms.remove(0),
            phrase: resolved.phrase_legs.remove(0),
            analysis_fingerprint: resolved.fingerprints[0],
            global: CorpusStats {
                doc_count: resolved.globals.doc_count,
                total_doc_length: resolved.globals.totals[0],
                dfs: resolved.globals.dfs.remove(0),
            },
        };
        Ok((leg, globals.epochs))
    }

    /// The clause's score for each of `ids` that matches it. One without
    /// the clause's window, or without any of its terms, is absent.
    pub(crate) async fn signal(
        &self,
        coordinator: &CoordinatorServiceImpl,
        ids: &[u64],
    ) -> Result<HashMap<u64, f32>, Status> {
        coordinator.hold_shards();
        let by_shard = coordinator.signal_shards(ids, "lexical boost")?;
        let mut fresh = false;
        loop {
            let (lexical, claims) = self.resolve(coordinator, fresh).await?;
            if lexical.terms.is_empty() || ids.is_empty() {
                return Ok(HashMap::new());
            }
            match coordinator
                .fanout_bm25_rescore_scores(&lexical, &claims, by_shard.clone(), &[])
                .await
            {
                Err(error) if !fresh && is_stale_stats(&error) => {
                    coordinator.stats_cache.invalidate_all();
                    fresh = true;
                }
                scores => return scores,
            }
        }
    }
}
