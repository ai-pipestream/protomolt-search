//! A phrase outside the single lexical leaf, in a clause of a `BooleanQuery`
//! or the lexical leg of a hybrid search: the leaf's phrase analysis and
//! routing, resolved into one lexical leg.

use super::lexical_context::FusedLexicalQuery;
use super::lexical_fused_plan::FusedProbe;
use super::lexical_leg::LexicalLeg;
use super::*;

/// One analyzed phrase clause. Its route, the source field's token positions
/// or its bigram column, depends on what every shard holds, so each
/// statistics round chooses it again.
pub(crate) struct PhraseClause {
    request: Bm25SearchRequest,
    probe: FusedProbe,
    pub(crate) synonyms: Vec<crate::pb::SynonymExpansion>,
}

impl PhraseClause {
    /// Analyze a lexical clause that carries a phrase constraint.
    pub(crate) async fn analyze(
        coordinator: &CoordinatorServiceImpl,
        clause: &crate::pb::LexicalQuery,
    ) -> Result<Self, Status> {
        let request = Bm25SearchRequest {
            text: clause.text.clone(),
            analysis: clause.analysis.clone(),
            phrase: clause.phrase,
            synonyms: clause.synonyms.clone(),
            synonyms_off: clause.synonyms_off,
            ..Default::default()
        };
        let query = FusedLexicalQuery::body_phrase(&request, 0, &[], None)?;
        let mut synonyms = Vec::new();
        let expansions = LexicalExpansions {
            prefixes: &mut Vec::new(),
            synonyms: &mut synonyms,
        };
        let analyzed = coordinator.analyze_fused_query(&query, expansions).await?;
        let probe = FusedProbe::new(coordinator, &query, analyzed);
        Ok(Self {
            request,
            probe,
            synonyms,
        })
    }

    /// Choose the phrase's route from the fleet's statistics. Returns the
    /// leg it is scored as and the claims the statistics were read under.
    pub(crate) async fn resolve(
        &self,
        coordinator: &CoordinatorServiceImpl,
        fresh: bool,
    ) -> Result<(LexicalLeg, Vec<StatsClaim>), Status> {
        let globals = coordinator
            .fused_stats_probing(self.probe.stats_fields(), fresh, self.probe.probe_from())
            .await?;
        let query = FusedLexicalQuery::body_phrase(&self.request, 0, &[], None)?;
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
}
