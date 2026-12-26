//! A phrase clause of a `BooleanQuery`: the single lexical leaf's phrase
//! analysis and routing, resolved into the clause's shard plan.

use super::lexical_context::FusedLexicalQuery;
use super::lexical_fused_plan::FusedProbe;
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
        let query = FusedLexicalQuery::body_phrase(&request, 0, None)?;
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

    /// Choose the clause's route from the fleet's statistics and write its
    /// field, terms, window and global statistics into `leaf`. Returns the
    /// claims the statistics were read under.
    pub(crate) async fn resolve(
        &self,
        coordinator: &CoordinatorServiceImpl,
        fresh: bool,
        leaf: &mut crate::pb::BooleanPlanLexical,
    ) -> Result<Vec<StatsClaim>, Status> {
        let globals = coordinator
            .fused_stats_probing(self.probe.stats_fields(), fresh, self.probe.probe_from())
            .await?;
        let query = FusedLexicalQuery::body_phrase(&self.request, 0, None)?;
        let mut resolved = self.probe.resolve(query.fields(), &globals)?;
        leaf.field = resolved.fields.remove(0).field;
        leaf.terms = resolved.terms.remove(0);
        leaf.phrase = resolved.phrase_legs.remove(0);
        leaf.analysis_fingerprint = resolved.fingerprints[0];
        leaf.global_doc_count = resolved.globals.doc_count;
        leaf.global_total_doc_length = resolved.globals.totals[0];
        leaf.global_doc_frequencies = resolved.globals.dfs.remove(0);
        Ok(globals.epochs)
    }
}
