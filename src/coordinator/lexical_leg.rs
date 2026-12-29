//! The lexical leg of a hybrid search: its query analysis, and the field,
//! terms and statistics every shard scores it with.

use super::hybrid_context::HybridInput;
use super::*;

/// One lexical leg as every shard scores it.
pub(crate) struct LexicalLeg {
    /// The field the terms are looked up and scored in; empty is the body.
    pub(crate) field: String,
    pub(crate) terms: Vec<String>,
    /// The window a scored document must hold, over `terms`.
    pub(crate) phrase: Option<crate::pb::PhraseLeg>,
    pub(crate) analysis_fingerprint: u64,
    pub(crate) global: CorpusStats,
}

impl LexicalLeg {
    /// Plain body terms.
    pub(super) fn body(terms: Vec<String>, analysis_fingerprint: u64, global: CorpusStats) -> Self {
        Self {
            field: String::new(),
            terms,
            phrase: None,
            analysis_fingerprint,
            global,
        }
    }
}

/// An analyzed hybrid text. A clause with a phrase chooses its field and
/// terms from what every shard holds, so each statistics round resolves the
/// leg again.
pub(super) enum HybridText {
    Terms {
        terms: Vec<String>,
        analysis_fingerprint: u64,
    },
    Clause(Box<LeafClause>),
}

/// What a hybrid search found, and what its text expanded to.
pub(super) struct HybridAnswer<Hit> {
    pub(super) hits: Vec<Hit>,
    pub(super) debug: Option<HybridDebug>,
    pub(super) exec: DenseScanExecution,
    pub(super) expansions: Expansions,
}

/// The answer of a search that asked for nothing.
impl<Hit> Default for HybridAnswer<Hit> {
    fn default() -> Self {
        Self {
            hits: Vec::new(),
            debug: None,
            exec: Default::default(),
            expansions: Default::default(),
        }
    }
}

impl HybridText {
    /// What the request's prefixes and synonym rules added.
    pub(super) fn into_expansions(self) -> Expansions {
        match self {
            Self::Terms { .. } => Expansions::default(),
            Self::Clause(clause) => clause.expansions,
        }
    }

    /// The leg under the fleet's current statistics, and the claims they
    /// were read under.
    pub(super) async fn resolve(
        &self,
        coordinator: &CoordinatorServiceImpl,
        fresh: bool,
    ) -> Result<(LexicalLeg, Vec<StatsClaim>), Status> {
        match self {
            Self::Terms {
                terms,
                analysis_fingerprint,
            } => {
                let (global, claims) = coordinator.body_stats(terms, fresh).await?;
                let leg = LexicalLeg::body(terms.clone(), *analysis_fingerprint, global);
                Ok((leg, claims))
            }
            Self::Clause(clause) => clause.resolve(coordinator, fresh).await,
        }
    }
}

impl CoordinatorServiceImpl {
    /// Analyze a hybrid request's text; also how long that took in
    /// milliseconds.
    pub(super) async fn analyze_hybrid_input(
        &self,
        input: HybridInput<'_>,
        omit_empty: bool,
    ) -> Result<(HybridText, f32), Status> {
        let started = std::time::Instant::now();
        let clause = input.lexical();
        if !LeafClause::needed(&clause) {
            let (terms, ms) = self.analyze_hybrid_terms(input, omit_empty).await?;
            let text = HybridText::Terms {
                terms,
                analysis_fingerprint: crate::analyzer::analysis_fingerprint(input.spec()),
            };
            return Ok((text, ms));
        }
        let clause = LeafClause::analyze(self, &clause).await?;
        let ms = started.elapsed().as_secs_f32() * 1e3;
        Ok((HybridText::Clause(Box::new(clause)), ms))
    }

    async fn analyze_hybrid_terms(
        &self,
        input: HybridInput<'_>,
        omit_empty: bool,
    ) -> Result<(Vec<String>, f32), Status> {
        let mut terms = Vec::new();
        if !input.pre_analyzed_terms().is_empty() {
            for term in input.pre_analyzed_terms() {
                if !(terms.contains(term) || omit_empty && term.is_empty()) {
                    terms.push(term.clone());
                }
            }
            return Ok((terms, 0.0));
        }
        let address = self.analysis_addr.clone().ok_or_else(|| {
            Status::unavailable("no analysis backend configured on the coordinator (analysis_addr)")
        })?;
        let started = std::time::Instant::now();
        let analyzed =
            crate::analyzer::analyze_document(&address, input.text(), input.spec()).await?;
        let ms = started.elapsed().as_secs_f32() * 1e3;
        for (term, _, _) in analyzed.into_body().terms {
            if !terms.contains(&term) {
                terms.push(term);
            }
        }
        Ok((terms, ms))
    }
}
