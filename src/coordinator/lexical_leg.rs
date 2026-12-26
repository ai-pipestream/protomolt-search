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

/// An analyzed hybrid text. A phrase chooses its field and terms from what
/// every shard holds, so each statistics round resolves the leg again.
pub(super) enum HybridText {
    Terms {
        terms: Vec<String>,
        analysis_fingerprint: u64,
    },
    Phrase(Box<PhraseClause>),
}

impl HybridText {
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
            Self::Phrase(phrase) => phrase.resolve(coordinator, fresh).await,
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
        let Some(phrase) = input.phrase() else {
            let (terms, ms) = self.analyze_hybrid_terms(input, omit_empty).await?;
            let text = HybridText::Terms {
                terms,
                analysis_fingerprint: crate::analyzer::analysis_fingerprint(input.spec()),
            };
            return Ok((text, ms));
        };
        // As on a leg without a phrase, the server's synonym table does not
        // expand the text.
        let clause = crate::pb::LexicalQuery {
            text: input.text().to_string(),
            analysis: input.spec().cloned(),
            phrase: Some(phrase),
            synonyms_off: true,
            ..Default::default()
        };
        let clause = PhraseClause::analyze(self, &clause).await?;
        let ms = started.elapsed().as_secs_f32() * 1e3;
        Ok((HybridText::Phrase(Box::new(clause)), ms))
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
