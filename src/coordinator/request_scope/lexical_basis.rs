//! The term statistics a request's lexical selection was scored under.

use super::RequestScope;
use crate::bm25::CorpusStats;
use crate::stats_identity::StatsClaim;

/// What one lexical selection was scored under: its terms and the sums and
/// version claims of the shards it read the statistics from.
#[derive(Clone, Debug)]
pub(crate) struct LexicalBasis {
    pub(crate) terms: Vec<String>,
    pub(crate) analysis_fingerprint: u64,
    pub(crate) global: CorpusStats,
    pub(crate) claims: Vec<StatsClaim>,
}

impl RequestScope {
    /// Remember what the selection that now stands was scored under, in
    /// place of an earlier run's.
    pub(crate) fn set_lexical_basis(&self, basis: LexicalBasis) {
        self.state().lexical_basis = Some(basis);
    }

    /// What the selection scored `terms` under, when it scored them.
    pub(crate) fn lexical_basis(
        &self,
        terms: &[String],
        analysis_fingerprint: u64,
    ) -> Option<LexicalBasis> {
        self.state()
            .lexical_basis
            .as_ref()
            .filter(|basis| {
                basis.terms == terms && basis.analysis_fingerprint == analysis_fingerprint
            })
            .cloned()
    }
}
