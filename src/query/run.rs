//! One prepared request: everything validation fixed before a shard is
//! asked, handed to the route that serves the selection's shape.

use std::time::Instant;

use tonic::Status;

use super::boosts::BoostPlan;
use super::cursor::Cursor;
use super::prepare_dense::DensePlan;
use super::selection::Plan;
use crate::coordinator::{CoordinatorServiceImpl, LeafClause};
use crate::pb::{LexicalQuery, QueryRequest};
use crate::turbo_bridge::query_plan::BoundOnePassQuery;
use crate::turbo_bridge::query_reader::QueryMoment;

/// What every phase reads: the coordinator the request runs on (scoped
/// to the selection's vector field when it has a dense leaf), the
/// request, its validated selection, and the clocks.
#[derive(Clone, Copy)]
pub(super) struct Base<'a> {
    pub(super) coordinator: &'a CoordinatorServiceImpl,
    pub(super) req: &'a QueryRequest,
    pub(super) plan: &'a Plan<'a>,
    pub(super) moment: Option<QueryMoment>,
    pub(super) t_total: Instant,
    pub(super) deeper: Deeper,
}

/// How often one request is searched again for a page that rows before its
/// cursor left short. Each time costs a whole search, so the number is
/// small; a page still short after them is served as it is, with a cursor.
pub(super) const DEEPER_RUNS: u32 = 3;

/// What earlier runs of this request found out about its cursor: a search
/// that is not exact (a graph walk) can find, when it goes deeper for a
/// later page, rows that rank before the boundary. They take places of the
/// page, so the request is run again that much deeper.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Deeper {
    /// The boundary's rank in the last run's fetch, when that run was
    /// short of the page for it.
    pub(super) boundary: Option<u32>,
    /// Runs made for it so far.
    pub(super) runs: u32,
}

impl Deeper {
    pub(super) fn may_run_again(&self) -> bool {
        self.runs < DEEPER_RUNS
    }

    /// The next run, from `boundary`, the rank the boundary has now. Each
    /// run starts deeper than the one before it, and there are only
    /// [`DEEPER_RUNS`].
    pub(super) fn run_from(self, boundary: u32) -> Result<Self, Status> {
        if !self.may_run_again() || self.boundary.is_some_and(|at| boundary <= at) {
            return Err(Status::internal(format!(
                "a page asked to be searched from rank {boundary} of its cursor after {} \
                 deeper run(s), the last from {:?}",
                self.runs, self.boundary
            )));
        }
        Ok(Self {
            boundary: Some(boundary),
            runs: self.runs + 1,
        })
    }
}

/// The depths a route runs at.
pub(super) struct Depths {
    /// The candidate-set depth the final page is drawn from.
    pub(super) selection_k: u32,
    /// How deep the underlying route is asked to answer.
    pub(super) fetch_k: u32,
    /// Whether a collapse that finds too few groups may re-run deeper.
    pub(super) collapse_may_deepen: bool,
    /// Whether the fetch is as deep as the cursor's rank and the page ask
    /// for and no deeper: a page that rows before the boundary leave short
    /// can then be searched again deeper.
    pub(super) page_may_deepen: bool,
}

pub(super) struct Run<'a> {
    pub(super) base: Base<'a>,
    /// Purely observational: the same request with profile off returns
    /// identical hits, bitwise.
    pub(super) prof: Option<crate::pb::QueryProfile>,
    /// The selection's CEL filters as one predicate, with the one-pass
    /// analyzer's synthesized filter ANDed on when it found one.
    pub(super) filter: String,
    pub(super) one_pass: Option<BoundOnePassQuery>,
    pub(super) dense: DensePlan,
    pub(super) highlight: Option<crate::highlight::Plan>,
    pub(super) scorer: Option<crate::ltr::Scorer>,
    pub(super) boosts: BoostPlan<'a>,
    /// The projections fetched post-selection by id; empty when the
    /// route carries them natively.
    pub(super) projections: Vec<crate::pb::CompiledProjection>,
    pub(super) pool_aggregate: Option<crate::coordinator::CompiledAggregate>,
    pub(super) cursor: Option<Cursor>,
    pub(super) depths: Depths,
    /// Document mode, when the collapse asks for whole documents.
    pub(super) document: Option<super::document::DocumentPlan<'a>>,
}

impl Run<'_> {
    /// The text the lexical route searches: the one-pass residual when
    /// the analyzer moved part of the query into a filter, else the
    /// leaf's own text.
    pub(super) fn effective_text(&self, query: &LexicalQuery) -> String {
        self.one_pass
            .as_ref()
            .filter(|b| !b.synthesized_cel.is_empty() && !b.residual_text.trim().is_empty())
            .map_or_else(|| query.text.clone(), |b| b.residual_text.clone())
    }

    /// Whether the selection's one text is nothing but words that filters
    /// stand for, and the leaf asks for nothing else of a document: every
    /// document the filters keep is an answer then, whatever words it has.
    pub(super) fn filters_alone(&self, query: &LexicalQuery) -> bool {
        self.one_pass.as_ref().is_some_and(|b| b.filters_alone)
            && query.phrase.is_none()
            && query.prefixes.is_empty()
    }

    /// The terms of the effective text, for a coordinator that has no
    /// analysis backend to ask; empty when the route is to ask its backend,
    /// whose terms are the ones the index holds. In-process analysis stands
    /// in for a plain leaf only: no phrase, prefixes or synonym rules, the
    /// body analysis.
    pub(super) fn residual_terms(&self, query: &LexicalQuery) -> Result<Vec<String>, Status> {
        let plain = !LeafClause::needed(query)
            && (query.analysis.is_none()
                || query.analysis.as_ref() == Some(&crate::analyzer::body_spec()));
        match &self.one_pass {
            Some(bound) if plain && !self.base.coordinator.has_analysis_backend() => {
                bound.residual_terms()
            }
            _ => Ok(Vec::new()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page is searched again deeper a few times and no more, and each
    /// time from a rank past the last one: a run that would start where the
    /// last did, or one too many, is a fault of this code and ends the
    /// request.
    #[test]
    fn a_page_is_searched_deeper_a_few_times_and_each_time_deeper() {
        let mut deeper = Deeper::default();
        for run in 1..=DEEPER_RUNS {
            assert!(deeper.may_run_again());
            deeper = deeper.run_from(20 + run).unwrap();
            assert_eq!((deeper.boundary, deeper.runs), (Some(20 + run), run));
        }
        assert!(!deeper.may_run_again());
        let too_many = deeper.run_from(99).unwrap_err();
        assert_eq!(too_many.code(), tonic::Code::Internal);

        let once = Deeper::default().run_from(21).unwrap();
        for not_deeper in [21, 20] {
            let refused = once.run_from(not_deeper).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Internal);
        }
        once.run_from(22).unwrap();
    }
}
