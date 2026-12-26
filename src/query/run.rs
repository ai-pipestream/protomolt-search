//! One prepared request: everything validation fixed before a shard is
//! asked, handed to the route that serves the selection's shape.

use std::time::Instant;

use tonic::Status;

use super::boosts::BoostPlan;
use super::cursor::Cursor;
use super::prepare_dense::DensePlan;
use super::selection::Plan;
use crate::coordinator::CoordinatorServiceImpl;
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
}

/// The depths a route runs at.
pub(super) struct Depths {
    /// The candidate-set depth the final page is drawn from.
    pub(super) selection_k: u32,
    /// How deep the underlying route is asked to answer.
    pub(super) fetch_k: u32,
    /// Whether a collapse that finds too few groups may re-run deeper.
    pub(super) collapse_may_deepen: bool,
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
    /// in for a plain leaf only: no phrase, no prefixes, the body analysis.
    pub(super) fn residual_terms(&self, query: &LexicalQuery) -> Result<Vec<String>, Status> {
        let plain = query.phrase.is_none()
            && query.prefixes.is_empty()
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
