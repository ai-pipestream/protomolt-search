//! What is left of a query's text once predicates stand for parts of it.

use tonic::Status;
use turbo_analysis::Span;
use turbo_client::OnePassQueryPlan;

use super::BoundOnePassQuery;
use crate::analyzer::{analyze_document_turbo, body_spec, SessionLayers};

/// What is left to search once predicates stand for parts of the query.
pub(super) struct Left {
    pub(super) text: String,
    /// The predicates stand for the whole query, stop words aside.
    pub(super) nothing: bool,
}

/// The query without the `bound` spans, which predicates stand for.
/// Everything else stays as written: a word in neither the text nor a
/// predicate would vanish from the search. When the predicates leave stop
/// words at most, there is nothing else to search for, and the text is the
/// whole query: it ranks the documents that contain it, and leaves none of
/// the others out (see [`BoundOnePassQuery::filters_alone`]).
pub(super) fn left_to_match(plan: &OnePassQueryPlan, bound: &[Span]) -> Result<Left, Status> {
    let left = without(&plan.query, bound)?;
    let every_filter_bound = bound.len() == plan.filters.len();
    let nothing = left.is_empty() || (every_filter_bound && plan.free_text.trim().is_empty());
    Ok(Left {
        text: if nothing { plan.query.clone() } else { left },
        nothing: nothing && !bound.is_empty(),
    })
}

/// `query` without `spans`, which are in order and may overlap. The spans
/// are the analyzer's word, so one that names no part of `query` is an
/// error of this query and not a reason to stop.
fn without(query: &str, spans: &[Span]) -> Result<String, Status> {
    let mut left = Vec::with_capacity(spans.len() + 1);
    let mut from = 0;
    for span in spans {
        let (start, end) = (span.start as usize, span.end as usize);
        if query.get(start..end).is_none() {
            return Err(Status::internal(format!(
                "the query analyzer read a filter at bytes {start}..{end}, which is no part of \
                 the {}-byte query",
                query.len()
            )));
        }
        left.push(query[from..start.max(from)].trim());
        from = from.max(end);
    }
    left.push(query[from..].trim());
    left.retain(|part| !part.is_empty());
    Ok(left.join(" "))
}

impl BoundOnePassQuery {
    /// The distinct terms of `residual_text` under the in-process body
    /// analysis: those of an index whose documents were analyzed in process.
    /// The query analyzer's own terms are not those: it splits "AT&T" and
    /// "C++" at the punctuation the index keeps, and drops stop words the
    /// index has.
    pub fn residual_terms(&self) -> Result<Vec<String>, Status> {
        let layers = SessionLayers::default();
        let analyzed = analyze_document_turbo(&self.residual_text, Some(&body_spec()), layers)?;
        let terms = analyzed.into_body().terms.into_iter();
        Ok(terms.map(|(term, _, _)| term).collect())
    }
}
