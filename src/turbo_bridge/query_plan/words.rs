//! What is left of a query's text once predicates stand for parts of it.

use tonic::Status;
use turbo_analysis::Span;
use turbo_client::OnePassQueryPlan;

use crate::analyzer::{analyze_document_turbo, body_spec, SessionLayers};

/// The query without the `bound` spans, which predicates stand for.
/// Everything else stays as written: a word in neither the text nor a
/// predicate would vanish from the search. When the predicates leave stop
/// words at most, there is nothing else to search for, and the text is the
/// whole query.
pub(super) fn left_to_match(plan: &OnePassQueryPlan, bound: &[Span]) -> String {
    let left = without(&plan.query, bound);
    let every_filter_bound = bound.len() == plan.filters.len();
    if left.is_empty() || (every_filter_bound && plan.free_text.trim().is_empty()) {
        return plan.query.clone();
    }
    left
}

/// `query` without `spans`, which are in order and may overlap.
fn without(query: &str, spans: &[Span]) -> String {
    let mut left = Vec::with_capacity(spans.len() + 1);
    let mut from = 0;
    for span in spans {
        let (start, end) = (span.start as usize, span.end as usize);
        left.push(query[from..start.max(from)].trim());
        from = from.max(end);
    }
    left.push(query[from..].trim());
    left.retain(|part| !part.is_empty());
    left.join(" ")
}

/// The distinct terms of `text` as the body index holds them. The query
/// analyzer's own terms are not those: it splits "AT&T" and "C++" at the
/// punctuation the index keeps, and drops stop words the index has.
pub(super) fn body_terms(text: &str) -> Result<Vec<String>, Status> {
    let analyzed = analyze_document_turbo(text, Some(&body_spec()), SessionLayers::default())?;
    let terms = analyzed.into_body().terms.into_iter();
    Ok(terms.map(|(term, _, _)| term).collect())
}
