//! The configured Stage-2 reranker over a route's Stage-1 shortlist.

use std::collections::{HashMap, HashSet};

use tonic::Status;

use super::prepare::named_scorer;
use super::run::Base;
use super::selection::Shape;
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{QueryHit, QueryRequest, QuerySignal, QueryStage, RerankCandidatePayload};
use crate::turbo_bridge::rerank::{RerankCandidate, RerankSpec, RerankedHit};

/// Whether `shape` supplies non-empty query text to an active Stage-2
/// reranker (`shortlist_size > 0`).
pub(crate) fn runs_stage2_rerank(coordinator: &CoordinatorServiceImpl, shape: &Shape<'_>) -> bool {
    coordinator
        .rerank_spec()
        .is_some_and(|spec| spec.shortlist_size > 0)
        && match shape {
            Shape::Browse => false,
            Shape::Lexical { query, .. } => !query.text.trim().is_empty(),
            Shape::Dense { query, .. } => !query.query_text.trim().is_empty(),
            Shape::Composite { lexical, .. } => !lexical.text.trim().is_empty(),
        }
}

/// Inline candidate payloads and shard ownership for the Stage-1 hits
/// that fall within the configured reranker's shortlist window.
///
/// When no reranker is configured (or the shortlist is empty), `shortlist`
/// is `None` and every `note_*` call is a no-op that neither allocates
/// map storage nor clones [`RerankCandidatePayload`] values.
#[derive(Default)]
pub(super) struct RerankSources {
    shortlist: Option<HashSet<u64>>,
    inline: HashMap<u64, RerankCandidatePayload>,
    owners: HashMap<u64, usize>,
}

impl RerankSources {
    /// Disabled collector for routes without inline shard metadata or
    /// requests where no reranker is configured.
    pub(super) fn disabled() -> Self {
        Self::default()
    }

    /// Pre-sized collector scoped to the winning `spec.shortlist_size`
    /// prefix of `hits`, or disabled when `spec` is `None` or empty.
    pub(super) fn for_shortlist(spec: Option<&RerankSpec>, hits: &[QueryHit]) -> Self {
        let limit = spec.map_or(0, |s| hits.len().min(s.shortlist_size));
        if limit == 0 {
            return Self::disabled();
        }
        let mut shortlist = HashSet::with_capacity(limit);
        for hit in &hits[..limit] {
            shortlist.insert(hit.doc_id);
        }
        let cap = shortlist.len();
        Self {
            shortlist: Some(shortlist),
            inline: HashMap::with_capacity(cap),
            owners: HashMap::with_capacity(cap),
        }
    }

    /// Whether this collector accepts inline metadata for any document.
    pub(super) fn is_enabled(&self) -> bool {
        self.shortlist.is_some()
    }

    /// Whether every shortlisted document already has an inline payload.
    pub(super) fn has_all_inline(&self) -> bool {
        self.shortlist
            .as_ref()
            .is_some_and(|ids| self.inline.len() >= ids.len())
    }

    fn accepts(&self, doc_id: u64) -> bool {
        self.shortlist
            .as_ref()
            .is_some_and(|ids| ids.contains(&doc_id))
    }

    /// Keep the first inline payload seen for a shortlisted doc.
    pub(super) fn note_candidate(&mut self, doc_id: u64, payload: Option<&RerankCandidatePayload>) {
        if !self.accepts(doc_id) {
            return;
        }
        if let Some(payload) = payload {
            self.inline.entry(doc_id).or_insert_with(|| payload.clone());
        }
    }

    /// Keep the first owning shard seen for a shortlisted doc.
    pub(super) fn note_owner(&mut self, doc_id: u64, shard: usize) {
        if !self.accepts(doc_id) {
            return;
        }
        self.owners.entry(doc_id).or_insert(shard);
    }
}

/// Run the coordinator's reranker, when one is configured, over the
/// pool's shortlist against the request's own `query_text`. Returns
/// whether the reranker scored any row, which is what the `executed` echo
/// reports.
///
/// The shortlist is reordered only once the reranker has answered, so a
/// reranker that times out or cannot be reached leaves every Stage-1 score
/// and position as it was. The request then keeps that answer and reports
/// the stage, when it accepts a partial answer, and fails otherwise.
pub(super) async fn turbo_rerank(
    base: &Base<'_>,
    query_text: &str,
    sources: &RerankSources,
    stage2_highlight: Option<&crate::highlight::Plan>,
    hits: &mut Vec<QueryHit>,
) -> Result<bool, Status> {
    if query_text.trim().is_empty() {
        return Ok(false);
    }
    let Some(spec) = base
        .coordinator
        .rerank_spec()
        .filter(|spec| spec.shortlist_size > 0)
    else {
        return Ok(false);
    };
    match apply_turbo_rerank(base, spec, query_text, sources, stage2_highlight, hits).await {
        Ok(reranked) => Ok(reranked),
        Err(error) if base.coordinator.stage_fell_back(QueryStage::Rerank, &error) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Rerank the Stage-1 shortlist using inline candidate payloads when carried by shards,
/// computing Stage-2 snippets only when `stage2_highlight` requests them.
/// Returns whether any row was reranked.
async fn apply_turbo_rerank(
    base: &Base<'_>,
    spec: &RerankSpec,
    query_text: &str,
    sources: &RerankSources,
    stage2_highlight: Option<&crate::highlight::Plan>,
    hits: &mut Vec<QueryHit>,
) -> Result<bool, Status> {
    if hits.is_empty() || spec.shortlist_size == 0 {
        return Ok(false);
    }
    let deadline_us = base.coordinator.stage_deadline_us();
    crate::turbo_bridge::remaining_deadline_duration(deadline_us)?;
    let limit = hits.len().min(spec.shortlist_size);
    let shortlist_pairs: Vec<(u64, f64)> = hits[..limit]
        .iter()
        .map(|h| (h.doc_id, f64::from(h.score)))
        .collect();
    let shortlist = Shortlist {
        hits: &hits[..limit],
        pairs: &shortlist_pairs,
    };
    let fallback = fetch_missing(base, sources, shortlist, deadline_us).await?;
    let (positions, candidates) =
        shortlist_candidates(&shortlist_pairs, &sources.inline, &fallback);
    let effective_spec = effective_rerank_spec(spec, stage2_highlight, limit);
    let mut reranked = if candidates.is_empty() {
        Vec::new()
    } else {
        crate::turbo_bridge::rerank::rerank_and_highlight_shortlist(
            &effective_spec,
            query_text,
            &candidates,
            deadline_us,
        )
        .await?
    };
    if positions.len() < limit {
        base.coordinator
            .stage_missed_rows(QueryStage::Rerank, limit - positions.len());
    }
    // The reranker numbers its inputs; reorder numbers shortlist hits.
    for item in &mut reranked {
        item.input_index = positions
            .get(item.input_index)
            .copied()
            .unwrap_or(usize::MAX);
    }
    let any = !reranked.is_empty();
    if any && reranked.len() < hits.len() && post_rerank_consumes_pool(base.req) {
        return Err(Status::failed_precondition(
            "Stage-2 rerank could not score every pool candidate, which would mix \
             Stage-1 and Stage-2 score units in post-rerank scoring or collapse",
        ));
    }
    reorder(hits, limit, reranked, stage2_highlight);
    Ok(any)
}

fn post_rerank_consumes_pool(req: &QueryRequest) -> bool {
    !req.boosts.is_empty() || named_scorer(req).is_some() || req.collapse.is_some()
}

fn effective_rerank_spec(
    spec: &RerankSpec,
    stage2_highlight: Option<&crate::highlight::Plan>,
    limit: usize,
) -> RerankSpec {
    let mut effective = spec.clone();
    match stage2_highlight {
        Some(plan) => {
            effective.highlight_top_k = limit;
            effective.max_snippets_per_candidate = plan.max_snippets;
        }
        None => {
            effective.highlight_top_k = 0;
            effective.max_snippets_per_candidate = 0;
        }
    }
    effective
}

/// The shortlist as hits and as the id and Stage-1 score of each.
#[derive(Clone, Copy)]
struct Shortlist<'a> {
    hits: &'a [QueryHit],
    pairs: &'a [(u64, f64)],
}

/// Fetch the shortlist candidates no shard carried inline, routed to
/// the shard that owns each: the one the route reported, else the one
/// the hit's document key routes to.
async fn fetch_missing(
    base: &Base<'_>,
    sources: &RerankSources,
    shortlist: Shortlist<'_>,
    deadline_us: u64,
) -> Result<HashMap<u64, RerankCandidate>, Status> {
    let missing_pairs: Vec<(u64, f64)> = shortlist
        .pairs
        .iter()
        .copied()
        .filter(|(doc_id, _)| !sources.inline.contains_key(doc_id))
        .collect();
    if missing_pairs.is_empty() {
        return Ok(HashMap::new());
    }
    let resolved_owners = resolve_owners(base.coordinator, sources, shortlist.hits);
    let fetched = base
        .coordinator
        .fetch_rerank_candidates_routed(&missing_pairs, &resolved_owners, deadline_us)
        .await?;
    let mut by_doc = HashMap::with_capacity(fetched.len());
    for candidate in fetched {
        by_doc.insert(candidate.doc_id, candidate);
    }
    Ok(by_doc)
}

fn resolve_owners(
    coordinator: &CoordinatorServiceImpl,
    sources: &RerankSources,
    shortlist: &[QueryHit],
) -> HashMap<u64, usize> {
    let mut resolved_owners = HashMap::with_capacity(shortlist.len());
    resolved_owners.extend(sources.owners.iter().map(|(&doc, &shard)| (doc, shard)));
    for hit in shortlist {
        if sources.inline.contains_key(&hit.doc_id) || resolved_owners.contains_key(&hit.doc_id) {
            continue;
        }
        if let Some(identity) = hit.identity.as_ref() {
            if !identity.document_key.is_empty() {
                if let Ok((_, shard)) = coordinator.route_stable_key(&identity.document_key) {
                    resolved_owners.insert(hit.doc_id, shard);
                }
            }
        }
    }
    resolved_owners
}

/// The reranker's inputs in shortlist order, each with its shortlist
/// position: the inline payload, else the fetched candidate. A hit with
/// no stored text has neither and is left out, so it is never scored
/// against an empty passage and keeps its Stage-1 score behind the
/// reranked hits. Whether a hit has text depends only on what is stored,
/// so the same data always leaves out the same hits.
fn shortlist_candidates(
    shortlist_pairs: &[(u64, f64)],
    inline_candidates: &HashMap<u64, RerankCandidatePayload>,
    fallback: &HashMap<u64, RerankCandidate>,
) -> (Vec<usize>, Vec<RerankCandidate>) {
    let mut positions = Vec::with_capacity(shortlist_pairs.len());
    let mut candidates = Vec::with_capacity(shortlist_pairs.len());
    for (position, &(doc_id, prior_score)) in shortlist_pairs.iter().enumerate() {
        let inline = inline_candidates
            .get(&doc_id)
            .filter(|inline| !inline.text.is_empty());
        if let Some(inline) = inline {
            candidates.push(RerankCandidate {
                doc_id,
                prior_score,
                text: inline.text.clone(),
                sentence_spans: inline
                    .sentence_spans
                    .iter()
                    .map(|s| (s.start, s.end))
                    .collect(),
                lineage_span_start: inline.lineage.as_ref().map_or(0, |l| l.span_start),
            });
        } else if let Some(fetched) = fallback.get(&doc_id) {
            candidates.push(fetched.clone());
        } else {
            continue;
        }
        positions.push(position);
    }
    (positions, candidates)
}

/// Put the reranked shortlist first, in the reranker's order with its
/// score, Stage-2 explain node, requested Stage-2 snippets, and signal;
/// then any shortlist hit it did not return, such as one with no stored
/// text, in Stage-1 order with its Stage-1 score; then the hits past
/// the shortlist, untouched.
fn reorder(
    hits: &mut Vec<QueryHit>,
    limit: usize,
    reranked: Vec<RerankedHit>,
    stage2_highlight: Option<&crate::highlight::Plan>,
) {
    let mut reordered = Vec::with_capacity(hits.len());
    let mut old_shortlist: Vec<Option<QueryHit>> = hits.drain(..limit).map(Some).collect();
    for item in reranked {
        if let Some(mut hit) = old_shortlist
            .get_mut(item.input_index)
            .and_then(Option::take)
        {
            let score = crate::turbo_bridge::rerank::wire_probability(item.calibrated_probability);
            hit.score = score;
            if let Some(plan) = stage2_highlight {
                let mut snippets = item.snippets;
                for snip in &mut snippets {
                    apply_highlight_plan(snip, plan);
                }
                hit.snippets = snippets;
            }
            if let Some(stage1) = hit.explain.take() {
                hit.explain = Some(rerank_explain_node(score, item.raw_logit, stage1));
            }
            hit.signals.push(QuerySignal {
                id: "turbo_rerank".to_string(),
                score,
            });
            reordered.push(hit);
        }
    }
    for leftover in old_shortlist.into_iter().flatten() {
        reordered.push(leftover);
    }
    reordered.append(hits);
    *hits = reordered;
}

fn rerank_explain_node(
    score: f32,
    raw_logit: f32,
    stage1: crate::pb::Explanation,
) -> crate::pb::Explanation {
    crate::explain::node(
        f64::from(score),
        format!(
            "Stage-2 turbo_rerank: calibrated probability from raw_logit {raw_logit} \
             (Stage-1 selection score {} kept as shortlist provenance)",
            stage1.value
        ),
        vec![stage1],
    )
}

fn apply_highlight_plan(snip: &mut crate::pb::Snippet, plan: &crate::highlight::Plan) {
    if plan.mode == crate::highlight::Mode::Window {
        snip.cut = crate::pb::SnippetCut::Window as i32;
        snip.sentence_index = None;
    }
    let max_bytes = plan.max_chars as usize;
    if snip.text.len() <= max_bytes {
        return;
    }
    let (window_start, window_end) = match snip.text.find(|c: char| !c.is_whitespace()) {
        Some(lead) => {
            let rest = &snip.text[lead..];
            if rest.len() <= max_bytes {
                (lead, snip.text.len())
            } else {
                (lead, lead + trim_window_end(rest, max_bytes))
            }
        }
        None => (0, snip.text.floor_char_boundary(max_bytes)),
    };
    let orig_start = snip.start;
    snip.text.drain(window_end..);
    snip.text.drain(..window_start);
    snip.start = orig_start.saturating_add(window_start as u32);
    snip.end = orig_start.saturating_add(window_end as u32);
    snip.highlights.retain_mut(|span| {
        span.start = span.start.max(snip.start);
        span.end = span.end.min(snip.end);
        span.start < span.end
    });
    snip.cut = if snip.sentence_index.is_some() {
        crate::pb::SnippetCut::TruncatedSentence as i32
    } else {
        crate::pb::SnippetCut::Window as i32
    };
}

fn trim_window_end(rest: &str, max_bytes: usize) -> usize {
    let bound = rest.floor_char_boundary(max_bytes);
    let at_token_end = rest[bound..].chars().next().is_none_or(char::is_whitespace);
    if at_token_end {
        let trimmed = rest[..bound].trim_end().len();
        if trimmed > 0 {
            return trimmed;
        }
    }
    rest[..bound]
        .rfind(char::is_whitespace)
        .map(|ws| rest[..ws].trim_end().len())
        .filter(|&len| len > 0)
        .unwrap_or(bound)
}

#[cfg(test)]
#[path = "rerank_tests.rs"]
mod tests;
