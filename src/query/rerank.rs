//! The configured Stage-2 reranker over a route's Stage-1 shortlist.

use std::collections::{HashMap, HashSet};

use tonic::Status;

use super::run::Base;
use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{QueryHit, QuerySignal, QueryStage, RerankCandidatePayload};
use crate::turbo_bridge::rerank::{RerankCandidate, RerankSpec, RerankedHit};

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
    hits: &mut Vec<QueryHit>,
) -> Result<bool, Status> {
    let Some(spec) = base.coordinator.rerank_spec() else {
        return Ok(false);
    };
    match apply_turbo_rerank(base, spec, query_text, sources, hits).await {
        Ok(reranked) => Ok(reranked),
        Err(error) if base.coordinator.stage_fell_back(QueryStage::Rerank, &error) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Rerank and highlight the Stage-1 shortlist using inline candidate payloads when carried by shards.
/// Returns whether any row was reranked.
async fn apply_turbo_rerank(
    base: &Base<'_>,
    spec: &RerankSpec,
    query_text: &str,
    sources: &RerankSources,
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
    let mut reranked = if candidates.is_empty() {
        Vec::new()
    } else {
        crate::turbo_bridge::rerank::rerank_and_highlight_shortlist(
            spec,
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
    reorder(hits, limit, reranked);
    Ok(any)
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
/// score, snippets and signal; then any shortlist hit it did not return,
/// such as one with no stored text, in Stage-1 order with its Stage-1
/// score; then the hits past the shortlist, untouched.
fn reorder(hits: &mut Vec<QueryHit>, limit: usize, reranked: Vec<RerankedHit>) {
    let mut reordered = Vec::with_capacity(hits.len());
    let mut old_shortlist: Vec<Option<QueryHit>> = hits.drain(..limit).map(Some).collect();
    for item in reranked {
        if let Some(mut hit) = old_shortlist
            .get_mut(item.input_index)
            .and_then(Option::take)
        {
            hit.score = item.calibrated_probability as f32;
            hit.snippets = item.snippets;
            hit.signals.push(QuerySignal {
                id: "turbo_rerank".to_string(),
                score: hit.score,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::turbo_bridge::rerank::RerankBackend;

    fn sample_hits(count: u64) -> Vec<QueryHit> {
        (0..count)
            .map(|doc_id| QueryHit {
                doc_id,
                score: (count - doc_id) as f32,
                ..Default::default()
            })
            .collect()
    }

    fn payload(doc_id: u64) -> RerankCandidatePayload {
        RerankCandidatePayload {
            text: format!("passage-{doc_id}"),
            ..Default::default()
        }
    }

    #[test]
    fn disabled_sources_skip_map_allocation_and_payload_clones() {
        let hits = sample_hits(64);
        let mut sources = RerankSources::for_shortlist(None, &hits);
        assert!(!sources.is_enabled());
        assert_eq!(sources.inline.capacity(), 0);
        assert_eq!(sources.owners.capacity(), 0);
        for doc_id in 0..64 {
            let p = payload(doc_id);
            sources.note_owner(doc_id, 1);
            sources.note_candidate(doc_id, Some(&p));
        }
        assert!(sources.inline.is_empty());
        assert!(sources.owners.is_empty());
        assert_eq!(sources.inline.capacity(), 0);
        assert_eq!(sources.owners.capacity(), 0);
    }

    #[test]
    fn shortlist_sources_retain_only_shortlist_ids_with_presized_maps() {
        let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
            platt_slope: 1.5,
            platt_intercept: 0.0,
        });
        spec.shortlist_size = 4;
        let hits = sample_hits(32);
        let mut sources = RerankSources::for_shortlist(Some(&spec), &hits);
        assert!(sources.is_enabled());
        assert!(sources.inline.capacity() >= 4);
        assert!(sources.owners.capacity() >= 4);
        let inline_cap = sources.inline.capacity();
        let owners_cap = sources.owners.capacity();
        for doc_id in 0..32 {
            let p = payload(doc_id);
            sources.note_owner(doc_id, (doc_id % 3) as usize);
            sources.note_candidate(doc_id, Some(&p));
        }
        assert_eq!(sources.inline.len(), 4);
        assert_eq!(sources.owners.len(), 4);
        assert_eq!(sources.inline.capacity(), inline_cap);
        assert_eq!(sources.owners.capacity(), owners_cap);
        assert!(sources.has_all_inline());
        for doc_id in 0..4 {
            assert_eq!(sources.inline[&doc_id].text, format!("passage-{doc_id}"));
        }
        for doc_id in 4..32 {
            assert!(!sources.inline.contains_key(&doc_id));
            assert!(!sources.owners.contains_key(&doc_id));
        }
    }

    #[test]
    fn a_shortlisted_id_without_a_passage_is_left_out_of_the_reranker() {
        let inline = HashMap::from([(1, payload(1)), (2, RerankCandidatePayload::default())]);
        let fetched = RerankCandidate {
            doc_id: 3,
            prior_score: 2.0,
            text: "passage-3".into(),
            sentence_spans: Vec::new(),
            lineage_span_start: 0,
        };
        let fallback = HashMap::from([(3, fetched)]);
        let shortlist = [(3, 2.0), (2, 1.5), (1, 1.0), (4, 0.5)];
        let (positions, built) = shortlist_candidates(&shortlist, &inline, &fallback);
        assert_eq!(positions, [0, 2]);
        let texts: Vec<_> = built
            .iter()
            .map(|c| (c.doc_id, c.prior_score, &c.text[..]))
            .collect();
        assert_eq!(texts, [(3, 2.0, "passage-3"), (1, 1.0, "passage-1")]);
    }
}
