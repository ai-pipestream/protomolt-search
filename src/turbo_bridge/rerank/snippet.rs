//! Wire snippet construction and the served order of reranked hits.

use crate::pb::{OffsetSpan, Snippet, SnippetCut};

/// Narrow a calibrated probability to its `f32` wire score, normalizing `-0.0` to `+0.0`.
pub(crate) fn wire_probability(prob: f64) -> f32 {
    (prob as f32) + 0.0
}

pub(super) fn sort_reranked_hits(hits: &mut [super::RerankedHit]) {
    hits.sort_by(|a, b| {
        wire_probability(b.calibrated_probability)
            .total_cmp(&wire_probability(a.calibrated_probability))
            .then_with(|| a.doc_id.cmp(&b.doc_id))
    });
}

/// Order reranked candidates by `(wire_probability desc, doc_id asc)` first,
/// then materialize snippets only for the post-sort `highlight_top_k` prefix.
pub(super) fn finish_reranked_hits(
    spec: &super::RerankSpec,
    shortlist: &[super::RerankCandidate],
    mut out: Vec<super::RerankedHit>,
    mut spans_by_input: Vec<Vec<(u32, u32)>>,
) -> Vec<super::RerankedHit> {
    sort_reranked_hits(&mut out);
    for (rank, hit) in out.iter_mut().enumerate() {
        hit.snippets.clear();
        if rank >= spec.highlight_top_k || spec.max_snippets_per_candidate == 0 {
            continue;
        }
        let (Some(cand), Some(spans)) = (
            shortlist.get(hit.input_index),
            spans_by_input.get_mut(hit.input_index).map(std::mem::take),
        ) else {
            continue;
        };
        let shift = if spec.compose_parent_lineage_offsets {
            cand.lineage_span_start
        } else {
            0
        };
        for (start, end) in spans {
            if hit.snippets.len() >= spec.max_snippets_per_candidate {
                break;
            }
            if let Some(snip) = build_wire_snippet(
                &spec.field,
                &cand.text,
                &cand.sentence_spans,
                start,
                end,
                shift,
            ) {
                hit.snippets.push(snip);
            }
        }
    }
    out
}

fn snap_char_bounds(text: &str, start: u32, end: u32) -> Option<(usize, usize)> {
    if text.is_empty() {
        return None;
    }
    let s = text.floor_char_boundary((start as usize).min(text.len()));
    let e = text.ceil_char_boundary((end as usize).min(text.len()));
    (s < e).then_some((s, e))
}

pub(super) fn build_wire_snippet(
    field: &str,
    text: &str,
    sentence_spans: &[(u32, u32)],
    raw_start: u32,
    raw_end: u32,
    lineage_shift: u32,
) -> Option<Snippet> {
    let (s, e) = snap_char_bounds(text, raw_start, raw_end)?;
    let slice = &text[s..e];
    let s_u32 = s as u32;
    let e_u32 = e as u32;
    let sentence_index = sentence_spans
        .iter()
        .position(|&(ss, se)| ss == s_u32 && se == e_u32)
        .map(|i| i as u32);
    let cut = if sentence_index.is_some() {
        SnippetCut::Sentence as i32
    } else {
        SnippetCut::Window as i32
    };
    let shifted_start = s_u32.saturating_add(lineage_shift);
    let shifted_end = e_u32.saturating_add(lineage_shift);
    Some(Snippet {
        field: field.to_string(),
        text: slice.to_string(),
        start: shifted_start,
        end: shifted_end,
        highlights: vec![OffsetSpan {
            start: shifted_start,
            end: shifted_end,
        }],
        cut,
        sentence_index,
    })
}
