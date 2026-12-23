//! The deterministic calibrated lexical-semantic overlap backend.

use super::snippet::finish_reranked_hits;
use super::{RerankCandidate, RerankSpec, RerankedHit};

fn platt_sigmoid(logit: f64, slope: f64, intercept: f64) -> f64 {
    let z = (slope * logit + intercept).clamp(-60.0, 60.0);
    (1.0 / (1.0 + (-z).exp())).clamp(0.0, 1.0)
}

struct PrelimRerank {
    input_index: usize,
    raw_logit: f32,
    prob: f64,
    scored_sentences: Vec<(u32, u32, f64)>,
}

pub(super) fn rerank(
    spec: &RerankSpec,
    query_text: &str,
    shortlist: &[RerankCandidate],
    platt_slope: f64,
    platt_intercept: f64,
) -> Vec<RerankedHit> {
    let query_tokens: Vec<String> = query_text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_lowercase())
        .collect();

    let mut out = Vec::with_capacity(shortlist.len());
    let mut spans_by_input = Vec::with_capacity(shortlist.len());
    let want_spans = spec.highlight_top_k > 0 && spec.max_snippets_per_candidate > 0;
    for (idx, cand) in shortlist.iter().enumerate() {
        let mut entry = score_candidate(idx, cand, &query_tokens, platt_slope, platt_intercept);
        let spans = if want_spans {
            entry
                .scored_sentences
                .sort_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
            entry
                .scored_sentences
                .into_iter()
                .map(|(s, e, _)| (s, e))
                .collect()
        } else {
            Vec::new()
        };
        spans_by_input.push(spans);
        out.push(RerankedHit {
            input_index: entry.input_index,
            doc_id: cand.doc_id,
            raw_logit: entry.raw_logit,
            calibrated_probability: entry.prob,
            snippets: Vec::new(),
        });
    }
    finish_reranked_hits(spec, shortlist, out, spans_by_input)
}

/// One candidate's raw logit and calibrated probability from its best
/// sentence overlap and its Stage-1 prior.
fn score_candidate(
    idx: usize,
    cand: &RerankCandidate,
    query_tokens: &[String],
    platt_slope: f64,
    platt_intercept: f64,
) -> PrelimRerank {
    let sentences = if cand.sentence_spans.is_empty() {
        fallback_sentence_spans(&cand.text)
    } else {
        cand.sentence_spans.clone()
    };

    let mut scored_sentences: Vec<(u32, u32, f64)> = Vec::with_capacity(sentences.len());
    let mut best_sent_score = 0.0_f64;
    for &(s, e) in &sentences {
        let Some(slice) = cand.text.get(s as usize..e as usize) else {
            continue;
        };
        if slice.trim().is_empty() {
            continue;
        };
        let sent_score = sentence_semantic_overlap(query_tokens, slice);
        best_sent_score = best_sent_score.max(sent_score);
        scored_sentences.push((s, e, sent_score));
    }

    // Combine normalized Stage-1 prior signal with best sentence semantic overlap
    // so pure dense hits (zero lexical token overlap) still receive valid calibrated
    // probabilities and lead-sentence semantic highlights.
    let prior_tanh = cand.prior_score.clamp(-10.0, 10.0).tanh();
    let raw_logit = (2.5 * best_sent_score + 0.75 * prior_tanh - 0.5) as f32;
    let prob = platt_sigmoid(f64::from(raw_logit), platt_slope, platt_intercept);
    PrelimRerank {
        input_index: idx,
        raw_logit,
        prob,
        scored_sentences,
    }
}

fn sentence_semantic_overlap(query_tokens: &[String], sentence: &str) -> f64 {
    if sentence.is_empty() {
        return 0.0;
    }
    if query_tokens.is_empty() {
        return 0.25;
    }
    let sent_tokens: Vec<String> = sentence
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_lowercase())
        .collect();
    if sent_tokens.is_empty() {
        return 0.0;
    }
    let mut matched = 0usize;
    for qt in query_tokens {
        let prefix_len = qt.len().clamp(3, 5);
        let q_pref = &qt[..qt.floor_char_boundary(prefix_len.min(qt.len()))];
        if sent_tokens.iter().any(|st| {
            st == qt
                || (q_pref.len() >= 4 && st.starts_with(q_pref))
                || (st.len() >= 4 && qt.starts_with(st.as_str()))
        }) {
            matched += 1;
        }
    }
    matched as f64 / query_tokens.len() as f64
}

fn fallback_sentence_spans(text: &str) -> Vec<(u32, u32)> {
    let mut spans = Vec::new();
    let mut start = 0usize;
    for (idx, ch) in text.char_indices() {
        if matches!(ch, '.' | '!' | '?' | '\n') {
            let end = idx + ch.len_utf8();
            if text[start..end].trim().is_empty() {
                start = end;
                continue;
            }
            spans.push((start as u32, end as u32));
            start = end;
        }
    }
    if start < text.len() && !text[start..].trim().is_empty() {
        spans.push((start as u32, text.len() as u32));
    }
    if spans.is_empty() && !text.is_empty() {
        spans.push((0, text.len() as u32));
    }
    spans
}
