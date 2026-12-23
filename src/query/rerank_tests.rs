use super::*;
use crate::highlight::Plan as HighlightPlan;
use crate::pb::{HighlightMode, HighlightSpec, OffsetSpan, Snippet, SnippetCut};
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

#[test]
fn reorder_wraps_stage1_explain_preserves_lexical_snippets_and_bounds_stage2_snippets() {
    let lexical_snip = Snippet {
        field: "body".into(),
        text: "exact bm25 occurrence".into(),
        start: 10,
        end: 31,
        highlights: vec![OffsetSpan { start: 16, end: 20 }],
        cut: SnippetCut::Sentence as i32,
        sentence_index: Some(0),
    };
    let mut lex_hits = vec![QueryHit {
        doc_id: 7,
        score: 4.5,
        snippets: vec![lexical_snip.clone()],
        explain: Some(crate::explain::leaf(4.5, "bm25 leaf")),
        ..Default::default()
    }];
    reorder(
        &mut lex_hits,
        1,
        vec![RerankedHit {
            input_index: 0,
            doc_id: 7,
            raw_logit: 1.25,
            calibrated_probability: -0.0,
            snippets: Vec::new(),
        }],
        None,
    );
    assert_eq!(lex_hits[0].score.to_bits(), 0.0_f32.to_bits());
    assert_eq!(lex_hits[0].snippets, vec![lexical_snip]);
    let tree = lex_hits[0].explain.as_ref().expect("stage2 explain");
    assert_eq!(tree.value, f64::from(lex_hits[0].score));
    assert!(tree.description.contains("turbo_rerank"));
    assert!(tree.description.contains("1.25"));
    assert_eq!(tree.details[0].value, 4.5);

    let plan = HighlightPlan::from_spec(&HighlightSpec {
        max_snippets: 1,
        max_chars: 28,
        mode: HighlightMode::Sentence as i32,
        ..Default::default()
    })
    .unwrap();
    let mut dense_hits = vec![QueryHit {
        doc_id: 9,
        score: 0.4,
        ..Default::default()
    }];
    reorder(
        &mut dense_hits,
        1,
        vec![RerankedHit {
            input_index: 0,
            doc_id: 9,
            raw_logit: 2.0,
            calibrated_probability: 0.88,
            snippets: vec![Snippet {
                field: "body".into(),
                text: "The appellate court affirmed constitutional jurisdiction.".into(),
                start: 100,
                end: 157,
                highlights: vec![OffsetSpan {
                    start: 100,
                    end: 157,
                }],
                cut: SnippetCut::Sentence as i32,
                sentence_index: Some(1),
            }],
        }],
        Some(&plan),
    );
    let snip = &dense_hits[0].snippets[0];
    assert_eq!(snip.text, "The appellate court affirmed");
    assert_eq!((snip.start, snip.end), (100, 128));
    assert_eq!(snip.cut, SnippetCut::TruncatedSentence as i32);
    assert_eq!(snip.sentence_index, Some(1));
}

#[test]
fn apply_highlight_plan_bounds_leading_whitespace_unicode_and_blank_snippets() {
    let plan = HighlightPlan::from_spec(&HighlightSpec {
        max_snippets: 1,
        max_chars: 28,
        mode: HighlightMode::Sentence as i32,
        ..Default::default()
    })
    .unwrap();

    let pad = " ".repeat(48);
    let body = "The appellate court affirmed constitutional jurisdiction.";
    let source = format!("{pad}{body}");
    let mut indented = Snippet {
        field: "body".into(),
        text: source.clone(),
        start: 200,
        end: 200 + source.len() as u32,
        highlights: vec![OffsetSpan {
            start: 200,
            end: 200 + source.len() as u32,
        }],
        cut: SnippetCut::Sentence as i32,
        sentence_index: Some(0),
    };
    apply_highlight_plan(&mut indented, &plan);
    assert_eq!(indented.text, "The appellate court affirmed");
    assert!(indented.text.len() <= 28);
    assert_eq!((indented.start, indented.end), (248, 276));
    assert_eq!(&source[48..76], indented.text.as_str());
    assert_eq!(
        indented.highlights,
        vec![OffsetSpan {
            start: 248,
            end: 276
        }]
    );
    assert_eq!(indented.cut, SnippetCut::TruncatedSentence as i32);

    let unicode_token = format!("   {}", "é".repeat(40));
    let mut unbroken = Snippet {
        field: "body".into(),
        text: unicode_token.clone(),
        start: 10,
        end: 10 + unicode_token.len() as u32,
        highlights: vec![OffsetSpan {
            start: 10,
            end: 10 + unicode_token.len() as u32,
        }],
        cut: SnippetCut::Window as i32,
        sentence_index: None,
    };
    apply_highlight_plan(&mut unbroken, &plan);
    assert!(unbroken.text.len() <= 28);
    assert_eq!(unbroken.text, "é".repeat(14));
    assert_eq!((unbroken.start, unbroken.end), (13, 41));

    let blank_source = " \t\n ".repeat(300);
    let mut blank = Snippet {
        field: "body".into(),
        text: blank_source,
        start: 0,
        end: 1200,
        highlights: Vec::new(),
        cut: SnippetCut::Sentence as i32,
        sentence_index: Some(2),
    };
    apply_highlight_plan(&mut blank, &plan);
    assert_eq!(blank.text.len(), 28);
    assert_eq!((blank.start, blank.end), (0, 28));
}

#[cfg(feature = "net")]
#[tokio::test]
async fn mock_analysis_clears_highlights_past_highlight_top_k() {
    use crate::harness::mock_analysis::MockAnalysis;
    use tonic::Request;
    use turbo_client::proto::result::{
        analysis_service_server::AnalysisService, RerankAndHighlightRequest,
        RerankCandidateInputProto, RerankHighlightMode,
    };

    let text = "Maritime appellate jurisdiction.";
    let cand = |id: &str| RerankCandidateInputProto {
        doc_id: id.into(),
        text: text.into(),
        ..Default::default()
    };
    let req = RerankAndHighlightRequest {
        query: "maritime appellate".into(),
        rerank_model: "mock".into(),
        candidates: vec![cand("20"), cand("10")],
        highlight_mode: RerankHighlightMode::Auto as i32,
        highlight_top_k: 1,
        max_snippets_per_candidate: 1,
        ..Default::default()
    };
    let resp = AnalysisService::rerank_and_highlight(&MockAnalysis::default(), Request::new(req))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.results[0].doc_id, "20");
    assert_eq!(resp.results[0].highlights.len(), 1);
    assert!(resp.results[1].highlights.is_empty());
}
