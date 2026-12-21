use super::*;

#[tokio::test]
async fn calibrated_rerank_populates_snippets_on_dense_hits_and_composes_lineage_offsets() {
    let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 1.5,
        platt_intercept: 0.0,
    });
    spec.compose_parent_lineage_offsets = true;

    let candidates = vec![
        RerankCandidate {
            doc_id: 10,
            prior_score: 0.88,
            text: "General corporate boilerplate without the target concept.".into(),
            sentence_spans: vec![(0, 57)],
            lineage_span_start: 100,
        },
        RerankCandidate {
            doc_id: 20,
            prior_score: 0.72,
            text: "Background preamble. Sublinear HNSW vector quantization lowers latency.".into(),
            sentence_spans: vec![(0, 20), (21, 71)],
            lineage_span_start: 500,
        },
    ];

    let hits = rerank_and_highlight_shortlist(&spec, "vector quantization latency", &candidates, 0)
        .await
        .unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].doc_id, 20);
    assert!((0.0..=1.0).contains(&hits[0].calibrated_probability));
    assert!(hits[0].calibrated_probability > hits[1].calibrated_probability);
    assert!(!hits[0].snippets.is_empty());
    let top_snip = &hits[0].snippets[0];
    assert_eq!(
        top_snip.text,
        "Sublinear HNSW vector quantization lowers latency."
    );
    // Composed onto parent coordinates via lineage_span_start = 500:
    assert_eq!(top_snip.start, 521);
    assert_eq!(top_snip.end, 571);
    assert_eq!(top_snip.sentence_index, Some(1));
}

fn scored(input_index: usize) -> RerankedHit {
    RerankedHit {
        input_index,
        doc_id: input_index as u64,
        raw_logit: 0.0,
        calibrated_probability: 0.5,
        snippets: Vec::new(),
    }
}

#[test]
fn an_answer_that_does_not_score_each_candidate_once_is_refused() {
    let whole = every_candidate_scored(3, vec![scored(2), scored(0), scored(1)]).unwrap();
    assert_eq!(whole.len(), 3);
    for (answer, why) in [
        (vec![scored(0), scored(1)], "the reranker scored 2 of 3"),
        (vec![scored(0), scored(1), scored(1)], "input 1 twice"),
        (
            vec![scored(0), scored(1), scored(3)],
            "input 3 twice or out",
        ),
    ] {
        let error = every_candidate_scored(3, answer).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal, "{why}");
        assert!(error.message().contains(why), "{error}");
    }
}

#[test]
fn wire_probability_normalizes_negative_zero_and_breaks_sub_ulp_ties_by_doc_id() {
    assert_eq!(wire_probability(-0.0).to_bits(), 0.0_f32.to_bits());
    let mut spec = RerankSpec::new(RerankBackend::DeterministicCalibrated {
        platt_slope: 1.0,
        platt_intercept: 0.0,
    });
    spec.highlight_top_k = 1;
    let shortlist = vec![
        RerankCandidate {
            doc_id: 99,
            prior_score: 0.9,
            text: "Higher hidden f64 residue.".into(),
            sentence_spans: vec![(0, 26)],
            lineage_span_start: 0,
        },
        RerankCandidate {
            doc_id: 12,
            prior_score: 0.1,
            text: "Lower doc_id winning the f32 tie.".into(),
            sentence_spans: vec![(0, 33)],
            lineage_span_start: 0,
        },
    ];
    let base_prob = 0.75_f64;
    let sub_ulp_higher = base_prob + 1e-12;
    assert!(sub_ulp_higher > base_prob);
    assert_eq!(
        wire_probability(sub_ulp_higher),
        wire_probability(base_prob)
    );

    let raw = vec![
        RerankedHit {
            input_index: 0,
            doc_id: 99,
            raw_logit: 9.0,
            calibrated_probability: sub_ulp_higher,
            snippets: Vec::new(),
        },
        RerankedHit {
            input_index: 1,
            doc_id: 12,
            raw_logit: 1.0,
            calibrated_probability: base_prob,
            snippets: Vec::new(),
        },
    ];
    let finished =
        snippet::finish_reranked_hits(&spec, &shortlist, raw, vec![vec![(0, 26)], vec![(0, 33)]]);
    assert_eq!(finished[0].doc_id, 12);
    assert_eq!(finished[0].snippets.len(), 1);
    assert_eq!(
        finished[0].snippets[0].text,
        "Lower doc_id winning the f32 tie."
    );
    assert_eq!(finished[1].doc_id, 99);
    assert!(finished[1].snippets.is_empty());
}
