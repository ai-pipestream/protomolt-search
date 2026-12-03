//! Conservative decomposed floors across seeding and later vector batches,
//! and the end of a shard's part of the scan at its certificate.

use super::*;

fn bounds() -> LowerBounds {
    LowerBounds {
        k: 2,
        vector_weight: 1.0,
        bm25_weight: 1.0,
        weighted_bm25_max: 10.0,
        minimum_vector: None,
        heap: std::collections::BinaryHeap::new(),
        lower: None,
        last_floor: f32::NEG_INFINITY,
    }
}

#[test]
fn decomposed_seed_and_later_bounds_preserve_boundary_candidates() {
    let mut bounds = bounds();
    bounds.push(-1.0, 10.0);
    bounds.push(2.0, 3.0);
    let first = bounds.initial_floor().unwrap();
    assert!(first < -5.0);
    bounds.push(3.0, 7.0);
    let second = bounds.raised_floor().unwrap();
    assert!(second > first && second < -1.0);
    // A candidate reaching the exact kth fused score must survive its vector floor.
    for lexical in [0.0f32, 1.0, 5.0, 10.0] {
        let vector = 9.0 - lexical;
        assert!(vector >= second);
        assert_eq!(bounds.fused(vector, lexical), 9.0);
    }
    bounds.push(-100.0, 0.0);
    assert!(bounds.raised_floor().is_none());
    assert_eq!(bounds.last_floor, second);
}

#[test]
fn vector_result_floor_excludes_seeds_without_becoming_a_fused_lower_bound() {
    let mut bounds = bounds();
    bounds.minimum_vector = Some(4.0);
    bounds.push(3.0, 10.0);
    assert!(bounds.heap.is_empty());
    assert_eq!(bounds.initial_floor(), Some(4.0));
    bounds.push(5.0, 0.0);
    assert!(bounds.raised_floor().is_none());
    bounds.push(6.0, 0.0);
    assert!(bounds.raised_floor().is_none());
    assert_eq!(bounds.lower, Some(5.0));
    assert_eq!(bounds.last_floor, 4.0);
}

/// A two-shard decomposed run over no placement, so no shard is masked.
fn certificate_run<'a>(
    coordinator: &CoordinatorServiceImpl,
    filters: &'a RequestFilters,
    terms: &'a [String],
    global: &'a CorpusStats,
    claims: &'a [StatsClaim],
) -> DecomposedRun<'a> {
    use super::super::hybrid_context::{HybridInput, HybridQuery};
    let input = HybridInput::new("certificate", "search", &[1.0], 2, None, filters).unwrap();
    let legs = HybridLegs {
        leg_k: 4,
        vector_weight: 1.0,
        bm25_weight: 1.0,
        rrf_k: 60.0,
        fusion_mode: FusionMode::GlobalRank,
        normalization: fusion::Normalization::MinMax,
        combination: fusion::Combination::Arithmetic,
        min_vector_score: 0.0,
    };
    let query = HybridQuery::new(input, legs, false).unwrap();
    let round = HybridRound::new(query, terms, 3, global, claims, 1).unwrap();
    DecomposedRun::new(coordinator, round)
}

#[test]
fn a_shard_is_refused_after_its_scan_certificate() {
    let coordinator = CoordinatorServiceImpl::new(vec!["unused".into(); 2]);
    let filters = RequestFilters::default();
    let terms = vec!["search".to_string()];
    let global = CorpusStats {
        doc_count: 2,
        total_doc_length: 8,
        dfs: vec![1],
    };
    let claims = [StatsClaim::default()];
    let (_tx, merged_rx) = mpsc::channel(1);
    let mut fanout = StreamFanout {
        scoped: false,
        readers: tokio::task::JoinSet::new(),
        merged_rx,
        floor_txs: vec![None, None],
        udp_lanes: vec![None, None],
        udp_socket: None,
        udp_key: None,
        udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
    };
    let scan = StreamSearchSummary {
        completed: true,
        ..Default::default()
    };
    let batch = stream_search_response::Payload::Batch(crate::pb::StreamSearchBatch {
        hits: 5_u64
            .to_le_bytes()
            .into_iter()
            .chain(0.5_f32.to_le_bytes())
            .collect(),
    });
    let certificates = [
        (
            false,
            stream_search_response::Payload::Summary(scan.clone()),
        ),
        (
            true,
            stream_search_response::Payload::IdentityReady(crate::pb::StreamIdentityReady {
                scan: Some(scan),
                ..Default::default()
            }),
        ),
    ];
    for (identities, certificate) in certificates {
        for (extra, refusal) in [
            (
                certificate.clone(),
                "shard 1 sent a second scan certificate",
            ),
            (
                batch.clone(),
                "shard 1 sent a candidate batch after its scan certificate",
            ),
        ] {
            let mut run = certificate_run(&coordinator, &filters, &terms, &global, &claims);
            let mut accept = |payload| {
                let message = StreamSearchResponse {
                    payload: Some(payload),
                };
                run.accept_stream_message(&coordinator, &mut fanout, 1, message, identities)
            };
            assert!(accept(certificate.clone()).unwrap());
            let status = accept(extra).expect_err("the shard already certified its scan");
            assert_eq!(status.code(), tonic::Code::Internal);
            assert_eq!(status.message(), refusal);
        }
    }
}
