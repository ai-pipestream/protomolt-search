//! Conservative decomposed floors across seeding and later vector batches,
//! and the certificate that ends each shard's dense scan.

use super::super::hybrid_context::{HybridInput, HybridQuery};
use super::*;
use crate::pb::StreamSearchBatch;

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

/// A two-shard fan-out whose shards the test plays: nothing is read from
/// it, and what the coordinator sends goes nowhere.
fn two_shard_fanout() -> StreamFanout {
    let (_replies, merged_rx) = mpsc::channel(1);
    StreamFanout {
        admission: None,
        receipt_by: tokio::time::Instant::now(),
        readers: tokio::task::JoinSet::new(),
        reader_aborts: vec![None, None],
        merged_rx,
        floor_txs: (0..2).map(|_| Some(mpsc::channel(8).0)).collect(),
        udp_lanes: vec![None, None],
        udp_socket: None,
        udp_key: None,
        udp_seq: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        scope: None,
        failovers: (0..2).map(|_| None).collect(),
        broke_after_scan: None,
        races: (0..2).map(|_| None).collect(),
        copies: vec![Default::default(); 2],
        held: crate::coordinator::ResultMemory::default().hold(),
    }
}

/// A whole scan's certificate: the terminal summary, or for a stream that
/// stays open for the identity exchange, its opening.
fn certificate(identities: bool) -> StreamSearchResponse {
    let scan = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        ..Default::default()
    };
    let payload = if identities {
        stream_search_response::Payload::IdentityReady(crate::pb::StreamIdentityReady {
            scan: Some(scan),
            range: None,
        })
    } else {
        stream_search_response::Payload::Summary(scan)
    };
    StreamSearchResponse {
        payload: Some(payload),
    }
}

fn one_row() -> StreamSearchResponse {
    let mut hits = 7u64.to_le_bytes().to_vec();
    hits.extend(0.5f32.to_le_bytes());
    let batch = StreamSearchBatch {
        hits,
        identities: Vec::new(),
    };
    StreamSearchResponse {
        payload: Some(stream_search_response::Payload::Batch(batch)),
    }
}

#[tokio::test]
async fn a_shard_that_breaks_its_dense_scan_after_certifying_it_is_refused() {
    let shards = vec!["http://shard-a".into(), "http://shard-b".into()];
    let coordinator = CoordinatorServiceImpl::new(shards);
    let filters = RequestFilters::default();
    let input = HybridInput::new("broken", "search", &[1.0], 2, None, &filters).unwrap();
    let legs = HybridLegs {
        leg_k: 4,
        vector_weight: 1.0,
        bm25_weight: 1.0,
        rrf_k: 60.0,
        fusion_mode: FusionMode::Decomposed,
        normalization: fusion::Normalization::MinMax,
        combination: fusion::Combination::Arithmetic,
        min_vector_score: 0.0,
    };
    let query = HybridQuery::new(input, legs, false).unwrap();
    let terms = vec!["search".into()];
    let global = CorpusStats {
        doc_count: 2,
        total_doc_length: 8,
        dfs: vec![1],
    };
    let lexical = super::super::lexical_leg::LexicalLeg::body(terms, 3, global);
    let claims = [StatsClaim::default(), StatsClaim::default()];
    let round = HybridRound::new(query, &lexical, &claims, 2).unwrap();
    // Rows after the certificate, and a second certificate: the shard
    // breaks the protocol of its stream, with or without an identity
    // exchange to follow.
    for identities in [false, true] {
        let breaks = [
            (one_row(), "sent rows after certifying its scan"),
            (certificate(identities), "certified its scan twice"),
        ];
        for (after, broken) in breaks {
            let mut run = DecomposedRun::new(&coordinator, round);
            let mut fanout = two_shard_fanout();
            let whole = certificate(identities);
            let accepted =
                run.accept_stream_message(&coordinator, &mut fanout, 0, whole, identities);
            assert!(
                accepted.expect("a whole scan"),
                "the certificate ends the scan"
            );
            let refused =
                run.accept_stream_message(&coordinator, &mut fanout, 0, after, identities);
            let error = refused.expect_err("shard 0 broke its stream");
            assert_eq!(error.code(), tonic::Code::Internal, "{error}");
            assert!(error.message().contains(broken), "{error}");
        }
    }
}
