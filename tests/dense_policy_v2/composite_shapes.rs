//! Composite (`Decomposed` vs `Rrf`/`ScoreBlend`/`Cascade`) and `HybridSearch`
//! route-shape classification across unary and streaming coordinators.

use super::*;
use common::fit_calibration;
use pipestream_search::harness::{fake_ann, seeded_index};
use pipestream_search::pb::{
    selection_score_strategy as strat, BlendScore, CascadeScore, CompositeSearchStrategy,
    DecomposedScore, DenseUnaryReason, FusionMode, HybridLegOptions, HybridSearchRequest,
    LexicalQuery, RrfScore, SelectionOperator, SelectionScoreStrategy,
};

pub(super) fn composite_request(
    vector: &[f32],
    k: u32,
    mode: DenseExecutionMode,
    strategy: strat::Strategy,
) -> QueryRequest {
    let operator = if matches!(strategy, strat::Strategy::Cascade(_)) {
        SelectionOperator::Unspecified
    } else {
        SelectionOperator::Or
    };
    let dense = SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "dense".into(),
            query: Some(search_query::Query::Dense(DenseQuery {
                field: "vector".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: vector.to_vec(),
                execution_mode: mode as i32,
                ..Default::default()
            })),
        })),
    };
    let lexical = SelectionQuery {
        node: Some(selection_query::Node::Search(SearchQuery {
            id: "lexical".into(),
            query: Some(search_query::Query::Lexical(LexicalQuery {
                text: "appellate review".into(),
                analysis: Some(body_spec()),
                ..Default::default()
            })),
        })),
    };
    QueryRequest {
        k,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                operator: operator as i32,
                clauses: vec![dense, lexical],
                scoring: Some(SelectionScoreStrategy {
                    strategy: Some(strategy),
                }),
            })),
        }),
        ..Default::default()
    }
}

fn unary_staged_policy(live: &LiveIdentity, k: u32, depth: u32) -> DenseExecutionPolicy {
    let host = local_host_profile();
    let hosts = vec![host.clone(), host];
    DenseExecutionPolicy::from_document(DenseExecutionPolicyDocument {
        format_version: pipestream_search::dense_policy::FORMAT_VERSION,
        policy_id: "composite-staged-v2".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        provider_backend: live.provider_backend.clone(),
        scoring_fingerprint: live.scoring_fingerprint.clone(),
        corpus_generation: live.corpus_generation,
        corpus_rows: live.corpus_rows,
        deleted_docs: live.deleted_docs,
        corpus_fingerprint: live.corpus_fingerprint.clone(),
        dimensions: live.dimensions,
        measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
        target_recall_ppm: 950_000,
        hardware_fingerprint: fleet_fingerprint(&hosts),
        node_count: 2,
        hosts,
        points: vec![DensePolicyPoint {
            k,
            filter_selectivity_ppm_min: 1_000_000,
            filter_selectivity_ppm_max: 1_000_000,
            candidates: depth,
            measured_recall_ppm: 992_000,
            mode: DenseExecutionMode::Balanced as i32,
            technique: DenseTechnique::BitplaneStaged as i32,
            selection_precision: DenseScorePrecision::Quantized as i32,
            output_precision: DenseScorePrecision::Quantized as i32,
            filter_strategy: DenseFilterStrategy::Default as i32,
            shape: DenseExecutionShape::Unary as i32,
            approximate_p50_us: 10,
            approximate_p99_us: 20,
            exhaustive_p50_us: 100,
            exhaustive_p99_us: 200,
            approximate_qps: 1000.0,
            exhaustive_qps: 100.0,
            ..Default::default()
        }],
        max_speed_ratio_ppm: pipestream_search::dense_policy::MAX_SPEED_RATIO_PPM,
        min_measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
    })
    .unwrap()
}

pub(super) fn streaming_walk_policy(
    live: &LiveIdentity,
    k: u32,
    depth: u32,
) -> DenseExecutionPolicy {
    let host = local_host_profile();
    let hosts = vec![host.clone(), host];
    DenseExecutionPolicy::from_document(DenseExecutionPolicyDocument {
        format_version: pipestream_search::dense_policy::FORMAT_VERSION,
        policy_id: "hnsw-stream-walk-v2".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        provider_backend: live.provider_backend.clone(),
        scoring_fingerprint: live.scoring_fingerprint.clone(),
        corpus_generation: live.corpus_generation,
        corpus_rows: live.corpus_rows,
        deleted_docs: live.deleted_docs,
        corpus_fingerprint: live.corpus_fingerprint.clone(),
        dimensions: live.dimensions,
        measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
        target_recall_ppm: 950_000,
        hardware_fingerprint: fleet_fingerprint(&hosts),
        node_count: 2,
        hosts,
        points: vec![DensePolicyPoint {
            k,
            filter_selectivity_ppm_min: 1_000_000,
            filter_selectivity_ppm_max: 1_000_000,
            candidates: depth,
            measured_recall_ppm: 990_000,
            mode: DenseExecutionMode::Balanced as i32,
            technique: DenseTechnique::HnswWalk as i32,
            selection_precision: DenseScorePrecision::Fp32 as i32,
            output_precision: DenseScorePrecision::Fp32 as i32,
            filter_strategy: DenseFilterStrategy::Speed as i32,
            shape: DenseExecutionShape::Streaming as i32,
            approximate_p50_us: 10,
            approximate_p99_us: 20,
            exhaustive_p50_us: 100,
            exhaustive_p99_us: 200,
            approximate_qps: 1000.0,
            exhaustive_qps: 100.0,
            ..Default::default()
        }],
        max_speed_ratio_ppm: pipestream_search::dense_policy::MAX_SPEED_RATIO_PPM,
        min_measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
    })
    .unwrap()
}

async fn start_staged_composite_fleet() -> ShardFleet {
    const PER_SHARD: usize = 64;
    let corpus = unit_vectors(2 * PER_SHARD, DIM, 0x4A5E_8001);
    let (shift, scale) = fit_calibration(DIM, 4, &corpus);
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for shard in 0..2 {
        let index = fake_ann::fake_staged_index(seeded_index(DIM, 4, &shift, &scale));
        let cfg = NodeConfig {
            slot_offset: (shard * PER_SHARD) as u64,
            analysis_addr: Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            ..pipestream_search::harness::stated_embedding(
                pipestream_search::harness::TEST_MODEL,
                DIM,
            )
        };
        let (addr, handle) = start_node(index, cfg).await;
        let slice = &corpus[shard * PER_SHARD * DIM..(shard + 1) * PER_SHARD * DIM];
        populate_hnsw_shard(&addr, shard * PER_SHARD, slice).await;
        addrs.push(addr);
        handles.push(handle);
    }
    let coordinator = CoordinatorServiceImpl::new(addrs.clone())
        .with_bm25(
            Some(NATIVE_ANALYSIS_BACKEND.to_string()),
            Default::default(),
        )
        .with_topology_generation(GENERATION);
    ShardFleet {
        coordinator,
        addrs,
        handles,
        _dirs: Vec::new(),
    }
}

async fn assert_unary_composite_uses_staged(
    coordinator: &CoordinatorServiceImpl,
    qvec: &[f32],
    strategy: strat::Strategy,
) {
    let bal = run_query(
        coordinator,
        composite_request(qvec, 5, DenseExecutionMode::Balanced, strategy.clone()),
    )
    .await;
    assert!(!bal.hits.is_empty());
    let bal_out = bal.dense_execution.unwrap();
    assert_eq!(bal_out.resolved_mode, DenseExecutionMode::Balanced as i32);
    assert_eq!(
        bal_out.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );

    let auto = run_query(
        coordinator,
        composite_request(qvec, 5, DenseExecutionMode::Auto, strategy),
    )
    .await;
    assert!(!auto.hits.is_empty());
    let auto_out = auto.dense_execution.unwrap();
    assert_eq!(auto_out.resolved_mode, DenseExecutionMode::Balanced as i32);
    assert!(auto_out.policy_qualified);
    assert_eq!(auto_out.candidate_depth, 20);
    assert_eq!(
        auto_out.techniques[0].technique,
        DenseTechnique::BitplaneStaged as i32
    );
}

async fn assert_decomposed_avoids_staged(coordinator: &CoordinatorServiceImpl, qvec: &[f32]) {
    for mode in [DenseExecutionMode::Balanced, DenseExecutionMode::Auto] {
        let resp = run_query(
            coordinator,
            composite_request(
                qvec,
                5,
                mode,
                strat::Strategy::Decomposed(DecomposedScore::default()),
            ),
        )
        .await;
        assert!(!resp.hits.is_empty());
        let out = resp.dense_execution.unwrap();
        assert_eq!(out.resolved_mode, DenseExecutionMode::Exhaustive as i32);
        assert!(!out.policy_qualified);
        assert_eq!(
            out.techniques[0].technique,
            DenseTechnique::QuantizedScan as i32
        );
    }
}

async fn assert_hybrid_raw_shape_controls(coordinator: &CoordinatorServiceImpl, qvec: &[f32]) {
    let hybrid = |mode: FusionMode, staged: bool| HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "appellate review".into(),
        vector: qvec.to_vec(),
        k: 5,
        analysis: Some(body_spec()),
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            ..Default::default()
        }),
        staged_selection: staged,
        ..Default::default()
    };
    let dec_err = coordinator
        .hybrid_search(Request::new(hybrid(FusionMode::Decomposed, true)))
        .await
        .unwrap_err();
    assert_eq!(dec_err.code(), tonic::Code::FailedPrecondition);

    let rrf_ok = coordinator
        .hybrid_search(Request::new(hybrid(FusionMode::GlobalRank, true)))
        .await
        .unwrap()
        .into_inner();
    assert!(!rrf_ok.hits.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_and_hybrid_routes_classify_decomposed_streaming_and_unary_leg_shapes() {
    let fleet = start_staged_composite_fleet().await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let policy = unary_staged_policy(&live, 5, 20);
    let qvec = unit_vectors(1, DIM, 0x4A5E_8002);

    for stream in [false, true] {
        let coordinator = fleet
            .coordinator
            .clone()
            .with_stream_search(stream)
            .with_stream_hnsw(true)
            .with_dense_execution_policy(policy.clone());
        assert_decomposed_avoids_staged(&coordinator, &qvec).await;
        for strategy in [
            strat::Strategy::Rrf(RrfScore::default()),
            strat::Strategy::ScoreBlend(BlendScore::default()),
            strat::Strategy::Cascade(CascadeScore {
                gate_id: "dense".into(),
            }),
        ] {
            assert_unary_composite_uses_staged(&coordinator, &qvec, strategy).await;
        }
        assert_hybrid_raw_shape_controls(&coordinator, &qvec).await;
    }
}

/// AUTO's outcome for one request against the streaming-walk policy.
async fn auto_outcome(
    coordinator: &CoordinatorServiceImpl,
    request: QueryRequest,
) -> pipestream_search::pb::DenseExecutionOutcome {
    let resp = run_query(coordinator, request).await;
    assert!(!resp.hits.is_empty());
    resp.dense_execution.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streaming_point_qualifies_single_leaf_streams_only() {
    let fleet = start_hnsw_fleet(2, 64, 0x4A5E_8101, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let policy = streaming_walk_policy(&live, 5, 24);
    let qvec = unit_vectors(1, DIM, 0x4A5E_8102);
    let decomposed = || {
        composite_request(
            &qvec,
            5,
            DenseExecutionMode::Auto,
            strat::Strategy::Decomposed(DecomposedScore::default()),
        )
    };
    let single = || dense_request(&qvec, 5, DenseExecutionMode::Auto);

    for stream in [false, true] {
        let coordinator = fleet
            .coordinator
            .clone()
            .with_stream_search(stream)
            .with_stream_hnsw(true)
            .with_dense_execution_policy(policy.clone());
        // A decomposed composite streams its dense leg whatever the
        // coordinator's own transport is, under a floor the lexical leg
        // seeds: not the walk a single-leaf stream measured.
        let composite = auto_outcome(&coordinator, decomposed()).await;
        let single_out = auto_outcome(&coordinator, single()).await;
        let mut exhaustive = vec![(composite, "decomposed composite")];
        if stream {
            assert!(
                single_out.policy_qualified,
                "{}",
                single_out.fallback_reason
            );
            assert_eq!(
                single_out.resolved_mode,
                DenseExecutionMode::Balanced as i32
            );
            assert_eq!(single_out.candidate_depth, 24);
            assert_eq!(single_out.policy_id, "hnsw-stream-walk-v2");
            assert!(single_out.fallback_reason.is_empty());
        } else {
            exhaustive.push((single_out, "measured no point"));
        }
        for (out, reason) in exhaustive {
            assert!(!out.policy_qualified, "stream={stream}");
            assert_eq!(out.resolved_mode, DenseExecutionMode::Exhaustive as i32);
            assert!(out.policy_point.is_none());
            assert!(
                out.fallback_reason.contains(reason),
                "stream={stream}: {}",
                out.fallback_reason
            );
        }
        // A route no point measures and a point that does not qualify are
        // fallbacks under a policy that still describes the fleet.
        assert_eq!(dense_policy_drifts(&coordinator), 0, "stream={stream}");
    }
}

/// The dense leg of an RRF or a blend is planned as a single leaf is: on a
/// streaming coordinator it streams, and under AUTO the point measured on
/// that route serves it. A cascade's leg stays unary and says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_composite_leg_runs_under_the_streaming_point() {
    let fleet = start_hnsw_fleet(2, 64, 0x4A5E_8103, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let policy = streaming_walk_policy(&live, 5, 24);
    let qvec = unit_vectors(1, DIM, 0x4A5E_8104);
    let (streaming, unary) = (DenseExecutionShape::Streaming, DenseExecutionShape::Unary);
    let (none, off) = (
        DenseUnaryReason::Unspecified,
        DenseUnaryReason::StreamingDisabled,
    );
    let leg = DenseUnaryReason::CompositeLeg;
    let cascade = CascadeScore {
        gate_id: "dense".into(),
    };
    for (strategy, when_on, when_off) in [
        (
            strat::Strategy::Rrf(RrfScore::default()),
            (streaming, none),
            (unary, off),
        ),
        (
            strat::Strategy::ScoreBlend(BlendScore::default()),
            (streaming, none),
            (unary, off),
        ),
        (
            strat::Strategy::Cascade(cascade),
            (unary, leg),
            (unary, leg),
        ),
    ] {
        for (stream, (shape, reason)) in [(true, when_on), (false, when_off)] {
            let coordinator = fleet
                .coordinator
                .clone()
                .with_stream_search(stream)
                .with_dense_execution_policy(policy.clone());
            for mode in [DenseExecutionMode::Exhaustive, DenseExecutionMode::Auto] {
                let request = composite_request(&qvec, 5, mode, strategy.clone());
                let out = auto_outcome(&coordinator, request).await;
                let case = format!("{strategy:?} stream={stream} {mode:?}");
                assert_eq!(out.shape, shape as i32, "{case}");
                assert_eq!(out.unary_reason, reason as i32, "{case}");
                let walks = mode == DenseExecutionMode::Auto && shape == streaming;
                assert_eq!(out.policy_qualified, walks, "{case}");
            }
        }
    }
}

/// Where walks do not stream, AUTO serves a walk from the point measured on
/// the unary route, and streams it only when no such point was measured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_auto_walk_takes_the_unary_point_where_walks_do_not_stream() {
    let fleet = start_hnsw_fleet(2, 1200, 0x4A5E_8103, false).await;
    let live = fleet.coordinator.live_dense_identity().await.unwrap();
    let qvec = unit_vectors(1, DIM, 0x4A5E_8104);
    let both = graph_policy(&live, 5, 24, None);
    let only_streaming = streaming_walk_policy(&live, 5, 24);
    let streams = (
        DenseExecutionShape::Streaming,
        DenseUnaryReason::Unspecified,
    );
    let walks = (DenseExecutionShape::Unary, DenseUnaryReason::HnswWalk);
    for (policy, stream_hnsw, ran) in [
        (&both, true, streams),
        (&both, false, walks),
        (&only_streaming, true, streams),
        (&only_streaming, false, streams),
    ] {
        let coordinator = (fleet.coordinator.clone())
            .with_stream_search(true)
            .with_stream_hnsw(stream_hnsw)
            .with_dense_execution_policy(policy.clone());
        let request = dense_request(&qvec, 5, DenseExecutionMode::Auto);
        let out = auto_outcome(&coordinator, request).await;
        let case = format!("{}, stream_hnsw={stream_hnsw}", out.policy_id);
        assert!(out.policy_qualified, "{case}: {}", out.fallback_reason);
        assert_eq!((out.shape(), out.unary_reason()), ran, "{case}");
        assert_eq!(out.policy_point.unwrap().shape(), ran.0, "{case}");
        assert_eq!(dense_policy_drifts(&coordinator), 0, "{case}");
    }
}
