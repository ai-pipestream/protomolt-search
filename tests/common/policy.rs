//! Checks shared by the suites that install a measured dense policy.

use pipestream_search::dense_policy::{
    DenseExecutionPolicy, LiveIdentity, Qualification, RequestKey,
};
use pipestream_search::pb::{
    DenseExecutionMode as Mode, DenseExecutionOutcome, DenseExecutionPolicyDocument,
    DenseExecutionShape, DenseFilterStrategy, DensePolicyPoint, DenseScorePrecision,
    DenseTechnique,
};

/// `outcome` is what `policy` says `AUTO` does for `key`: its fastest
/// qualifying point, or the exhaustive technique with the policy's own
/// reason. Which of the two a measured policy says rests on the latencies a
/// sweep timed, so a test asserts the agreement and never the branch.
pub fn assert_auto_follows(
    policy: &DenseExecutionPolicy,
    key: RequestKey,
    outcome: &DenseExecutionOutcome,
) {
    match policy.qualify(key) {
        Qualification::Qualified(hit) => {
            assert!(outcome.policy_qualified, "{outcome:?}");
            assert_eq!(outcome.policy_id, policy.policy_id());
            assert_eq!(outcome.policy_fingerprint, policy.fingerprint());
            assert_eq!(outcome.policy_point, Some(hit.point));
            assert_eq!(outcome.resolved_mode, hit.point.mode);
            assert_eq!(outcome.candidate_depth, hit.point.candidates);
        }
        Qualification::Unqualified(reason) => {
            assert!(!outcome.policy_qualified, "{outcome:?}");
            assert_eq!(outcome.resolved_mode, Mode::Exhaustive as i32);
            assert!(reason.contains(policy.policy_id()), "{reason}");
            assert_eq!(outcome.fallback_reason, reason);
        }
    }
}

/// The measured document with every point's latencies replaced by a fixed
/// pair in which only the staged technique beats the exhaustive scan, or with
/// `staged_wins` false nothing does. Which of two scans a host times as
/// quicker is not something a test may rest on.
pub fn with_latencies(
    mut doc: DenseExecutionPolicyDocument,
    staged_wins: bool,
) -> DenseExecutionPolicy {
    for point in &mut doc.points {
        let staged = point.technique == DenseTechnique::BitplaneStaged as i32;
        let (approximate, exhaustive) = if staged && staged_wins {
            (1, 2)
        } else {
            (2, 1)
        };
        point.approximate_p50_us = approximate;
        point.approximate_p99_us = approximate;
        point.exhaustive_p50_us = exhaustive;
        point.exhaustive_p99_us = exhaustive;
    }
    DenseExecutionPolicy::from_document(doc).unwrap()
}

/// A policy bound to `live` whose two unfiltered `BALANCED` points at `k`
/// select by staged top-k (measured on the unary route, the only one staged
/// selection has): quantized output at `q_depth` candidates, FP32 output at
/// `fp32_depth`.
pub fn staged_policy(
    live: &LiveIdentity,
    k: u32,
    q_depth: u32,
    fp32_depth: u32,
) -> DenseExecutionPolicy {
    let point = |output: DenseScorePrecision, candidates: u32| DensePolicyPoint {
        k,
        filter_selectivity_ppm_min: 1_000_000,
        filter_selectivity_ppm_max: 1_000_000,
        candidates,
        measured_recall_ppm: 995_000,
        mode: Mode::Balanced as i32,
        technique: DenseTechnique::BitplaneStaged as i32,
        selection_precision: DenseScorePrecision::Quantized as i32,
        output_precision: output as i32,
        filter_strategy: DenseFilterStrategy::Default as i32,
        shape: DenseExecutionShape::Unary as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        approximate_qps: 1000.0,
        exhaustive_qps: 100.0,
        ..Default::default()
    };
    let hosts = vec![pipestream_search::dense_policy::local_host_profile()];
    DenseExecutionPolicy::from_document(DenseExecutionPolicyDocument {
        format_version: pipestream_search::dense_policy::FORMAT_VERSION,
        policy_id: "staged-v2".into(),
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
        hardware_fingerprint: pipestream_search::dense_policy::fleet_fingerprint(&hosts),
        node_count: 1,
        hosts,
        points: vec![
            point(DenseScorePrecision::Quantized, q_depth),
            point(DenseScorePrecision::Fp32, fp32_depth),
        ],
        max_speed_ratio_ppm: pipestream_search::dense_policy::MAX_SPEED_RATIO_PPM,
        min_measured_queries: pipestream_search::dense_policy::MIN_MEASURED_QUERIES,
    })
    .unwrap()
}
