//! The reads a clustered search makes of the shards besides their live rows
//! (parents, FP32 rows, the embedding), with a shard that fails them.

use super::clustered_generation::{clustered, compact, delete, stored_fleet};
use super::clustered_loss::clustered_backend;
use super::*;
use pipestream_search::harness::sealed_backend_rows_at;
use pipestream_search::pb::QueryStatus;

/// Shard 1 fails the read of its rows' parents, after the provider answered
/// with those rows. The search goes on without the shard, as the same search
/// over the shards' own vectors goes on without a shard that fails its scan;
/// a strict one fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clustered_collapse_goes_on_without_a_shard_that_fails_its_lineage_read() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.over(clustered_backend().await).await;
    // The query vector is a shard 1 document's own: its parent leads.
    let corpus = fleet_corpus();
    let vector = corpus[SHARD_DOCS * DIM..(SHARD_DOCS + 1) * DIM].to_vec();
    let down = tonic::Code::Unavailable;
    for k in [1, 2, N_DOCS as u32] {
        let request = |partial| SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: vector.clone(),
            k,
            collapse_parents: true,
            allow_partial_results: Some(partial),
            ..Default::default()
        };
        fleet.faults.take_down(down);
        let embedded = fleet.coordinator();
        let embedded = embedded.search(Request::new(request(true)));
        let embedded = embedded.await.unwrap().into_inner();
        fleet.faults.heal();

        fleet.faults.refuse("ResolveParents", down);
        let partial = coordinator.search(Request::new(request(true))).await;
        let strict = coordinator.search(Request::new(request(false))).await;
        fleet.faults.heal();
        assert_eq!(strict.unwrap_err().code(), down, "k {k}");
        let partial = partial.unwrap().into_inner();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "k {k}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "k {k}");
        assert_eq!(partial.hits, embedded.hits, "k {k}");
        let lost = partial
            .issues
            .iter()
            .map(|issue| (issue.shard, issue.stage));
        let dense = pipestream_search::pb::QueryStage::Dense as i32;
        assert_eq!(lost.collect::<Vec<_>>(), [(Some(1), dense)], "k {k}");
    }
}

/// The rows of the shards' FP32 sidecars are read of the shards that are
/// left, as over the shards' own vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clustered_fp32_query_goes_on_without_a_lost_shard() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.over(clustered_backend().await).await;
    let request = |partial| QueryRequest {
        k: 3,
        selection: Some(fp32_dense_leaf("vec", &fleet.qvec)),
        allow_partial_results: Some(partial),
        ..Default::default()
    };
    let down = tonic::Code::Unavailable;
    let whole = query(&coordinator, request(true)).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    // Down from the start, and lost by the read itself.
    for only_health in [false, true] {
        match only_health {
            false => fleet.faults.take_down(down),
            true => fleet.faults.refuse("CheckBackendRows", down),
        }
        let partial = query(&coordinator, request(true)).await;
        let strict = query(&coordinator, request(false)).await;
        fleet.faults.take_down(down);
        let embedded = query(&fleet.coordinator(), request(true)).await.unwrap();
        fleet.faults.heal();
        assert_eq!(strict.unwrap_err().code(), down);
        let partial = partial.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32);
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        assert_eq!(rows(&partial), rows(&embedded));
    }
}

/// A policy that names the fleet `live` describes.
fn policy(
    live: &pipestream_search::dense_policy::LiveIdentity,
) -> pipestream_search::dense_policy::DenseExecutionPolicy {
    use pipestream_search::dense_policy::*;
    use pipestream_search::pb::*;
    let point = |shape: DenseExecutionShape| DensePolicyPoint {
        k: 8,
        filter_selectivity_ppm_min: 1_000_000,
        filter_selectivity_ppm_max: 1_000_000,
        candidates: 8,
        measured_recall_ppm: 990_000,
        mode: DenseExecutionMode::Balanced as i32,
        technique: DenseTechnique::HnswWalk as i32,
        selection_precision: DenseScorePrecision::Fp32 as i32,
        output_precision: DenseScorePrecision::Fp32 as i32,
        filter_strategy: DenseFilterStrategy::Speed as i32,
        shape: shape as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        approximate_qps: 1000.0,
        exhaustive_qps: 100.0,
        ..Default::default()
    };
    DenseExecutionPolicy::from_document(DenseExecutionPolicyDocument {
        format_version: FORMAT_VERSION,
        policy_id: "a-lost-shard".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        provider_backend: live.provider_backend.clone(),
        scoring_fingerprint: live.scoring_fingerprint.clone(),
        corpus_generation: live.corpus_generation,
        corpus_rows: live.corpus_rows,
        deleted_docs: live.deleted_docs,
        corpus_fingerprint: live.corpus_fingerprint.clone(),
        dimensions: live.dimensions,
        measured_queries: MIN_MEASURED_QUERIES,
        target_recall_ppm: 950_000,
        hardware_fingerprint: fleet_fingerprint(&[local_host_profile()]),
        node_count: 2,
        hosts: vec![local_host_profile(), local_host_profile()],
        points: vec![
            point(DenseExecutionShape::Unary),
            point(DenseExecutionShape::Streaming),
        ],
        max_speed_ratio_ppm: MAX_SPEED_RATIO_PPM,
        min_measured_queries: MIN_MEASURED_QUERIES,
    })
    .unwrap()
}

/// With a policy installed, a dense query asks the product shards for their
/// embedding first. A shard that is down is left out there as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clustered_query_under_a_policy_goes_on_without_a_lost_shard() {
    let fleet = FaultyFleet::start().await;
    let live = fleet.coordinator().live_dense_identity().await.unwrap();
    let clustered = fleet.over(clustered_backend().await).await;
    let balanced = DenseExecutionMode::Balanced as i32;
    let request = QueryRequest {
        k: 8,
        selection: Some(common::dense_selection(
            "vec",
            fleet.qvec.clone(),
            balanced,
            0,
        )),
        ..Default::default()
    };
    let mut answers = Vec::new();
    for coordinator in [fleet.coordinator(), clustered] {
        let coordinator = coordinator.with_dense_execution_policy(policy(&live));
        let whole = query(&coordinator, request.clone()).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32);
        fleet.faults.take_down(tonic::Code::Unavailable);
        let partial = query(&coordinator, request.clone()).await;
        fleet.faults.heal();
        let partial = partial.unwrap();
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        answers.push(rows(&partial));
    }
    assert_eq!(answers[0], answers[1]);
}

/// An exhaustive FP32 query reads every row of the shards that are left, and
/// says no more of its coverage than the shards' own scan does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exhaustive_clustered_fp32_query_goes_on_without_a_lost_shard() {
    use pipestream_search::pb::{DenseExecutionMode, DensePrecisionRequest};
    let fleet = FaultyFleet::start().await;
    let clustered = fleet.over(clustered_backend().await).await;
    let request = |partial| QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "vec",
            fleet.qvec.clone(),
            DenseExecutionMode::Exhaustive as i32,
            DensePrecisionRequest::Fp32 as i32,
        )),
        allow_partial_results: Some(partial),
        ..Default::default()
    };
    let whole = query(&clustered, request(true)).await.unwrap();
    assert_eq!(whole.hits.len(), N_DOCS);
    for only_health in [false, true] {
        let down = tonic::Code::Unavailable;
        match only_health {
            false => fleet.faults.take_down(down),
            true => fleet.faults.refuse("Health", down),
        }
        let partial = query(&clustered, request(true)).await;
        let strict = query(&clustered, request(false)).await;
        fleet.faults.take_down(down);
        let embedded = query(&fleet.coordinator(), request(true)).await.unwrap();
        fleet.faults.heal();
        assert_eq!(strict.unwrap_err().code(), down);
        let partial = partial.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32);
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        assert_eq!(rows(&partial), rows(&embedded));
        let claimed = |answer: &pipestream_search::pb::QueryResponse| {
            answer.dense_execution.as_ref().map(|dense| dense.coverage)
        };
        assert_eq!(claimed(&partial), claimed(&embedded));
    }
}

/// The backend scores the rows that a search by words found under the ids
/// their shards name. A renumbered shard fails such a search when it gave a
/// row, and changes nothing when it gave none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_boost_scores_no_row_of_a_compacted_shard() {
    let fleet = stored_fleet("compacted-boost").await;
    let addrs = &fleet.addrs;
    let coordinator = clustered(addrs, &sealed_backend_rows_at(addrs).await).await;
    let boosted = |words: &str| QueryRequest {
        k: N_DOCS as u32,
        selection: Some(lexical_leaf("words", words)),
        boosts: vec![common::dense_boost(
            "boost",
            "vector",
            fleet_corpus()[..DIM].to_vec(),
            0,
        )],
        ..Default::default()
    };
    let whole = query(&coordinator, boosted("6")).await.unwrap();
    assert_eq!(whole.hits.len(), 1);
    delete(&addrs[0], 0).await;
    compact(&addrs[0]).await;
    let refused = query(&coordinator, boosted("zebra")).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("out of date"), "{refused}");
    let of_shard_1 = query(&coordinator, boosted("6")).await.unwrap();
    let boosts = |answer: &QueryResponse| -> Vec<_> {
        let hits = answer.hits.iter();
        hits.map(|hit| (hit.doc_id, hit.signals[1].clone()))
            .collect()
    };
    assert_eq!(boosts(&of_shard_1), boosts(&whole));
    assert_eq!(of_shard_1.status, QueryStatus::Success as i32);
}

/// The scan of an exhaustive FP32 query runs on the shards, and keeps the
/// rows a shard sent before it was lost. Nobody can say any more whether the
/// backend knows those rows, so none of them is in the answer that a vector boost
/// scores, as over the shards' own vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_boost_drops_the_rows_kept_from_a_lost_shard() {
    let fleet = FaultyFleet::start_with_identities(true).await;
    let clustered = fleet.over(clustered_backend().await).await;
    let request = |boosts| QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "vec",
            fleet.qvec.clone(),
            DenseExecutionMode::Exhaustive as i32,
            DensePrecisionRequest::Fp32 as i32,
        )),
        boosts,
        ..Default::default()
    };
    let boost = common::dense_boost("boost", "vector", fleet.qvec.clone(), 0);
    fleet.faults.rows_then_fail(tonic::Code::Unavailable);
    for coordinator in [fleet.coordinator(), clustered] {
        let coordinator = coordinator.with_stream_search(true);
        let kept = query(&coordinator, request(Vec::new())).await.unwrap();
        assert_eq!(kept.status, QueryStatus::Warn as i32);
        assert_eq!(kept.issues[0].rows_retained, SHARD_DOCS as u64);
        let boosted = query(&coordinator, request(vec![boost.clone()])).await;
        let boosted = boosted.unwrap();
        assert_eq!(boosted.status, QueryStatus::Warn as i32);
        assert_eq!(boosted.coverage, coverage(2, 1, 1));
        let [lost] = &boosted.issues[..] else {
            panic!("one lost shard: {:?}", boosted.issues);
        };
        let told = (lost.shard, lost.rows_retained, &lost.detail);
        assert_eq!(told, (Some(1), 0, &kept.issues[0].detail));
        assert_eq!(boosted.hits.len(), SHARD_DOCS);
        let mut hits = boosted.hits.iter();
        assert!(hits.all(|hit| hit.doc_id < SHARD_DOCS as u64 && hit.signals.len() == 2));
    }
    fleet.faults.heal();
}
