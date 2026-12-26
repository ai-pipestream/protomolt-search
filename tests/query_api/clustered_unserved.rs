//! A clustered vector backend that holds the rows of more shards than the
//! coordinator serves: those rows are nobody's, and no answer has them.

use super::clustered_generation::{
    add, clustered, embedded, everything, found, stored_fleet, StoredFleet,
};
use super::*;
use pipestream_search::harness::{sealed_backend_rows_at, start_relay};
use pipestream_search::pb::{QueryStatus, SelectionQuery};
use std::collections::BTreeMap;

fn query(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: N_DOCS as u32,
        selection: Some(selection),
        ..Default::default()
    }
}

fn dense() -> SelectionQuery {
    common::dense_selection(
        "dense",
        fleet_corpus()[..DIM].to_vec(),
        DenseExecutionMode::Balanced as i32,
        DensePrecisionRequest::Quantized as i32,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rows_of_a_recorded_shard_that_is_not_served_stay_out() {
    let fleet = stored_fleet("unserved").await;
    let built_from = sealed_backend_rows_at(&fleet.addrs).await;
    let served = vec![fleet.addrs[0].clone()];
    let (relay, _, _relay) = start_relay(served.clone()).await;
    let whole = found(&embedded(&served)).await;
    assert_eq!(whole.len(), SHARD_DOCS);
    for addrs in [served.clone(), vec![relay]] {
        let coordinator = clustered(&addrs, &built_from).await;
        assert_eq!(found(&coordinator).await, whole);
        let answer = coordinator.query(Request::new(query(dense()))).await;
        let answer = answer.unwrap().into_inner();
        assert_eq!(answer.status, QueryStatus::Success as i32);
        assert_eq!(answer.hits.len(), SHARD_DOCS);
        let mut ids = answer.hits.iter().map(|hit| hit.doc_id);
        assert!(ids.all(|id| id < SHARD_DOCS as u64));
    }
    // Rows the served shard adds take the ids that the backend knows as the
    // other shard's.
    let later = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    add(&served[0], later.docs, &later.vectors).await;
    let coordinator = clustered(&served, &built_from).await;
    assert_eq!(found(&coordinator).await, whole);
}

/// The backend knows the rows of a shard that the coordinator does not serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_of_a_shard_that_is_not_in_the_fleet_stay_out() {
    let fleet = stored_fleet("clustered_generation_gone").await;
    let built_from = sealed_backend_rows_at(&fleet.addrs).await;
    let coordinator = clustered(&fleet.addrs[1..], &built_from).await;
    let request = Request::new(everything(Some(true)));
    let answer = coordinator.search(request).await.unwrap().into_inner();
    let ids: Vec<u64> = answer.hits.iter().map(|hit| hit.vector_id).collect();
    assert_eq!(ids.len(), N_DOCS - SHARD_DOCS);
    assert!(ids.iter().all(|id| *id >= SHARD_DOCS as u64), "{ids:?}");
}

/// One served shard whose later rows took ids that the backend knows as the
/// other shard's, with other vectors. Returned over the shard's own vectors
/// and over the backend.
async fn with_rows_under_taken_ids(
    fleet: &StoredFleet,
) -> (CoordinatorServiceImpl, CoordinatorServiceImpl) {
    let built_from = sealed_backend_rows_at(&fleet.addrs).await;
    let served = &fleet.addrs[..1];
    let mut later = fleet_shard_spec(1, false, TURBO_ANALYSIS_BACKEND);
    later.docs.reverse();
    let vectors = later.vectors.chunks(DIM).rev().flatten().copied();
    add(&served[0], later.docs, &vectors.collect::<Vec<f32>>()).await;
    (embedded(served), clustered(served, &built_from).await)
}

/// The backend's vector scores are the shard's own for the recorded rows,
/// and a later row has none.
fn assert_scores_of_recorded_rows(backend: &BTreeMap<u64, f32>, own: &BTreeMap<u64, f32>) {
    let recorded = |id: &u64| *id < SHARD_DOCS as u64;
    assert!(own.keys().any(|id| !recorded(id)), "a later row is found");
    let expected: BTreeMap<u64, f32> = own
        .iter()
        .filter(|(id, _)| recorded(id))
        .map(|(id, score)| (*id, *score))
        .collect();
    assert!(!expected.is_empty());
    let scored = backend.iter().filter(|(_, score)| **score != 0.0);
    let scored: BTreeMap<u64, f32> = scored.map(|(id, score)| (*id, *score)).collect();
    assert_eq!(scored, expected);
}

async fn boosted(coordinator: &CoordinatorServiceImpl) -> BTreeMap<u64, f32> {
    let vector = fleet_corpus()[..DIM].to_vec();
    let request = QueryRequest {
        boosts: vec![common::dense_boost("boost", "vector", vector, 0)],
        ..query(lexical_leaf("words", "zebra"))
    };
    let answer = coordinator.query(Request::new(request)).await.unwrap();
    let answer = answer.into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32);
    let mut scores = BTreeMap::new();
    for hit in answer.hits {
        let boost = hit.signals.iter().find(|signal| signal.id == "boost");
        scores.extend(boost.map(|signal| (hit.doc_id, signal.score)));
    }
    scores
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_boost_scores_no_later_row_as_an_unserved_shards_row() {
    let fleet = stored_fleet("unserved_boost").await;
    let (own, clustered) = with_rows_under_taken_ids(&fleet).await;
    assert_scores_of_recorded_rows(&boosted(&clustered).await, &boosted(&own).await);
}

/// The vector scores of a hybrid search in `mode`, or its refusal.
async fn hybrid(
    coordinator: &CoordinatorServiceImpl,
    mode: FusionMode,
) -> Result<BTreeMap<u64, f32>, tonic::Status> {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet_corpus()[..DIM].to_vec(),
        k: N_DOCS as u32,
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k: N_DOCS as u32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let answer = coordinator.hybrid_search(Request::new(request)).await?;
    let answer = answer.into_inner();
    let fused = answer.hits.iter().map(|hit| (hit.doc_id, hit.vector_score));
    let cascade = answer.cascade_hits.iter();
    let cascade = cascade.map(|hit| (hit.doc_id, hit.vector_score));
    Ok(fused.chain(cascade).collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_search_scores_no_later_row_as_an_unserved_shards_row() {
    let fleet = stored_fleet("unserved_hybrid").await;
    let (own, clustered) = with_rows_under_taken_ids(&fleet).await;
    for mode in [
        FusionMode::Cascade,
        FusionMode::GlobalRank,
        FusionMode::ScoreBlend,
        FusionMode::Decomposed,
    ] {
        println!("{mode:?}");
        let of_backend = hybrid(&clustered, mode).await.unwrap();
        assert_scores_of_recorded_rows(&of_backend, &hybrid(&own, mode).await.unwrap());
    }
}
