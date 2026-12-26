//! A clustered vector backend that holds the rows of more shards than the
//! coordinator serves: those rows are nobody's, and no answer has them.

use super::clustered_generation::{add, clustered, embedded, everything, found, stored_fleet};
use super::*;
use pipestream_search::harness::{sealed_backend_rows_at, start_relay};
use pipestream_search::pb::{QueryStatus, SelectionQuery};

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
