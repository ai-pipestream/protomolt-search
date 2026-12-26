//! A clustered vector backend that was given rows before they were recorded,
//! as while a fleet is loaded: searches leave those rows out and go on.

use super::clustered_generation::{add, clustered, embedded, stored_shard_spec};
use super::*;
use pipestream_search::harness::sealed_backend_rows_at;
use pipestream_search::pb::{ClusterHealthRequest, QueryStatus};
use std::sync::atomic::{AtomicBool, Ordering};

/// How many of shard 1's rows are there, and recorded, from the start.
const RECORDED: usize = SHARD_DOCS / 2;

/// The last row's own vector, so the best rows are not recorded ones.
fn vector_of_the_last_row() -> Vec<f32> {
    fleet_corpus()[(N_DOCS - 1) * DIM..].to_vec()
}

fn search(k: usize) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: vector_of_the_last_row(),
        k: k as u32,
        allow_partial_results: Some(false),
        ..Default::default()
    }
}

async fn found(coordinator: &CoordinatorServiceImpl, k: usize) -> Vec<(u64, u32)> {
    let answer = coordinator.search(Request::new(search(k))).await;
    let hits = answer.unwrap().into_inner().hits;
    hits.iter()
        .map(|hit| (hit.vector_id, hit.score.to_bits()))
        .collect()
}

async fn queried(coordinator: &CoordinatorServiceImpl) -> Vec<u64> {
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(common::dense_selection(
            "dense",
            vector_of_the_last_row(),
            DenseExecutionMode::Balanced as i32,
            DensePrecisionRequest::Quantized as i32,
        )),
        ..Default::default()
    };
    let answer = coordinator.query(Request::new(request)).await;
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Success as i32);
    answer.hits.iter().map(|hit| hit.doc_id).collect()
}

async fn hybrid(coordinator: &CoordinatorServiceImpl) {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let request = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "zebra".into(),
            vector: vector_of_the_last_row(),
            k: 8,
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                leg_k: 8,
                ..Default::default()
            }),
            ..Default::default()
        };
        let answer = coordinator.hybrid_search(Request::new(request)).await;
        let answer = answer.unwrap().into_inner();
        assert_eq!(answer.status, QueryStatus::Success as i32, "{mode:?}");
        assert!(!answer.hits.is_empty());
    }
}

/// Which of the rows that a search by words finds have a vector score.
async fn boosted(coordinator: &CoordinatorServiceImpl) -> Vec<u64> {
    let vector = vector_of_the_last_row();
    let request = QueryRequest {
        k: N_DOCS as u32,
        selection: Some(lexical_leaf("words", "zebra")),
        boosts: vec![common::dense_boost("boost", "vector", vector, 0)],
        ..Default::default()
    };
    let answer = coordinator.query(Request::new(request)).await.unwrap();
    let hits = answer.into_inner().hits.into_iter();
    let scored = hits.filter(|hit| {
        let mut signals = hit.signals.iter();
        signals.any(|signal| signal.id == "boost" && signal.score != 0.0)
    });
    scored.map(|hit| hit.doc_id).collect()
}

/// How many rows the backend holds, and how many are recorded.
async fn held_and_recorded(coordinator: &CoordinatorServiceImpl) -> (u64, u64) {
    let request = Request::new(ClusterHealthRequest::default());
    let health = coordinator.cluster_health(request).await.unwrap();
    let backend = health.into_inner().clustered_vector.unwrap();
    (backend.rows, backend.recorded_rows)
}

/// The backend holds every row from the start. Shard 1 is given the rows
/// that are not recorded one at a time, each sealed, while searches without
/// a filter run: each of them finds the recorded rows and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_go_on_while_rows_newer_than_the_record_are_written() {
    let dir = dir::tempdir("ahead");
    let (first, _first) = start_shard(stored_shard_spec(0, &dir)).await;
    let mut spec = stored_shard_spec(1, &dir);
    let documents = spec.docs.split_off(RECORDED);
    let vectors = spec.vectors.split_off(RECORDED * DIM);
    let (second, _second) = start_shard(spec).await;
    let addrs = [first, second];
    let recorded = found(&embedded(&addrs), N_DOCS).await;
    assert_eq!(recorded.len(), SHARD_DOCS + RECORDED);
    let mut ids: Vec<u64> = recorded.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();

    let built_from = sealed_backend_rows_at(&addrs).await;
    let coordinator = clustered(&addrs, &built_from).await;
    let recorded_rows = (SHARD_DOCS + RECORDED) as u64;
    let all = N_DOCS as u64;
    assert_eq!(held_and_recorded(&coordinator).await, (all, recorded_rows));
    let written = AtomicBool::new(false);
    let write = async {
        for (document, vector) in documents.into_iter().zip(vectors.chunks(DIM)) {
            add(&addrs[1], vec![document], vector).await;
            let mut node = NodeServiceClient::connect(addrs[1].clone()).await.unwrap();
            node.flush(FlushRequest {}).await.unwrap();
        }
        written.store(true, Ordering::Release);
    };
    let read = async {
        let mut during = 0;
        loop {
            let last = written.load(Ordering::Acquire);
            assert_eq!(found(&coordinator, N_DOCS).await, recorded);
            assert_eq!(found(&coordinator, 3).await, recorded[..3]);
            let mut queried = queried(&coordinator).await;
            queried.sort_unstable();
            assert_eq!(queried, ids);
            hybrid(&coordinator).await;
            let boosted = boosted(&coordinator).await;
            assert!(!boosted.is_empty() && boosted.iter().all(|id| ids.contains(id)));
            if last {
                return during;
            }
            during += 1;
        }
    };
    let ((), during) = tokio::join!(write, read);
    assert!(during > 0, "no search ran while rows were written");

    // Recorded anew, the rows are found.
    let built_from = sealed_backend_rows_at(&addrs).await;
    let coordinator = clustered(&addrs, &built_from).await;
    assert_eq!(held_and_recorded(&coordinator).await, (all, all));
    let whole = found(&coordinator, N_DOCS).await;
    assert_eq!(whole.len(), N_DOCS);
    assert_eq!(whole, found(&embedded(&addrs), N_DOCS).await);
}
