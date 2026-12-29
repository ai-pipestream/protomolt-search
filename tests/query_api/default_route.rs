//! What a caller asks `Search` for comes back whichever way the shards are
//! asked.
use super::*;
use pipestream_search::analyzer::TURBO_ANALYSIS_BACKEND;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::{SearchRequest, SearchResponse};

fn asking_for_text(vector: &[f32], k: u32, collapse_parents: bool) -> SearchRequest {
    SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k,
        vector: vector.to_vec(),
        include_rerank_candidate: true,
        collapse_parents,
        ..Default::default()
    }
}

/// The rows of an answer with the length of the text each one carries.
fn texts(answer: SearchResponse) -> Vec<(u64, Option<usize>)> {
    let text = |hit: pipestream_search::pb::ScoredHit| {
        (hit.vector_id, hit.rerank_candidate.map(|it| it.text.len()))
    };
    answer.hits.into_iter().map(text).collect()
}

/// `include_rerank_candidate`: every returned hit carries its stored text, also
/// where the hits are parents.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collapsed_search_carries_the_text_it_was_asked_for() {
    let fleet = FaultyFleet::start().await;
    for collapse in [false, true] {
        for streamed in [false, true] {
            let coordinator = fleet.coordinator().with_stream_search(streamed);
            let request = asking_for_text(&fleet.qvec, 3, collapse);
            let answer = coordinator.search(Request::new(request)).await.unwrap();
            let found = texts(answer.into_inner());
            assert_eq!(found.len(), 3);
            let whole = found.iter().all(|(_, text)| text.is_some());
            assert!(whole, "collapse {collapse}, streamed {streamed}: {found:?}");
        }
    }
}

/// Forty rows with almost a megabyte of text each: 36 MB in one answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_for_much_text_is_answered_on_both_routes() {
    const ROWS: usize = 40;
    let mut spec = fleet_shard_spec(0, false, TURBO_ANALYSIS_BACKEND);
    let corpus = fleet_corpus();
    spec.docs = (0..ROWS)
        .map(|id| {
            let mut doc = fleet_document(id, false);
            doc.text.push_str(&" ".repeat(900_000));
            doc
        })
        .collect();
    spec.vectors = (0..ROWS)
        .flat_map(|id| corpus[id % N_DOCS * DIM..(id % N_DOCS + 1) * DIM].to_vec())
        .collect();
    let (addr, _shard) = start_shard(spec).await;
    for streamed in [false, true] {
        let coordinator = CoordinatorServiceImpl::new(vec![addr.clone()])
            .with_vector_field("vector", TEST_MODEL)
            .with_stream_search(streamed);
        let request = asking_for_text(&corpus[..DIM], ROWS as u32, false);
        let answer = coordinator.search(Request::new(request)).await;
        let found = answer.map(|it| texts(it.into_inner()).len());
        assert_eq!(
            found.map_err(|e| e.to_string()),
            Ok(ROWS),
            "streamed {streamed}"
        );
    }
}

/// With no shard left to answer, a search says so, and blames no filter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_search_without_a_shard_says_that_the_shards_are_away() {
    let fleet = FaultyFleet::start().await;
    let down = tonic::Code::Unavailable;
    fleet.shard_0_calls.take_down(down);
    fleet.faults.take_down(down);
    for streamed in [false, true] {
        let coordinator = fleet.coordinator().with_stream_search(streamed);
        let request = SearchRequest {
            filter: "year >= 0".into(),
            include_rerank_candidate: false,
            ..asking_for_text(&fleet.qvec, 3, false)
        };
        let refused = coordinator.search(Request::new(request)).await.unwrap_err();
        assert_eq!(refused.code(), down, "streamed {streamed}: {refused}");
    }
}
