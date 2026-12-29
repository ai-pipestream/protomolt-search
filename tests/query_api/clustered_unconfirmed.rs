//! A shard that is gone before a search over the clustered vector backend asks
//! it for the last time whether its rows still have the ids the backend knows.

use super::clustered_generation::{compact_shard_0_after, everything};
use super::clustered_loss::{clustered_backend, clustered_service};
use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::harness::sealed_backend_rows;
use pipestream_search::link::NodeWay;
use pipestream_search::pb::{CompactShardRequest, QueryStatus, SearchResponse};

/// Shard 0 packs its rows before it says which parents they have, and is gone
/// before it is asked for the last time whether it still numbers them as the
/// backend does. Its rows would stand under the parents of others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_a_shard_cannot_confirm_leave_the_answer() {
    let fleet = FaultyFleet::start().await;
    let backend = ClusteredTurboVecBackend::in_process(clustered_service().await);
    let coordinator = fleet.over(backend).await;
    compact_shard_0_after(&fleet, "ResolveParents", 0).await;
    let down = tonic::Code::Unavailable;
    fleet
        .shard_0_calls
        .refuse_after("CheckBackendRows", 2, down);
    let request = |partial| SearchRequest {
        collapse_parents: true,
        ..everything(Some(partial))
    };
    let answer = coordinator.search(Request::new(request(true))).await;
    assert!(fleet.shard_0_calls.changed());
    let answer = answer.unwrap().into_inner();
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    assert_eq!(answer.coverage, coverage(2, 1, 1));
    let lost: Vec<_> = answer.issues.iter().map(|issue| issue.shard).collect();
    assert_eq!(lost, [Some(0)]);
    assert!(!answer.hits.is_empty());
    let mut ids = answer.hits.iter().map(|hit| hit.vector_id);
    assert!(ids.all(|id| id >= SHARD_DOCS as u64), "{:?}", answer.hits);
    let strict = coordinator.search(Request::new(request(false))).await;
    assert_eq!(strict.unwrap_err().code(), down);
}

/// The groups of `answer`, each row with the parent it stands under.
fn parents(answer: &SearchResponse) -> Vec<(u64, u64)> {
    let rows = answer.groups.iter().flat_map(|group| {
        let rows = group.chunks.iter();
        rows.map(|hit| (hit.vector_id, group.parent_id))
    });
    rows.collect()
}

/// A shard that numbered its rows anew before its parents were read, and cannot
/// say so when the search ends, gives no row under the parent of another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_before_the_last_check_gives_no_row_the_parent_of_another() {
    let fleet = FaultyFleet::start().await;
    let NodeWay::Remote(mut primary) = fleet.node(1).way().clone() else {
        unreachable!("the fleet's nodes have addresses");
    };
    let built_from = sealed_backend_rows(vec![fleet.node(0), fleet.node(1)]).await;
    let coordinator = fleet.replicated().with_clustered_turbovec(
        clustered_backend().await,
        "vector",
        pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
        built_from,
    );
    let request = SearchRequest {
        collapse_parents: true,
        ..everything(Some(true))
    };
    let whole = coordinator.search(Request::new(request.clone())).await;
    let whole = parents(&whole.unwrap().into_inner());
    assert_eq!(whole.len(), N_DOCS);

    let faults = fleet.faults.clone();
    fleet.faults.change_after("ResolveParents", 0, async move {
        let delete = DeleteDocumentsRequest {
            doc_ids: vec![SHARD_DOCS as u64],
            ..Default::default()
        };
        primary.delete_documents(delete).await.unwrap();
        let compact = CompactShardRequest::default();
        primary.compact_shard(compact).await.unwrap();
        faults.refuse("CheckBackendRows", tonic::Code::Unavailable);
    });
    // The search may also fail: then the next one leaves the shard out.
    if let Ok(answer) = coordinator.search(Request::new(request)).await {
        for row in parents(&answer.into_inner()) {
            assert!(whole.contains(&row), "{row:?} is not of {whole:?}");
        }
    }
}
