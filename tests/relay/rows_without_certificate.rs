//! A relay whose only answering child sent rows and then nothing more until
//! the relay's shard timeout: the relay has rows and no certificate of any
//! child. A streamed search that accepts a partial answer still gets one.

use super::child_loss::{leaves_counted, search};
use super::in_process_tree::{relay_limits, InProcessTree, RELAY_TIMEOUT_MS};
use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{
    DenseExecutionMode, QueryCoverage, QueryRequest, QueryResponse, QueryStatus,
};

#[tokio::test(start_paused = true)]
async fn a_relay_with_rows_and_no_certificate_leaves_a_partial_answer() {
    let (mut tree, leaves) = InProcessTree::with_leaves();
    let [(first, _), (second, _), (silent, held), (child, faults)] = &leaves;
    let streamed = |coordinator: CoordinatorServiceImpl| {
        coordinator
            .with_stream_search(true)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
    };
    let a = tree.relay("a", tree.over(&[first, second]));
    let b = streamed(tree.over(&[silent, child]));
    let b = tree.relay("b", b.with_limits(relay_limits()));
    let flat = streamed(tree.over(&[first, second, silent, child]));
    let flat = flat.with_limits(relay_limits());
    let root = streamed(tree.over(&[&a, &b]));
    let above = tree.relay("above", streamed(tree.over(&[&b])));
    let deeper = streamed(tree.over(&[&a, &above]));
    let query = unit_vectors(1, DIM, 0x0C0D_E002);

    held.hang("StreamSearch");
    faults.stall_after_rows();
    let want = after(RELAY_TIMEOUT_MS, search(&flat, &query, true)).await;
    let told = after(RELAY_TIMEOUT_MS, search(&root, &query, true)).await;
    let deeper = after(RELAY_TIMEOUT_MS, search(&deeper, &query, true)).await;
    held.heal();
    faults.heal();
    let want = want.unwrap();
    let coverage = leaves_counted(2, 1).map(|counted| QueryCoverage {
        shards_partial: 1,
        timed_out: true,
        ..counted
    });
    assert_eq!(want.status, QueryStatus::Warn as i32);
    assert_eq!(want.coverage, coverage, "without relays");
    for (through, told) in [("one relay", told), ("two relays", deeper)] {
        let told = told.unwrap();
        assert_eq!(told.status, QueryStatus::Warn as i32, "{through}");
        assert_eq!(told.coverage, coverage, "{through}");
        assert_eq!(bits(&told.hits), bits(&want.hits), "{through}");
    }
}

/// The same through the Query API, whose receipt says which parts were
/// scanned: a relay no scan of which finished has none to tell of, and that
/// contradicts no plan. Also through a relay over it and a child that
/// finished.
#[tokio::test(start_paused = true)]
async fn a_query_through_a_relay_with_rows_and_no_certificate_answers_in_part() {
    let (mut tree, leaves) = InProcessTree::with_leaves();
    let [(first, _), (second, _), (silent, held), (child, faults)] = &leaves;
    let streamed = |coordinator: CoordinatorServiceImpl| {
        coordinator
            .with_stream_search(true)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
    };
    let a = tree.relay("a", tree.over(&[first, second]));
    let b = streamed(tree.over(&[silent, child]));
    let b = tree.relay("b", b.with_limits(relay_limits()));
    let flat = streamed(tree.over(&[first, second, silent, child]));
    let flat = flat.with_limits(relay_limits());
    let root = streamed(tree.over(&[&a, &b]));
    let above = tree.relay("above", streamed(tree.over(&[&a, &b])));
    let deeper = streamed(tree.over(&[&above]));
    let vector = unit_vectors(1, DIM, 0x0C0D_E002);
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let request = QueryRequest {
        k: 10,
        selection: Some(common::dense_selection("d", vector, exhaustive, 0)),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let ask = |coordinator: CoordinatorServiceImpl| {
        let request = tonic::Request::new(request.clone());
        async move {
            let answer = after(RELAY_TIMEOUT_MS, coordinator.query(request)).await;
            answer.map(|answer| answer.into_inner())
        }
    };

    held.hang("StreamSearch");
    faults.stall_after_rows();
    let want = ask(flat).await.unwrap();
    let told = ask(root).await;
    let deeper = ask(deeper).await;
    held.heal();
    faults.heal();
    assert_eq!(want.status, QueryStatus::Warn as i32);
    let rows = |answer: &QueryResponse| -> Vec<(u64, u32)> {
        let hits = answer.hits.iter();
        hits.map(|hit| (hit.doc_id, hit.score.to_bits())).collect()
    };
    for (through, told) in [("one relay", told), ("a relay over both", deeper)] {
        let told = told.unwrap_or_else(|error| panic!("{through}: {error}"));
        assert_eq!(told.status, want.status, "{through}");
        assert_eq!(told.coverage, want.coverage, "{through}");
        assert_eq!(rows(&told), rows(&want), "{through}");
        assert_eq!(told.dense_execution, want.dense_execution, "{through}");
    }
}
