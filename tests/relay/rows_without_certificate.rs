//! A relay whose only answering child sent rows and then nothing more until
//! the relay's shard timeout: the relay has rows and no certificate of any
//! child. A streamed search that accepts a partial answer still gets one.

use super::child_loss::{leaves_counted, search};
use super::in_process_tree::{relay_limits, InProcessTree, RELAY_TIMEOUT_MS};
use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{QueryCoverage, QueryStatus};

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
