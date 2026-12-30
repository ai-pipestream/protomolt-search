//! How a coordinator counts a relay that sends no coverage of its own: as
//! the leaf shards it last reported with a first read, summed over the
//! relays below it, and as one before any report. Covered here: a
//! relay lost as a whole, one answering a route without coverage, and one
//! lost by a relay above it.

use super::child_loss::{faulty_leaf, leaves_counted, search};
use super::in_process_tree::{relay_limits, InProcessTree, RELAY_TIMEOUT_MS};
use super::*;
use common::in_process_node::after;
use pipestream_search::pb::{
    HybridLegOptions, HybridSearchRequest, QueryCoverage, QueryIssueReason, QueryStatus,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_lost_before_its_search_counts_the_leaves_it_reported_before() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (other, others) = faulty_leaf(&leaves.corpus, 2).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&other, &child]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E003);
    let as_one = Some(QueryCoverage {
        shards_planned: 3,
        ..leaves_counted(2, 1).unwrap()
    });
    for streamed in [false, true] {
        let over = || CoordinatorServiceImpl::new(vec![a.clone(), b.clone()]);
        let root = over().with_stream_search(streamed);
        let whole = search(&root, &query, true).await.unwrap();
        assert_eq!(whole.coverage, leaves_counted(4, 0), "streamed {streamed}");

        // The root reads relay B's backend before any search, and relay B
        // answers by reading its children's: with both refusing, the root
        // loses relay B at admission, as a whole.
        faults.refuse("GetVectorBackend", tonic::Code::Unavailable);
        others.refuse("GetVectorBackend", tonic::Code::Unavailable);
        let known = search(&root, &query, true).await.unwrap();
        let unknown = search(&over().with_stream_search(streamed), &query, true).await;
        faults.heal();
        others.heal();
        assert_eq!(
            known.status,
            QueryStatus::Warn as i32,
            "streamed {streamed}"
        );
        assert_eq!(known.issues.len(), 1, "{:?}", known.issues);
        assert_eq!(known.issues[0].target, b, "the relay is the shard lost");
        assert_eq!(
            known.coverage,
            leaves_counted(2, 2),
            "streamed {streamed}: relay B's two leaves, as it reported them"
        );
        assert_eq!(
            unknown.unwrap().coverage,
            as_one,
            "streamed {streamed}: relay B as the one shard a new root knows"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_over_relays_answers_for_every_leaf_below_it() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (first, first_leaf) = faulty_leaf(&leaves.corpus, 0).await;
    let a = relay_over(&[&first, &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let over_b = relay_over(&[&b]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    let root = CoordinatorServiceImpl::new(vec![a, over_b.clone()]).with_stream_search(false);
    let whole = search(&root, &query, true).await.unwrap();
    assert_eq!(whole.coverage, leaves_counted(4, 0));

    // The child's floor goes up through relay B and the relay over it,
    // then the child fails: both relays fail their scans, and the root
    // loses the relay over relay B as a whole.
    let asked = first_leaf.calls("SearchShard");
    let refused = tonic::Code::Unavailable;
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, asked + 1);
    let partial = search(&root, &query, true).await.unwrap();
    faults.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.issues.len(), 1, "{:?}", partial.issues);
    assert_eq!(partial.issues[0].target, over_b);
    assert_eq!(
        partial.coverage,
        leaves_counted(2, 2),
        "relay B's two leaves, as the relay over it reported them"
    );
}

fn answered_in_full(shards: u32) -> Option<QueryCoverage> {
    Some(QueryCoverage {
        shards_planned: shards,
        shards_complete: shards,
        ..Default::default()
    })
}

fn query(selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: LEX_K,
        selection: Some(selection),
        ..Default::default()
    }
}

/// A lexical answer carries no coverage from a relay, but the versions a query
/// begins with do, so the root counts each relay as its two leaves, also a root
/// that has not searched before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_sends_no_coverage_counts_the_leaves_it_reported() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let l = &leaves.addrs;
    let relays = vec![
        relay_over(&[&l[0], &l[1]]).await,
        relay_over(&[&l[2], &l[3]]).await,
    ];
    let vector = unit_vectors(1, DIM, 0x0C0D_E004);
    let analysis = Some(leaves.analysis.clone());
    let root = CoordinatorServiceImpl::new(relays.clone()).with_bm25(analysis, Default::default());
    let lexical = query(lexical_clause("lex", "court"));
    let first = run_request(&root, lexical).await.unwrap();
    assert_eq!(first.coverage, answered_in_full(4), "on a new root");

    // A cascade's vector leg is a vector search, so the relays send their
    // coverage. A global-rank hybrid's legs send none, and the root counts
    // each relay as the leaves from its row-count probe before the vector
    // leg. Either way a new root counts the relays' leaves.
    for mode in [FusionMode::Cascade, FusionMode::GlobalRank] {
        let analysis = Some(leaves.analysis.clone());
        let root =
            CoordinatorServiceImpl::new(relays.clone()).with_bm25(analysis, Default::default());
        let hybrid = HybridSearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            text: "court".into(),
            vector: vector.clone(),
            k: LEX_K,
            legs: Some(HybridLegOptions {
                fusion_mode: mode as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = root.hybrid_search(tonic::Request::new(hybrid)).await;
        let coverage = response.unwrap().into_inner().coverage;
        assert_eq!(coverage, answered_in_full(4), "{mode:?} on a new root");
    }
}

/// A dense `Query` reads every shard's backend twice before it searches:
/// once for its execution plan and once for the fleet's identity. Relay B
/// answers the first and fails the second, with both of its children, so the root
/// counts relay B as the two leaves of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_lost_at_a_dense_querys_second_backend_read_counts_the_first() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (other, others) = faulty_leaf(&leaves.corpus, 2).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&other, &child]).await;
    let vector = unit_vectors(1, DIM, 0x0C0D_E006);
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let dense = QueryRequest {
        k: K,
        selection: Some(common::dense_selection("vec", vector, exhaustive, 0)),
        allow_partial_results: Some(true),
        ..Default::default()
    };
    let root = CoordinatorServiceImpl::new(vec![a, b.clone()]);
    faults.refuse_after("GetVectorBackend", 1, tonic::Code::Unavailable);
    others.refuse_after("GetVectorBackend", 1, tonic::Code::Unavailable);
    let partial = run_request(&root, dense).await.unwrap();
    faults.heal();
    others.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.issues.len(), 1, "{:?}", partial.issues);
    assert_eq!(partial.issues[0].target, b, "the relay is the shard lost");
    assert_eq!(partial.coverage, leaves_counted(2, 2));
}

/// Relay R, over leaf 1 and relay B, loses relay B within its shard
/// timeout, since both of relay B's children hang; no floor of relay B
/// counted: relay R's coverage counts relay B's two leaves as missing,
/// and the root takes that coverage. Warm, relay R has searched before;
/// cold, relay R's own probe of relay B fails, so relay R knows relay B's
/// leaves only from the backend read the root made of relay R.
#[tokio::test(start_paused = true)]
async fn a_relay_counts_a_child_relay_it_loses_as_that_relays_leaves() {
    let query = unit_vectors(1, DIM, 0x0C0D_E005);
    for warm in [true, false] {
        let (mut tree, leaves) = InProcessTree::with_leaves();
        let [(leaf_0, _), (leaf_1, _), (first, held), (child, faults)] = &leaves;
        let a = tree.relay("a", tree.over(&[leaf_0]));
        let b = tree.relay("b", tree.over(&[first, child]));
        let r = tree.over(&[leaf_1, &b]).with_limits(relay_limits());
        let r = tree.relay("r", r);
        let root = tree.over(&[&a, &r]).with_stream_search(false);
        if warm {
            let whole = after(0, search(&root, &query, true)).await.unwrap();
            assert_eq!(whole.coverage, leaves_counted(4, 0));
        } else {
            faults.refuse_after("GetVectorBackend", 1, tonic::Code::Unavailable);
        }
        held.hang("SearchShard");
        faults.hang("SearchShard");
        // Relay B gives up an eighth earlier than relay R does on it.
        let gives_up = RELAY_TIMEOUT_MS - RELAY_TIMEOUT_MS / 8;
        let partial = after(gives_up, search(&root, &query, true)).await;
        held.heal();
        faults.heal();
        let partial = partial.unwrap();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "warm {warm}");
        let coverage = leaves_counted(2, 2).map(|counted| QueryCoverage {
            timed_out: true,
            ..counted
        });
        assert_eq!(
            partial.coverage, coverage,
            "warm {warm}: relay B's two leaves"
        );
        let issues = partial.issues.iter();
        let said: Vec<_> = issues
            .map(|issue| (issue.reason(), issue.shard, issue.target.as_str()))
            .collect();
        // Relay B lost the child to a read before the scan, and told of it.
        let refused = (QueryIssueReason::ShardUnavailable, Some(1), child.as_str());
        let timed_out = (QueryIssueReason::ShardTimeout, Some(1), b.as_str());
        let expected: &[_] = match warm {
            true => &[timed_out],
            false => &[refused, timed_out],
        };
        assert_eq!(said, expected, "warm {warm}");
    }
}
