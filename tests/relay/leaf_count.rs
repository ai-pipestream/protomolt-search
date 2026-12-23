//! How a coordinator counts a relay that sends no coverage of its own: as
//! the leaf shards it last reported with its vector backend, summed over
//! the relays below it, and as one before any report. Covered here: a
//! relay lost as a whole, one answering a route without coverage, and one
//! lost by a relay above it.

use super::child_loss::{faulty_leaf, leaves_counted, search};
use super::*;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{
    HybridLegOptions, HybridSearchRequest, QueryCoverage, QueryIssueReason, QueryStatus,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_lost_before_its_search_counts_the_leaves_it_reported_before() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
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
        // answers by reading its children's: with one child refusing, the
        // root loses relay B at admission, as a whole.
        faults.refuse("GetVectorBackend", tonic::Code::Unavailable);
        let known = search(&root, &query, true).await.unwrap();
        let unknown = search(&over().with_stream_search(streamed), &query, true).await;
        faults.heal();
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
    let root = CoordinatorServiceImpl::new(vec![a, over_b.clone()]);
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

/// A lexical answer carries no coverage from a relay, so the root counts
/// each relay as the leaves it last reported: one before the root reads
/// its vector backend, two after a `Search` or a dense `Query` did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_sends_no_coverage_counts_the_leaves_it_reported() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let l = &leaves.addrs;
    let relays = vec![
        relay_over(&[&l[0], &l[1]]).await,
        relay_over(&[&l[2], &l[3]]).await,
    ];
    let vector = unit_vectors(1, DIM, 0x0C0D_E004);
    let lexical = || query(lexical_clause("lex", "court"));
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let dense = query(common::dense_selection(
        "vec",
        vector.clone(),
        exhaustive,
        0,
    ));
    for reader in ["Search", "dense Query"] {
        let analysis = Some(leaves.analysis.clone());
        let root =
            CoordinatorServiceImpl::new(relays.clone()).with_bm25(analysis, Default::default());
        let before = run_request(&root, lexical()).await.unwrap();
        assert_eq!(
            before.coverage,
            answered_in_full(2),
            "{reader}: no read yet"
        );
        if reader == "Search" {
            search(&root, &vector, true).await.unwrap();
        } else {
            run_request(&root, dense.clone()).await.unwrap();
        }
        let after = run_request(&root, lexical()).await.unwrap();
        assert_eq!(after.hits, before.hits, "{reader}");
        assert_eq!(after.coverage, answered_in_full(4), "{reader}: read");
    }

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
/// answers the first and fails the second, so the root counts relay B as
/// the two leaves of the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_lost_at_a_dense_querys_second_backend_read_counts_the_first() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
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
    let partial = run_request(&root, dense).await.unwrap();
    faults.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.issues.len(), 1, "{:?}", partial.issues);
    assert_eq!(partial.issues[0].target, b, "the relay is the shard lost");
    assert_eq!(partial.coverage, leaves_counted(2, 2));
}

/// Relay R, over leaf 1 and relay B, gives up on relay B at its shard
/// timeout while both of relay B's children hang, so no floor of relay B
/// counted: relay R's coverage counts relay B's two leaves as missing,
/// and the root takes that coverage. Warm, relay R has searched before;
/// cold, relay R's own probe of relay B fails, so relay R knows relay B's
/// leaves only from the backend read the root made of relay R.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_counts_a_child_relay_it_loses_as_that_relays_leaves() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let query = unit_vectors(1, DIM, 0x0C0D_E005);
    for warm in [true, false] {
        let (first, held) = faulty_leaf(&leaves.corpus, 2).await;
        let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
        let a = relay_over(&[&l[0]]).await;
        let b = relay_over(&[&first, &child]).await;
        let limits = FanoutLimits {
            shard_timeout: std::time::Duration::from_millis(300),
            ..Default::default()
        };
        let r = CoordinatorServiceImpl::new(vec![l[1].clone(), b.clone()]);
        let (r, _relay, _task) = start_relay_over(r.with_limits(limits)).await;
        let root = CoordinatorServiceImpl::new(vec![a, r]);
        if warm {
            let whole = search(&root, &query, true).await.unwrap();
            assert_eq!(whole.coverage, leaves_counted(4, 0));
        } else {
            faults.refuse_after("GetVectorBackend", 1, tonic::Code::Unavailable);
        }
        held.hang("SearchShard");
        faults.hang("SearchShard");
        let partial = search(&root, &query, true).await.unwrap();
        held.heal();
        faults.heal();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "warm {warm}");
        let coverage = leaves_counted(2, 2).map(|counted| QueryCoverage {
            timed_out: true,
            ..counted
        });
        assert_eq!(
            partial.coverage, coverage,
            "warm {warm}: relay B's two leaves"
        );
        let [issue] = partial.issues.as_slice() else {
            panic!("warm {warm}: {:?}", partial.issues);
        };
        let said = (issue.reason, issue.shard, issue.target.as_str());
        let timed_out = QueryIssueReason::ShardTimeout as i32;
        assert_eq!(said, (timed_out, Some(1), b.as_str()), "warm {warm}");
    }
}
