//! A relay the root loses as a whole counts as the leaf shards behind it:
//! the number it last reported with its vector backend, summed over the
//! relays below it. A root that never had a report counts it as one.

use super::child_loss::{faulty_leaf, leaves_counted, search};
use super::*;
use pipestream_search::pb::{QueryCoverage, QueryStatus};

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

        // Relay B reads its children's backends before it searches: with
        // one child refusing, relay B fails before the search, as a whole.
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
