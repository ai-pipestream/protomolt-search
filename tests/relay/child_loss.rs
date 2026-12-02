//! A relay whose child fails the search: the relay answers without it when
//! its parent accepts a partial answer, and the parent's answer counts the
//! leaves and names the child.

use super::*;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    QueryCoverage, QueryIssueReason, QueryStage, QueryStatus, SearchRequest, SearchResponse,
};

/// Leaf `leaf` of [`leaves`] once more, at an address whose calls a test
/// counts and fails.
async fn faulty_leaf(corpus: &[f32], leaf: usize) -> (String, Faults) {
    let mut index = VectorIndex::create(EMBEDDED_TURBOVEC, DIM, BIT_WIDTH).unwrap();
    index
        .add(
            &corpus[leaf * LEAF_ROWS * DIM..(leaf + 1) * LEAF_ROWS * DIM],
            DIM,
        )
        .unwrap();
    index.prepare().unwrap();
    let config = NodeConfig {
        slot_offset: (leaf * LEAF_ROWS) as u64,
        ..Default::default()
    };
    let faults = Faults::default();
    let node = NodeServiceImpl::new(Some(index), config);
    let (addr, _task) = serve_faulty(node, faults.clone()).await;
    (addr, faults)
}

async fn search(
    root: &CoordinatorServiceImpl,
    vector: &[f32],
    allow_partial_results: bool,
) -> Result<SearchResponse, tonic::Status> {
    let request = SearchRequest {
        vector: vector.to_vec(),
        k: K,
        allow_partial_results: Some(allow_partial_results),
        ..Default::default()
    };
    root.search(tonic::Request::new(request))
        .await
        .map(tonic::Response::into_inner)
}

fn leaves_counted(complete: u32, missing: u32) -> Option<QueryCoverage> {
    Some(QueryCoverage {
        shards_planned: N_LEAVES as u32,
        shards_complete: complete,
        shards_partial: 0,
        shards_missing: missing,
        timed_out: false,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_a_relay_went_on_without_reaches_the_root_as_a_named_issue() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let top = relay_over(&[&a, &b]).await;
    let flat = vec![l[0].clone(), l[1].clone(), l[2].clone(), child.clone()];
    // The relay that holds the child is the root's shard 1 at one level;
    // at two levels the root has one shard, the relay over both.
    let trees = [("one level", vec![a, b], 1), ("two levels", vec![top], 0)];
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    for (search_rpc, streamed) in [("SearchShard", false), ("StreamSearch", true)] {
        let over = |addrs: &Vec<String>| {
            CoordinatorServiceImpl::new(addrs.clone()).with_stream_search(streamed)
        };
        faults.refuse(search_rpc, tonic::Code::Unavailable);
        let want = search(&over(&flat), &query, true).await.unwrap();
        faults.heal();
        assert_eq!(want.coverage, leaves_counted(3, 1), "{search_rpc}: flat");
        for (label, relays, relay_shard) in &trees {
            let root = over(relays);
            let whole = search(&root, &query, true).await.unwrap();
            assert_eq!(whole.status, QueryStatus::Success as i32, "{label}");
            assert_eq!(whole.coverage, leaves_counted(4, 0), "{label}");

            faults.refuse(search_rpc, tonic::Code::Unavailable);
            let partial = search(&root, &query, true).await.unwrap();
            let strict = search(&root, &query, false).await;
            faults.heal();
            assert_eq!(partial.status, QueryStatus::Warn as i32, "{label}");
            assert_eq!(bits(&partial.hits), bits(&want.hits), "{label}");
            assert_eq!(partial.coverage, leaves_counted(3, 1), "{label}");
            assert_eq!(partial.issues.len(), 1, "{label}: {:?}", partial.issues);
            let issue = &partial.issues[0];
            let unavailable = QueryIssueReason::ShardUnavailable as i32;
            assert_eq!(issue.reason, unavailable, "{label}");
            assert_eq!(issue.stage, QueryStage::Dense as i32, "{label}");
            assert_eq!(issue.shard, Some(*relay_shard), "{label}");
            assert_eq!(issue.target, child, "{label}: the child's own address");
            let refusal = format!("{search_rpc} refused by the test");
            assert!(issue.detail.ends_with(&refusal), "{label}: {issue:?}");
            let error = strict.expect_err("no partial answer was accepted");
            assert_eq!(error.code(), tonic::Code::Unavailable, "{label}: {error}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_lost_after_its_floor_went_up_takes_its_relay_out_of_the_answer() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (first, first_leaf) = faulty_leaf(&leaves.corpus, 0).await;
    let a = relay_over(&[&first, &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let top = relay_over(&[&a, &b]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    let over = |addrs: Vec<String>| CoordinatorServiceImpl::new(addrs);
    let asked = || first_leaf.calls("SearchShard");
    let relay_a_alone = search(&over(vec![a.clone()]), &query, true).await.unwrap();
    let one_pass = asked();
    assert!(one_pass > 0, "relay A searches its first leaf");
    let root = over(vec![a, b.clone()]);
    let refused = tonic::Code::Unavailable;

    // No row scores above this floor, so relay A's rows cannot stand on
    // their own: the root asks relay A again without relay B. The floor
    // goes out once relay A's first leaf is being asked.
    let before = asked();
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(bits(&partial.hits), bits(&relay_a_alone.hits));
    let coverage = partial.coverage.expect("a WARN answer counts its shards");
    assert_eq!(
        (coverage.shards_complete, coverage.shards_missing),
        (2, 1),
        "relay A's two leaves, and relay B as the one shard the root knows"
    );
    assert_eq!(partial.issues.len(), 1, "{:?}", partial.issues);
    let issue = &partial.issues[0];
    assert_eq!(issue.reason, QueryIssueReason::ShardUnavailable as i32);
    assert_eq!((issue.shard, issue.target.as_str()), (Some(1), b.as_str()));
    assert!(
        issue.detail.contains("pruned against its floor"),
        "{issue:?}"
    );
    // Two levels up the child takes the only shard the root has.
    let error = search(&over(vec![top]), &query, true)
        .await
        .expect_err("no shard is left to answer");
    assert_eq!(error.code(), refused, "{error}");

    // A floor that raised nothing costs the relay only the child.
    let before = asked();
    faults.floor_then_refuse(f32::NEG_INFINITY, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    faults.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(asked() - before, one_pass, "one pass is enough");
    assert_eq!(partial.coverage, leaves_counted(3, 1));
    assert_eq!(partial.issues[0].target, child, "{:?}", partial.issues);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_relay_that_answers_in_part_does_not_replace_a_primary_whose_floor_went_up() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (other_copy, other_faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (first, first_leaf) = faulty_leaf(&leaves.corpus, 0).await;
    let a = relay_over(&[&first, &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let b_replica = relay_over(&[&l[2], &other_copy]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    let asked = || first_leaf.calls("SearchShard");
    let alone = CoordinatorServiceImpl::new(vec![a.clone()]);
    let relay_a_alone = search(&alone, &query, true).await.unwrap();
    let one_pass = asked();
    let root = CoordinatorServiceImpl::new(vec![a, b.clone()])
        .with_replicas(vec![None, Some(b_replica.clone())]);
    let refused = tonic::Code::Unavailable;
    let replica_asked = || other_faults.calls("SearchShard");

    // The primary relay sends its child's floor up and then fails with
    // the child. Its replica has lost its copy of that child and answers
    // without it: under a floor no row reaches, that answer lacks the rows
    // relay A was pruned for, so relay B is lost and relay A asked again.
    other_faults.refuse("SearchShard", refused);
    let (before, replica_before) = (asked(), replica_asked());
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert!(replica_asked() > replica_before, "the replica was asked");
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(bits(&partial.hits), bits(&relay_a_alone.hits));
    let [issue] = partial.issues.as_slice() else {
        panic!("{:?}", partial.issues);
    };
    assert_eq!(issue.reason, QueryIssueReason::ShardUnavailable as i32);
    assert_eq!((issue.shard, issue.target.as_str()), (Some(1), b.as_str()));
    assert!(
        issue.detail.contains("one copy answered in part"),
        "{issue:?}"
    );

    // A floor that raised nothing leaves the replica's partial answer
    // standing: one pass, and only the child is missing.
    let before = asked();
    faults.floor_then_refuse(f32::NEG_INFINITY, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    faults.heal();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(asked() - before, one_pass, "one pass is enough");
    assert_eq!(partial.coverage, leaves_counted(3, 1));

    // With its copy of the child back, the replica answers in full.
    other_faults.heal();
    let whole = search(&alone, &query, true).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let before = asked();
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let failed_over = search(&root, &query, true).await.unwrap();
    faults.heal();
    assert_eq!(asked() - before, one_pass, "the replica holds every row");
    assert_eq!(failed_over.coverage, leaves_counted(4, 0));
    let reasons: Vec<i32> = failed_over.issues.iter().map(|i| i.reason).collect();
    assert_eq!(reasons, vec![QueryIssueReason::ReplicaFailover as i32]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_child_whose_call_breaks_in_transit_is_a_child_that_is_away() {
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let top = relay_over(&[&a, &b]).await;
    let trees = [("one level", vec![a, b], 1), ("two levels", vec![top], 0)];
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    for (search_rpc, streamed) in [("SearchShard", false), ("StreamSearch", true)] {
        for (label, relays, relay_shard) in &trees {
            let root = CoordinatorServiceImpl::new(relays.clone()).with_stream_search(streamed);
            // The child sends no status. The relay over it makes one of
            // the reset, and every relay above reads the one it is sent.
            faults.break_in_transit(search_rpc);
            let partial = search(&root, &query, true).await;
            let strict = search(&root, &query, false).await;
            faults.heal();
            let case = format!("{search_rpc}, {label}");
            let partial = partial.unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(partial.status, QueryStatus::Warn as i32, "{case}");
            assert_eq!(partial.coverage, leaves_counted(3, 1), "{case}");
            let [issue] = partial.issues.as_slice() else {
                panic!("{case}: {:?}", partial.issues);
            };
            let told = (issue.reason, issue.shard, issue.target.as_str());
            let away = QueryIssueReason::ShardUnavailable as i32;
            assert_eq!(told, (away, Some(*relay_shard), child.as_str()), "{case}");
            let error = strict.expect_err("no partial answer was accepted");
            assert_eq!(error.code(), tonic::Code::Unavailable, "{case}: {error}");
        }
    }
}
