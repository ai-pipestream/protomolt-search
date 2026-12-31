//! A relay whose child fails the search: the relay answers without it when
//! its parent accepts a partial answer, and the parent's answer counts the
//! leaves and names the child.

use super::in_process_tree::{relay_limits, InProcessTree, RELAY_TIMEOUT_MS};
use super::*;
use common::in_process_node::after;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    QueryCoverage, QueryIssueReason, QueryStage, QueryStatus, SearchRequest, SearchResponse,
};

/// A node with the rows of leaf `leaf` of [`leaves`].
pub(super) fn leaf_node(corpus: &[f32], leaf: usize) -> NodeServiceImpl {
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
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    };
    NodeServiceImpl::new(Some(index), config)
}

/// Leaf `leaf` of [`leaves`] once more, at an address whose calls a test
/// counts and fails.
pub(super) async fn faulty_leaf(corpus: &[f32], leaf: usize) -> (String, Faults) {
    let faults = Faults::default();
    let (addr, _task) = serve_faulty(leaf_node(corpus, leaf), faults.clone()).await;
    (addr, faults)
}

pub(super) async fn search(
    root: &CoordinatorServiceImpl,
    vector: &[f32],
    allow_partial_results: bool,
) -> Result<SearchResponse, tonic::Status> {
    let request = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: vector.to_vec(),
        k: K,
        allow_partial_results: Some(allow_partial_results),
        ..Default::default()
    };
    root.search(tonic::Request::new(request))
        .await
        .map(tonic::Response::into_inner)
}

pub(super) fn leaves_counted(complete: u32, missing: u32) -> Option<QueryCoverage> {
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
            CoordinatorServiceImpl::new(addrs.clone())
                .with_stream_search(streamed)
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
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
    let over = |addrs: Vec<String>| {
        CoordinatorServiceImpl::new(addrs)
            .with_stream_search(false)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
    };
    let asked = || first_leaf.calls("SearchShard");
    let relay_a_alone = search(&over(vec![a.clone()]), &query, true).await.unwrap();
    let one_pass = asked();
    assert!(one_pass > 0, "relay A searches its first leaf");
    let root = over(vec![a, b.clone()]);
    let refused = tonic::Code::Unavailable;

    // No row scores above this floor, so relay A's rows cannot stand on
    // their own: the root asks relay A again without relay B. The floor
    // goes out once relay A's first leaf has been asked.
    let before = asked();
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(bits(&partial.hits), bits(&relay_a_alone.hits));
    assert_eq!(
        partial.coverage,
        leaves_counted(2, 2),
        "relay A's two leaves, and relay B's two from its backend report"
    );
    assert_eq!(partial.issues.len(), 1, "{:?}", partial.issues);
    let issue = &partial.issues[0];
    assert_eq!(issue.reason, QueryIssueReason::ShardUnavailable as i32);
    assert_eq!((issue.shard, issue.target.as_str()), (Some(1), b.as_str()));
    assert!(
        issue.detail.contains("pruned against its floor"),
        "{issue:?}"
    );
    // Two levels up the child takes the only shard the root has. It
    // fails once relay A's first leaf is asked, so no call of this query
    // reaches that leaf after it has ended.
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, asked() + 1);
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
async fn a_replica_that_answers_under_a_floor_of_its_failed_primary_is_asked_again_alone() {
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
    // What the fleet answers when relay B's replica is the only copy.
    let through_the_replica = CoordinatorServiceImpl::new(vec![a.clone(), b_replica.clone()])
        .with_stream_search(false)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let whole = search(&through_the_replica, &query, true).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let one_pass = asked();
    let root = CoordinatorServiceImpl::new(vec![a, b.clone()])
        .with_stream_search(false)
        .with_replicas(vec![None, Some(b_replica.clone())])
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let refused = tonic::Code::Unavailable;
    let reasons = |answer: &SearchResponse| -> Vec<i32> {
        answer.issues.iter().map(|issue| issue.reason).collect()
    };
    let failover = QueryIssueReason::ReplicaFailover as i32;

    // The primary relay sends its child's floor up and then fails with
    // the child. No row reaches that floor, so the pass cannot stand
    // whatever the replica and relay A send under it: the shard is asked
    // again through its replica alone, and relay A with it.
    let before = asked();
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let failed_over = search(&root, &query, true).await.unwrap();
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(failed_over.status, QueryStatus::Warn as i32);
    assert_eq!(bits(&failed_over.hits), bits(&whole.hits));
    assert_eq!(failed_over.coverage, leaves_counted(4, 0));
    assert_eq!(reasons(&failed_over), vec![failover]);

    // A replica that has lost its copy of that child answers in part: its
    // rows stay in the answer, under the child's issue and the failover.
    other_faults.refuse("SearchShard", refused);
    let want = search(&through_the_replica, &query, true).await.unwrap();
    assert_eq!(want.coverage, leaves_counted(3, 1));
    let before = asked();
    faults.floor_then_refuse(f32::MAX, refused, &first_leaf, before + 1);
    let partial = search(&root, &query, true).await.unwrap();
    faults.heal();
    other_faults.heal();
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(bits(&partial.hits), bits(&want.hits));
    assert_eq!(partial.coverage, leaves_counted(3, 1));
    let away = QueryIssueReason::ShardUnavailable as i32;
    assert_eq!(reasons(&partial), vec![away, failover]);
    let of_the_child = (Some(1), other_copy.as_str());
    let child_issue = &partial.issues[0];
    assert_eq!(
        (child_issue.shard, child_issue.target.as_str()),
        of_the_child
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_wins_a_hedge_under_a_floor_of_its_slow_primary_is_asked_again_alone() {
    use pipestream_search::coordinator::FanoutLimits;
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let (other_copy, other_copy_calls) = faulty_leaf(&leaves.corpus, 3).await;
    let (first, first_leaf) = faulty_leaf(&leaves.corpus, 0).await;
    let a = relay_over(&[&first, &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let b_replica = relay_over(&[&l[2], &other_copy]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E003);
    let asked = || first_leaf.calls("SearchShard");
    let through_the_replica = CoordinatorServiceImpl::new(vec![a.clone(), b_replica.clone()])
        .with_stream_search(false)
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
    let whole = search(&through_the_replica, &query, true).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let one_pass = asked();
    // The hedge waits well past the floor, which goes out as soon as relay
    // A's first leaf is asked, so the replica always starts under it.
    let root = CoordinatorServiceImpl::new(vec![a, b])
        .with_stream_search(false)
        .with_replicas(vec![None, Some(b_replica)])
        .with_limits(FanoutLimits {
            hedge_delay: Some(std::time::Duration::from_millis(500)),
            ..Default::default()
        })
        .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);

    // The primary relay sends its child's floor up and then says nothing
    // more, so the replica relay wins the hedge. No row reaches that floor,
    // so the pass cannot stand on what the replica and relay A sent under
    // it: the shard is asked again through its replica alone, and relay A
    // with it. The primary is not asked again, and nothing failed over.
    let before = asked();
    let calls = |faults: &Faults| faults.calls("SearchShard");
    let (primary_child, replica_child) = (calls(&faults), calls(&other_copy_calls));
    let dropped = pipestream_search::metrics::dense_passes_dropped_totals;
    let (passes, other_copy) = dropped();
    faults.floor_then_hang(f32::MAX, &first_leaf, before + 1);
    let answer = search(&root, &query, true).await.unwrap();
    faults.heal();
    let counted = dropped();
    assert!(counted.0 > passes && counted.1 > other_copy, "{counted:?}");
    assert_eq!(asked() - before, 2 * one_pass, "relay A is asked again");
    assert_eq!(calls(&faults) - primary_child, 1, "the primary once");
    assert_eq!(
        calls(&other_copy_calls) - replica_child,
        2,
        "the replica twice"
    );
    assert_eq!(bits(&answer.hits), bits(&whole.hits));
    // It is named under the shard of the root, and no leaf is missing.
    assert_eq!(answer.status, QueryStatus::Warn as i32, "{answer:?}");
    let named: Vec<_> = (answer.issues.iter())
        .map(|it| (it.reason(), it.stage(), it.shard))
        .collect();
    let by_the_replica = QueryIssueReason::ReplicaAnswered;
    assert_eq!(named, [(by_the_replica, QueryStage::Dense, Some(1))]);
    assert_eq!(answer.coverage, whole.coverage);

    // The fan-out's own counts include the pass it dropped, and the hedge
    // that pass fired and won.
    let (primary_child, replica_child) = (calls(&faults), calls(&other_copy_calls));
    faults.floor_then_hang(f32::MAX, &first_leaf, asked() + 1);
    let filters = pipestream_search::coordinator::RequestFilters::default();
    let measured = root
        .fanout_search("hedged", &query, K, false, &filters)
        .await;
    faults.heal();
    let measured = measured.unwrap();
    assert_eq!(calls(&faults) - primary_child, 1, "the primary once");
    let replica_asked = calls(&other_copy_calls) - replica_child;
    assert_eq!(replica_asked, 2, "the replica twice");
    let hedged = (measured.hedges_fired, measured.hedge_wins);
    assert_eq!(hedged, (1, 1), "fired and won in the dropped pass");
    let dropped = (measured.passes_dropped, measured.passes_dropped_other_copy);
    assert_eq!(dropped, (1, 1), "dropped under the primary's floor");
}

/// Per target of the root's health report, its status and the reason of
/// the issue standing against it.
async fn standing(root: &CoordinatorServiceImpl) -> Vec<(i32, i32)> {
    let request = pipestream_search::pb::ClusterHealthRequest {
        collection: String::new(),
    };
    let report = root.cluster_health(tonic::Request::new(request)).await;
    let targets = report.unwrap().into_inner().targets;
    let told = |target: &pipestream_search::pb::ShardHealth| (target.status, target.standing_issue);
    targets.iter().map(told).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_that_went_on_without_a_child_is_not_well_in_the_fleets_health() {
    use pipestream_search::pb::HealthStatus;
    let leaves = leaves().await;
    let l = &leaves.addrs;
    let (child, faults) = faulty_leaf(&leaves.corpus, 3).await;
    let a = relay_over(&[&l[0], &l[1]]).await;
    let b = relay_over(&[&l[2], &child]).await;
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    let well = (HealthStatus::Ok as i32, 0);
    let away = QueryIssueReason::ShardUnavailable as i32;
    for (search_rpc, streamed) in [("SearchShard", false), ("StreamSearch", true)] {
        let root = CoordinatorServiceImpl::new(vec![a.clone(), b.clone()])
            .with_stream_search(streamed)
            .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
        faults.refuse(search_rpc, tonic::Code::Unavailable);
        let asked = SearchRequest {
            field: "vector".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: query.clone(),
            k: K,
            allow_partial_results: Some(true),
            include_shard_stats: true,
            ..Default::default()
        };
        let partial = root.search(tonic::Request::new(asked)).await;
        faults.heal();
        let partial = partial.unwrap().into_inner();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{search_rpc}");
        let of_relay_b: Vec<_> = (partial.shard_stats.iter())
            .filter(|stats| stats.shard == 1)
            .map(|stats| (stats.stage, stats.status, stats.served_by_replica))
            .collect();
        // Relay B's primary answered the search, without one of its leaves.
        let dense = pipestream_search::pb::QueryStage::Dense as i32;
        let in_part = (dense, QueryStatus::Warn as i32, false);
        assert_eq!(of_relay_b, vec![in_part], "{search_rpc}");
        // The relay answers the probe, and its answer lacked a child.
        let not_well = (HealthStatus::Warn as i32, away);
        assert_eq!(standing(&root).await, vec![well, not_well], "{search_rpc}");
        let whole = search(&root, &query, true).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{search_rpc}");
        assert_eq!(standing(&root).await, vec![well, well], "{search_rpc}");
    }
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
            let root = CoordinatorServiceImpl::new(relays.clone())
                .with_stream_search(streamed)
                .with_vector_field("vector", pipestream_search::harness::TEST_MODEL);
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

#[tokio::test(start_paused = true)]
async fn a_child_whose_stream_breaks_after_its_whole_answer_stays_in_the_answer() {
    let (mut tree, leaves) = InProcessTree::with_leaves();
    let [(first, _), (second, _), (still_scanning, held), (child, faults)] = &leaves;
    let vector_field = |coordinator: CoordinatorServiceImpl| {
        coordinator.with_vector_field("vector", pipestream_search::harness::TEST_MODEL)
    };
    let a = tree.relay("a", tree.over(&[first, second]));
    // Relay B goes on without a child still scanning at its shard timeout.
    let b = vector_field(tree.over(&[still_scanning, child]));
    let b = tree.relay("b", b.with_limits(relay_limits()));
    let streamed =
        |children: &[&String]| vector_field(tree.over(children)).with_stream_search(true);
    let query = unit_vectors(1, DIM, 0x0C0D_E002);
    let three = streamed(&[first, second, child]);
    let want = after(0, search(&three, &query, true)).await.unwrap();

    // The child's stream fails once its whole answer is in, while the
    // other child of relay B still scans.
    faults.fail_at_end("StreamSearch", tonic::Code::Unavailable);
    held.hang("StreamSearch");
    let root = streamed(&[&a, &b]);
    let partial = after(RELAY_TIMEOUT_MS, search(&root, &query, true)).await;
    faults.heal();
    held.heal();
    let partial = partial.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(bits(&partial.hits), bits(&want.hits));
    let coverage = leaves_counted(3, 1).map(|counted| QueryCoverage {
        timed_out: true,
        ..counted
    });
    assert_eq!(partial.coverage, coverage);
    let [issue] = partial.issues.as_slice() else {
        panic!("{:?}", partial.issues);
    };
    let said = (issue.reason, issue.shard, issue.target.as_str());
    let timed_out = QueryIssueReason::ShardTimeout as i32;
    assert_eq!(said, (timed_out, Some(1), still_scanning.as_str()));
}
