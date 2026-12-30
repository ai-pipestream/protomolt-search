//! A node below a relay that dies in the middle of a query: the answer goes
//! on without that node alone, as it does when the coordinator asks the
//! nodes itself.

use super::*;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    BoostQuery, DeleteDocumentsRequest, ExpandParentsRequest, FetchValuesRequest,
    GetVectorBackendRequest, LineageField, NamedProjection, QueryStatus, ResolveParentsRequest,
    TermStatsRequest, VectorRescoreRequest,
};
use shard_loss::Fleet;

/// The requests whose selection is one vector scan, with every read that
/// can follow it.
fn asks(qvec: &[f32]) -> Vec<(&'static str, QueryRequest)> {
    let order = Some(DocumentChunkOrder::Score);
    let documents = shard_loss::request("dense", qvec, 8, order, true);
    let collapsed = shard_loss::request("dense", qvec, 8, None, true);
    let rows = QueryRequest {
        collapse: None,
        projections: vec![NamedProjection {
            name: "year".into(),
            expression: "year".into(),
        }],
        ..collapsed.clone()
    };
    let boost = search_query::Query::Lexical(LexicalQuery {
        text: "zebra".into(),
        ..Default::default()
    });
    let boosted = QueryRequest {
        selection_k: ROWS as u32,
        boosts: vec![BoostQuery {
            query: Some(SearchQuery {
                id: "b".into(),
                query: Some(boost),
            }),
            ..Default::default()
        }],
        ..rows.clone()
    };
    vec![
        ("rows", rows),
        ("boosted", boosted),
        ("collapse", collapsed),
        ("documents", documents),
    ]
}

fn root_over(fleet: &Fleet, shards: &[String]) -> CoordinatorServiceImpl {
    CoordinatorServiceImpl::new(shards.to_vec())
        .with_bm25(Some(fleet.analysis.clone()), Default::default())
}

/// `ask` with the node `lost` gone from its vector scan, the RPC `scan`, on.
async fn without(
    fleet: &Fleet,
    root: &CoordinatorServiceImpl,
    (lost, scan): (usize, &'static str),
    ask: &QueryRequest,
) -> Result<QueryResponse, tonic::Status> {
    fleet.faults[lost].go_down_at(scan, Code::Unavailable);
    let answer = query(root, ask.clone()).await;
    fleet.faults[lost].heal();
    answer
}

/// One request over every tree and with every node lost in turn, against the
/// same loss with the coordinator asking the nodes itself.
async fn lose_each_node(
    fleet: &Fleet,
    trees: &relay::Trees,
    (kind, ask): (&str, &QueryRequest),
    scan: &'static str,
) {
    let streamed = scan == "StreamSearch";
    let strict = QueryRequest {
        allow_partial_results: Some(false),
        ..ask.clone()
    };
    let nodes = fleet.coordinator.clone().with_stream_search(streamed);
    for lost in (0..SHARDS).map(|shard| (shard, scan)) {
        let flat = without(fleet, &nodes, lost, ask).await.unwrap();
        assert_eq!(flat.status, QueryStatus::Warn as i32);
        for (tree, shards) in &trees.roots {
            let told = format!("{kind} {tree} lost {lost:?}");
            let root = root_over(fleet, shards).with_stream_search(streamed);
            let whole = query(&root, ask.clone()).await.unwrap();
            assert_eq!(whole.status, QueryStatus::Success as i32, "{told}");
            let answer = without(fleet, &root, lost, ask)
                .await
                .unwrap_or_else(|status| panic!("{told}: {status:?}"));
            assert_eq!(answer.coverage, flat.coverage, "{told}");
            assert_eq!(answer.status, flat.status, "{told}");
            assert_eq!(answer.hits, flat.hits, "{told}");
            assert_eq!(answer.groups, flat.groups, "{told}");
            assert_eq!(answer.issues.len(), 1, "{told}: {:?}", answer.issues);
            let refused = without(fleet, &root, lost, &strict).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable, "{told}: {refused}");
            // What the partial query left out is back for the next one.
            let healed = query(&root, ask.clone()).await.unwrap();
            assert_eq!(healed.hits, whole.hits, "{told}");
            assert_eq!(healed.coverage, whole.coverage, "{told}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_dies_below_a_relay_costs_the_answer_that_node_alone() {
    let fleet = shard_loss::fleet().await;
    let trees = relay::trees(&fleet.addrs).await;
    for (kind, ask) in asks(&fleet.qvec) {
        for scan in ["SearchShard", "StreamSearch"] {
            lose_each_node(&fleet, &trees, (kind, &ask), scan).await;
        }
    }
}

/// The nodes still asked are held to the version the query pinned, whatever
/// the relay left out: a node reads the rows of that version, and one below a
/// relay, which names none, refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_on_a_node_still_asked_never_mixes_two_states() {
    let fleet = shard_loss::fleet().await;
    let (_, collapse) = asks(&fleet.qvec).remove(2);
    let trees = relay::trees(&fleet.addrs).await;
    let (_, two_levels) = &trees.roots[1];
    let (dead, asked) = (1, 0);
    let mut writer = NodeServiceClient::connect(fleet.addrs[asked].clone())
        .await
        .unwrap();
    let mut answers = [Ok(false), Ok(false)];
    let roots = [
        (5, fleet.coordinator.clone()),
        (10, root_over(&fleet, two_levels)),
    ];
    for (answer, (row, root)) in answers.iter_mut().zip(roots) {
        let ask = collapse.clone();
        fleet.faults[dead].go_down_at("StreamSearch", Code::Unavailable);
        let quiet = query(&root, ask.clone()).await.unwrap();
        fleet.faults[dead].heal();
        assert!(quiet.hits.iter().any(|hit| hit.doc_id == row), "{quiet:?}");
        let seen = fleet.faults[asked].calls("ResolveParents");
        fleet.faults[asked].hold("ResolveParents");
        fleet.faults[dead].go_down_at("StreamSearch", Code::Unavailable);
        let running = tokio::spawn(async move { query(&root, ask).await });
        fleet.faults[asked]
            .wait_for_calls("ResolveParents", seen + 1)
            .await;
        let gone = DeleteDocumentsRequest {
            doc_ids: vec![row],
            ..Default::default()
        };
        writer.delete_documents(gone).await.unwrap();
        fleet.faults[asked].heal();
        let read = running.await.unwrap();
        fleet.faults[dead].heal();
        *answer = read.map(|read| read.hits == quiet.hits);
    }
    let answers = answers.map(|answer| answer.map_err(|status| status.code()));
    assert_eq!(answers, [Ok(true), Err(Code::FailedPrecondition)]);
}

/// Refused: a list without a version to stand for the child or a version
/// without a list. A list that leaves no child is answered as when none of them
/// answers: the relay is lost, and the search may go on without it.
async fn refuses_a_list_it_cannot_answer_under(
    relay: &mut NodeServiceClient<tonic::transport::Channel>,
    everyone: &[String],
    lineage: &ResolveParentsRequest,
    without: &TermStatsRequest,
) {
    let unclaimed = ResolveParentsRequest {
        expected_stats_epoch: 0,
        expected_stats_incarnation: Vec::new(),
        ..lineage.clone()
    };
    let everyone = ResolveParentsRequest {
        left_out: everyone.to_vec(),
        ..lineage.clone()
    };
    for (bad, code) in [
        (unclaimed, Code::InvalidArgument),
        (everyone, Code::Unavailable),
    ] {
        let refused = relay.resolve_parents(bad).await.unwrap_err();
        assert_eq!(refused.code(), code, "{refused}");
    }
    let unnamed = TermStatsRequest {
        left_out: Vec::new(),
        ..without.clone()
    };
    let refused = relay.term_stats(unnamed).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused}");
    // A first read may name one before it holds a version.
    let first = TermStatsRequest {
        expected_stats_epoch: 0,
        expected_stats_incarnation: Vec::new(),
        ..without.clone()
    };
    let version = relay.term_stats(first).await.unwrap().into_inner();
    assert_ne!(version.stats_epoch, without.expected_stats_epoch);
}

/// A relay's version while it leaves a dead child out: the one it had with
/// the child, until another child changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_answers_under_its_version_without_a_child_it_is_told_to_leave_out() {
    let fleet = shard_loss::fleet().await;
    let (addr, _task) = relay::relay_over(&[&fleet.addrs[0], &fleet.addrs[1]]).await;
    let mut relay = NodeServiceClient::connect(addr).await.unwrap();
    let probe = TermStatsRequest {
        version_only: true,
        ..Default::default()
    };
    let held = relay.term_stats(probe.clone()).await.unwrap().into_inner();
    fleet.faults[1].take_down(Code::Unavailable);
    assert!(relay.term_stats(probe.clone()).await.is_err());
    let left_out = vec![fleet.addrs[1].clone()];
    let without = TermStatsRequest {
        left_out: left_out.clone(),
        expected_stats_epoch: held.stats_epoch,
        expected_stats_incarnation: held.stats_incarnation.clone(),
        ..probe.clone()
    };
    let read = relay
        .term_stats(without.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.stats_epoch, held.stats_epoch);
    assert_eq!(read.stats_incarnation, held.stats_incarnation);

    let lineage = ResolveParentsRequest {
        doc_ids: vec![13, 1, 30, 0],
        fields: vec![LineageField::ParentId as i32],
        expected_stats_epoch: held.stats_epoch,
        expected_stats_incarnation: held.stats_incarnation.clone(),
        left_out: left_out.clone(),
        ..Default::default()
    };
    let read = relay
        .resolve_parents(lineage.clone())
        .await
        .unwrap()
        .into_inner();
    let ids: Vec<u64> = read.parents.iter().map(|parent| parent.doc_id).collect();
    assert_eq!((ids, read.stats_epoch), (vec![1, 0], held.stats_epoch));

    refuses_a_list_it_cannot_answer_under(&mut relay, &fleet.addrs, &lineage, &without).await;

    let gone = DeleteDocumentsRequest {
        doc_ids: vec![4],
        ..Default::default()
    };
    NodeServiceClient::connect(fleet.addrs[0].clone())
        .await
        .unwrap()
        .delete_documents(gone)
        .await
        .unwrap();
    let moved = relay.term_stats(without).await.unwrap().into_inner();
    assert_ne!(moved.stats_epoch, held.stats_epoch);
    let stale = relay.resolve_parents(lineage).await.unwrap_err();
    assert_eq!(stale.code(), Code::FailedPrecondition, "{stale}");
}

/// The value, rescoring and expansion routes of a relay told to leave a dead
/// child out: the rows of the others, and none of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relays_reads_leave_out_the_rows_of_a_child_left_out() {
    let fleet = shard_loss::fleet().await;
    let nodes: Vec<&str> = fleet.addrs.iter().map(String::as_str).collect();
    let (addr, _task) = relay::relay_over(&nodes).await;
    let mut relay = NodeServiceClient::connect(addr).await.unwrap();
    let probe = TermStatsRequest {
        version_only: true,
        ..Default::default()
    };
    let held = relay.term_stats(probe).await.unwrap().into_inner();
    let (epoch, incarnation) = (held.stats_epoch, held.stats_incarnation);
    // The child in the middle, so its slots are a gap between the others'.
    fleet.faults[1].take_down(Code::Unavailable);
    let left_out = vec![fleet.addrs[1].clone()];
    let candidate_ids = vec![30, 14, 2];

    let fetch = FetchValuesRequest {
        candidate_ids: candidate_ids.clone(),
        include_identities: true,
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation.clone(),
        left_out: left_out.clone(),
        ..Default::default()
    };
    let fetched = relay.fetch_values(fetch).await.unwrap().into_inner();
    let mut ids: Vec<u64> = fetched.identities.iter().map(|row| row.doc_id).collect();
    ids.sort_unstable();
    assert_eq!((ids, fetched.stats_epoch), (vec![2, 30], epoch));

    let embedding = pipestream_search::harness::test_embedding(DIM).unwrap();
    let rescore = VectorRescoreRequest {
        vector: fleet.qvec.clone(),
        candidate_ids,
        field: "vector".into(),
        embedding_model: embedding.model,
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation.clone(),
        left_out: left_out.clone(),
        ..Default::default()
    };
    let rescored = relay.vector_rescore(rescore).await.unwrap().into_inner();
    let mut ids: Vec<u64> = rescored.hits.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    assert_eq!((ids, rescored.stats_epoch), (vec![2, 30], epoch));

    let expand = ExpandParentsRequest {
        parent_ids: vec![103],
        max_rows_per_parent: ROWS as u32,
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation,
        left_out,
        ..Default::default()
    };
    let expanded = relay.expand_parents(expand).await.unwrap().into_inner();
    let rows = expanded.parents.iter().flat_map(|parent| &parent.rows);
    let ids: Vec<u64> = rows.map(|row| row.doc_id).collect();
    assert_eq!((ids, expanded.stats_epoch), (vec![5, 29], epoch));
    assert_eq!(
        (expanded.slot_offset, expanded.document_slots),
        (0, ROWS as u64)
    );
}

/// What only some of a relay's children say of their vector backends is
/// true of no version of the relay, so the answer names none: a query would
/// take it for the pinned one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relays_vector_backend_names_no_version_while_a_child_is_left_out() {
    let fleet = shard_loss::fleet().await;
    let nodes: Vec<&str> = fleet.addrs.iter().map(String::as_str).collect();
    let (addr, _task) = relay::relay_over(&nodes).await;
    let mut relay = NodeServiceClient::connect(addr).await.unwrap();
    let whole = GetVectorBackendRequest::default();
    let whole = relay.get_vector_backend(whole).await.unwrap().into_inner();
    assert_ne!(whole.read_epoch, 0);
    assert!(!whole.read_incarnation.is_empty());
    assert_eq!(whole.num_vectors, ROWS as u64);

    fleet.faults[1].take_down(Code::Unavailable);
    let without = GetVectorBackendRequest {
        left_out: vec![fleet.addrs[1].clone()],
        ..Default::default()
    };
    let part = relay
        .get_vector_backend(without)
        .await
        .unwrap()
        .into_inner();
    assert_eq!((part.read_epoch, part.read_incarnation), (0, Vec::new()));
    assert!(part.num_vectors < whole.num_vectors);
}
