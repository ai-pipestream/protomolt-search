//! A shard lost late in a request: after its floor reached the other
//! shards, after its rows were merged into the answer, or as the last
//! shard the request still had.

use super::*;
use pipestream_search::pb::QueryStatus;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_shards_floor_costs_a_second_pass_only_when_it_could_cost_a_top_row() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_stream_search(false);
    let request = |k| QueryRequest {
        k,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        ..Default::default()
    };
    let asked = || fleet.shard_0_calls.calls("SearchShard");
    let whole = query(&coordinator, request(N_DOCS as u32)).await.unwrap();
    let of_shard_0: Vec<(u64, u32)> = rows(&whole)
        .into_iter()
        .filter(|(id, _)| *id < SHARD_DOCS as u64)
        .collect();
    assert_eq!(of_shard_0.len(), SHARD_DOCS);
    let score = |rank: usize| f32::from_bits(of_shard_0[rank].1);
    let over_second = score(1).next_up();
    assert!(score(1) > score(2), "shard 0's rows score apart");
    assert!(score(0) > over_second, "shard 0's first row tops the floor");
    let before = asked();
    query(&coordinator, request(2)).await.unwrap();
    let one_pass = asked() - before;
    assert!(one_pass > 0, "a dense query searches shard 0");

    // Shard 0 holds two rows above its third row's score, so nothing it
    // pruned under a floor there could have been among the best two. Above
    // its second row's score it holds only one, and the second could have
    // been pruned. That floor is not the second row's score itself: shard 0
    // publishes that score as its own floor, a floor equal to the shared one
    // raises nothing, and the pass would turn on which of the two reached
    // the coordinator first.
    let refused = tonic::Code::Unavailable;
    for (floor, passes) in [(score(2), 1), (over_second, 2)] {
        let before = asked();
        fleet
            .faults
            .floor_then_refuse(floor, refused, &fleet.shard_0_calls, before + 1);
        let partial = query(&coordinator, request(2)).await.unwrap();
        fleet.faults.heal();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "floor {floor}");
        assert_eq!(rows(&partial), of_shard_0[..2], "floor {floor}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "floor {floor}");
        assert_eq!(asked() - before, passes * one_pass, "floor {floor}");
    }
}

/// A hybrid search over the whole fleet, boosted by a term every other
/// document holds.
fn boosted_hybrid(fleet: &FaultyFleet) -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: 8,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::GlobalRank as i32,
            leg_k: 8,
            ..Default::default()
        }),
        boost: Some(BoostRescore {
            text: "plain".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hybrid_boost_scores_the_rows_left_by_a_shard_lost_in_the_hybrid_call() {
    let fleet = FaultyFleet::start().await;
    fleet.faults.refuse("ShardLegs", tonic::Code::Unavailable);
    let partial = fleet
        .coordinator()
        .hybrid_search(Request::new(boosted_hybrid(&fleet)))
        .await;
    fleet.faults.heal();
    let partial = partial.unwrap().into_inner();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.coverage, coverage(2, 1, 1));
    assert!(partial.hits.iter().all(|hit| hit.shard == 0));
    let scored = partial.hits.iter().filter(|hit| hit.boost_score > 0.0);
    let mut scored: Vec<u64> = scored.map(|hit| hit.doc_id).collect();
    scored.sort_unstable();
    assert_eq!(scored, [1, 3], "the rows of shard 0 that hold the term");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_fails_a_boost_call_once_its_rows_are_merged_is_left_out_of_another_run() {
    let fleet = FaultyFleet::start().await;
    // Each query runs on a coordinator of its own, whose statistics cache
    // is empty: every one makes the same calls.
    let ask = |allow_partial_results| {
        let request = HybridSearchRequest {
            allow_partial_results,
            ..boosted_hybrid(&fleet)
        };
        let coordinator = fleet.coordinator();
        async move {
            let answer = coordinator.hybrid_search(Request::new(request)).await;
            answer.map(|response| response.into_inner())
        }
    };
    let calls = |rpc: &str| fleet.faults.calls(rpc);
    let statistics_before = calls("TermStats");
    let whole = ask(None).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    assert!(whole.hits.iter().any(|hit| hit.shard == 1));
    let statistics = calls("TermStats") - statistics_before;
    assert!(statistics >= 2, "the query's statistics, then the boost's");

    fleet.faults.take_down(tonic::Code::Unavailable);
    let never_there = ask(None).await.unwrap();
    fleet.faults.heal();

    // The boost reads its own terms' statistics last, then scores its
    // window on the shards that own the rows.
    let refused = tonic::Code::Unavailable;
    for (rpc, answered) in [("TermStats", statistics - 1), ("Bm25Rescore", 0)] {
        let legs_before = calls("ShardLegs");
        fleet.faults.refuse_after(rpc, answered, refused);
        let error = ask(Some(false)).await.expect_err("it wants every shard");
        fleet.faults.heal();
        assert_eq!(
            calls("ShardLegs"),
            legs_before + 1,
            "{rpc}: the shard had answered the hybrid call"
        );
        assert_eq!(error.code(), refused, "{rpc}: {error}");
        let detail = format!("{rpc} refused by the test");
        assert!(error.message().contains(&detail), "{rpc}: {error}");

        fleet.faults.refuse_after(rpc, answered, refused);
        let partial = ask(None).await.unwrap();
        fleet.faults.heal();
        let legs = calls("ShardLegs") - legs_before;
        assert_eq!(legs, 2, "{rpc}: the next run does not ask the shard");
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{rpc}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{rpc}");
        assert_eq!(partial.hits, never_there.hits, "{rpc}");
    }
}

/// A dense query over the whole fleet with one boost.
fn boosted(fleet: &FaultyFleet, boost: search_query::Query) -> QueryRequest {
    QueryRequest {
        k: N_DOCS as u32,
        selection: Some(dense_leaf("vec", &fleet.qvec)),
        boosts: vec![BoostQuery {
            query: Some(SearchQuery {
                id: "boost".into(),
                query: Some(boost),
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A boost by a term every other document holds.
fn lexical_boost() -> search_query::Query {
    search_query::Query::Lexical(LexicalQuery {
        text: "plain".into(),
        ..Default::default()
    })
}

/// A boost by the fleet's query vector, which scores every document.
fn dense_boost(fleet: &FaultyFleet) -> search_query::Query {
    search_query::Query::Dense(DenseQuery {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet.qvec.clone(),
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_boost_scores_the_rows_of_the_shards_a_query_still_has() {
    let fleet = FaultyFleet::start().await;
    for (name, boost, scored) in [
        ("lexical", lexical_boost(), SHARD_DOCS / 2),
        ("dense", dense_boost(&fleet), SHARD_DOCS),
    ] {
        let request = boosted(&fleet, boost);
        let whole = query(&fleet.coordinator(), request.clone()).await.unwrap();
        assert_eq!(whole.status, QueryStatus::Success as i32, "{name}");
        assert_eq!(whole.hits.len(), N_DOCS, "{name}");

        // Shard 1 is gone before the query starts, so the answer the boost
        // scores holds none of its rows.
        fleet.faults.take_down(tonic::Code::Unavailable);
        let partial = query(&fleet.coordinator(), request).await.unwrap();
        fleet.faults.heal();
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{name}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{name}");
        let mut ids: Vec<u64> = partial.hits.iter().map(|hit| hit.doc_id).collect();
        ids.sort_unstable();
        let of_shard_0: Vec<u64> = (0..SHARD_DOCS as u64).collect();
        assert_eq!(ids, of_shard_0, "{name}");
        let by_the_boost = partial
            .hits
            .iter()
            .filter(|hit| hit.matched.iter().any(|id| id == "boost"));
        assert_eq!(by_the_boost.count(), scored, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_fails_a_boost_signal_of_a_query_is_left_out_of_another_run() {
    let fleet = FaultyFleet::start().await;
    let searched = || fleet.faults.calls("StreamSearch");
    // A query reads each shard's version before it searches, and that is
    // its first statistics call; the lexical boost's own comes next.
    let refused = tonic::Code::ResourceExhausted;
    for (boost, rpc, answered) in [
        (lexical_boost(), "TermStats", 1),
        (lexical_boost(), "Bm25Rescore", 0),
        (dense_boost(&fleet), "VectorRescore", 0),
    ] {
        let before = searched();
        fleet.faults.refuse_after(rpc, answered, refused);
        let whole = QueryRequest {
            allow_partial_results: Some(false),
            ..boosted(&fleet, boost.clone())
        };
        let error = query(&fleet.coordinator(), whole)
            .await
            .expect_err("it wants every shard");
        fleet.faults.heal();
        assert!(searched() > before, "{rpc}: the shard answered the search");
        assert_eq!(error.code(), refused, "{rpc}: {error}");
        let detail = format!("{rpc} refused by the test");
        assert!(error.message().contains(&detail), "{rpc}: {error}");

        fleet.faults.refuse_after(rpc, answered, refused);
        let partial = query(&fleet.coordinator(), boosted(&fleet, boost.clone())).await;
        fleet.faults.heal();
        fleet.faults.take_down(tonic::Code::Unavailable);
        let never_there = query(&fleet.coordinator(), boosted(&fleet, boost)).await;
        fleet.faults.heal();
        let (partial, never_there) = (partial.unwrap(), never_there.unwrap());
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{rpc}");
        assert_eq!(partial.coverage, coverage(2, 1, 1), "{rpc}");
        assert_eq!(rows(&partial), rows(&never_there), "{rpc}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_search_with_no_shard_left_to_answer_fails_as_its_shards_did() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let ask = async |coordinator: &CoordinatorServiceImpl, request: SearchRequest| {
        coordinator
            .search(Request::new(request))
            .await
            .map(|response| response.into_inner())
    };
    let search = |request: SearchRequest| ask(&coordinator, request);
    let plain = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        k: 8,
        vector: fleet.qvec.clone(),
        ..Default::default()
    };
    let whole = search(plain.clone()).await.unwrap();
    assert_eq!(whole.status, QueryStatus::Success as i32);
    let nobody = "none of the 2 shards the query asked answered";

    let down = tonic::Code::Unavailable;
    fleet.shard_0_calls.take_down(down);
    fleet.faults.take_down(down);
    let filtered = SearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        filter: "year >= 0".into(),
        ..plain.clone()
    };
    let named_field = SearchRequest {
        field: "semantic".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        ..plain.clone()
    };
    for (name, request) in [
        ("plain", plain.clone()),
        ("filtered", filtered.clone()),
        ("named field", named_field),
    ] {
        let error = search(request).await.expect_err("no shard answers");
        assert_eq!(error.code(), down, "{name}: {error}");
        assert!(error.message().contains(nobody), "{name}: {error}");
    }
    fleet.shard_0_calls.heal();
    fleet.faults.heal();

    // Both shards answer every call but the search, so the pass starts
    // with two shards to ask and ends with no answer to keep.
    for scan in ["SearchShard", "StreamSearch"] {
        fleet.shard_0_calls.refuse(scan, down);
        fleet.faults.refuse(scan, down);
    }
    let error = search(filtered).await.expect_err("no shard answers");
    fleet.shard_0_calls.heal();
    fleet.faults.heal();
    assert_eq!(error.code(), down, "{error}");
    assert!(error.message().contains(nobody), "{error}");

    // The same with one answer per shard, in one pass with a floor out:
    // shard 0 fails at once and shard 1 once it has raised the floor.
    let one_answer = coordinator.clone().with_stream_search(false);
    let before = fleet.shard_0_calls.calls("SearchShard");
    fleet.shard_0_calls.refuse("SearchShard", down);
    fleet
        .faults
        .floor_then_refuse(f32::MAX, down, &fleet.shard_0_calls, before + 1);
    let error = ask(&one_answer, plain).await.expect_err("no shard answers");
    fleet.shard_0_calls.heal();
    fleet.faults.heal();
    assert_eq!(error.code(), down, "{error}");
    assert!(error.message().contains(nobody), "{error}");
}

/// The rows a lost shard sent before it broke off are in no answer, so the
/// text search is asked again without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_text_search_leaves_out_the_rows_a_shard_streamed_before_it_was_lost() {
    let fleet = FaultyFleet::start().await;
    let request = || QueryRequest {
        k: N_DOCS as u32,
        selection: Some(lexical_leaf("text", "zebra")),
        ..Default::default()
    };
    let coordinator = fleet.coordinator().with_bm25_stream(true);
    let whole = query(&coordinator, request()).await.unwrap();
    let (of_shard_0, of_shard_1): (Vec<_>, Vec<_>) = rows(&whole)
        .into_iter()
        .partition(|(id, _)| *id < SHARD_DOCS as u64);
    assert_eq!((of_shard_0.len(), of_shard_1.len()), (2, 2));

    let lost = tonic::Code::Unavailable;
    fleet.faults.bm25_rows_then_fail(lost);
    let before = fleet.faults.calls("Bm25QueryStream");
    let partial = query(&coordinator, request()).await;
    assert_eq!(fleet.faults.calls("Bm25QueryStream"), before + 1);
    fleet.faults.heal();
    let partial = partial.unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    assert_eq!(partial.coverage, coverage(2, 1, 1));
    assert_eq!(rows(&partial), of_shard_0);
}

/// With every shard gone no column is known. The answer says that none
/// answered, and does not call the caller's column misspelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_projection_with_every_shard_lost_is_no_mistake_of_the_caller() {
    let fleet = FaultyFleet::start().await;
    let alone = fleet.coordinator_of(&[&fleet.primary]);
    let exhaustive = DenseExecutionMode::Exhaustive as i32;
    let request = QueryRequest {
        k: 3,
        selection: Some(common::dense_selection(
            "vec",
            fleet.qvec.clone(),
            exhaustive,
            0,
        )),
        projections: vec![pipestream_search::pb::NamedProjection {
            name: "year".into(),
            expression: "year".into(),
        }],
        allow_partial_results: Some(true),
        ..Default::default()
    };
    for (streamed, scan) in [(false, "SearchShard"), (true, "StreamSearch")] {
        let alone = alone.clone().with_stream_search(streamed);
        let whole = query(&alone, request.clone()).await.unwrap();
        assert_eq!(whole.hits.len(), 3, "{scan}");
        fleet.faults.go_down_at(scan, tonic::Code::Unavailable);
        let lost = query(&alone, request.clone()).await;
        fleet.faults.heal();
        let lost = lost.unwrap_err();
        assert_eq!(lost.code(), tonic::Code::Unavailable, "{scan}: {lost}");
        assert!(lost.message().contains("none of the 1 shards"), "{lost}");
    }
}
