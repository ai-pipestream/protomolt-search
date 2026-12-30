//! The clustered vector backend beside reads of the shards that stream: a
//! shard whose rows the backend knows under other ids is refused, or left
//! out, on the streamed route as it is on the one-reply route.

use super::clustered_generation::compact_shard_0_after;
use super::clustered_loss::clustered_backend;
use super::*;
use pipestream_search::pb::{HybridSearchResponse, QueryStatus};

/// The fleet over the clustered backend, reading its shards by streams or by
/// one reply each.
async fn by_route(fleet: &FaultyFleet, streamed: bool) -> CoordinatorServiceImpl {
    let coordinator = fleet.over(clustered_backend().await).await;
    coordinator
        .with_stream_search(streamed)
        .with_bm25_stream(streamed)
}

/// Fail unless `fleet`'s shards were read by the route asked for: `rpcs`
/// names the call of the one-reply route and that of the streamed one.
fn assert_route(fleet: &FaultyFleet, rpcs: [&str; 2], streamed: bool) {
    let calls = rpcs.map(|rpc| fleet.shard_0_calls.calls(rpc) > 0);
    assert_eq!(calls, [!streamed, streamed], "{rpcs:?}");
}

/// A selection the shards read themselves, and the calls that read it.
fn selections(fleet: &FaultyFleet) -> [(SelectionQuery, [&'static str; 2]); 2] {
    let exact = common::dense_selection(
        "vec",
        fleet.qvec.clone(),
        DenseExecutionMode::Exhaustive as i32,
        DensePrecisionRequest::Fp32 as i32,
    );
    [
        (exact, ["SearchShard", "StreamSearch"]),
        (
            lexical_leaf("words", "zebra"),
            ["Bm25Query", "Bm25QueryStream"],
        ),
    ]
}

/// `selection`, with a vector boost that the backend scores.
fn boosted(fleet: &FaultyFleet, selection: SelectionQuery) -> QueryRequest {
    QueryRequest {
        k: N_DOCS as u32,
        selection: Some(selection),
        boosts: vec![common::dense_boost(
            "boost",
            "vector",
            fleet.qvec.clone(),
            0,
        )],
        ..Default::default()
    }
}

/// Shard 0 packs its rows after it gave them to the selection and before the
/// backend is asked to score them, or after that and before the answer goes
/// out. The backend's scores would stand beside other rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_routes_refuse_a_boost_for_rows_numbered_anew_under_it() {
    for which in 0..2 {
        for checks_passed in 0..2 {
            let mut told = Vec::new();
            for streamed in [false, true] {
                let fleet = FaultyFleet::start().await;
                let coordinator = by_route(&fleet, streamed).await;
                let (selection, rpcs) = selections(&fleet)[which].clone();
                let request = boosted(&fleet, selection);
                let whole = query(&coordinator, request.clone()).await.unwrap();
                assert_eq!(whole.status, QueryStatus::Success as i32);
                assert!(whole.hits.iter().any(|hit| hit.doc_id < SHARD_DOCS as u64));
                assert_route(&fleet, rpcs, streamed);

                compact_shard_0_after(&fleet, "CheckBackendRows", checks_passed).await;
                let refused = query(&coordinator, request).await.unwrap_err();
                assert!(fleet.shard_0_calls.changed());
                told.push((rows(&whole), refused.code(), refused.message().to_string()));
            }
            assert_eq!(told[0], told[1]);
        }
    }
}

/// What a hybrid search says when shard 0 packs its rows as the shard is asked
/// about them once more after `passed` answers, and what the next one says.
/// `None` when the shard was not asked that often.
async fn hybrid_with_a_compaction(
    streamed: bool,
    mode: FusionMode,
    passed: usize,
) -> Option<[Result<HybridSearchResponse, tonic::Status>; 2]> {
    let fleet = FaultyFleet::start().await;
    let coordinator = by_route(&fleet, streamed).await;
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet.qvec.clone(),
        text: "zebra".into(),
        k: N_DOCS as u32,
        legs: Some(HybridLegOptions {
            leg_k: N_DOCS as u32,
            fusion_mode: mode as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    compact_shard_0_after(&fleet, "CheckBackendRows", passed).await;
    let overtaken = coordinator.hybrid_search(Request::new(request.clone()));
    let overtaken = overtaken.await.map(tonic::Response::into_inner);
    if !fleet.shard_0_calls.changed() {
        assert_eq!(overtaken.unwrap().status, QueryStatus::Success as i32);
        return None;
    }
    let after = coordinator.hybrid_search(Request::new(request)).await;
    Some([overtaken, after.map(tonic::Response::into_inner)])
}

/// The rows of an answer that goes on without shard 0.
fn rows_of_shard_1(answer: &HybridSearchResponse) -> Vec<(u64, u32)> {
    assert_eq!(answer.status, QueryStatus::Warn as i32);
    let rows = answer.hits.iter();
    let rows: Vec<_> = rows
        .map(|hit| (hit.doc_id, hit.fused_score.to_bits()))
        .collect();
    assert!(!rows.is_empty() && rows.iter().all(|(id, _)| *id >= SHARD_DOCS as u64));
    rows
}

/// Shard 0 packs its rows at each point where a hybrid search asks about
/// them. Before the backend answers, the shard is left out of both legs;
/// after that, the search is refused. No answer has a row of the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_routes_leave_a_renumbered_shard_out_of_a_hybrid_search() {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let mut told = Vec::new();
        for streamed in [false, true] {
            let mut outcomes = Vec::new();
            for passed in 0.. {
                let answers = hybrid_with_a_compaction(streamed, mode, passed).await;
                let Some([overtaken, after]) = answers else {
                    break;
                };
                let after = rows_of_shard_1(&after.unwrap());
                outcomes.push(match overtaken {
                    Ok(answer) => {
                        assert_eq!(rows_of_shard_1(&answer), after);
                        None
                    }
                    Err(refused) => {
                        assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
                        let named = "shard 0 changed while this search read it";
                        assert!(refused.message().contains(named), "{refused}");
                        Some(after)
                    }
                });
            }
            assert!(outcomes.first().is_some_and(Option::is_none));
            assert!(outcomes.last().is_some_and(Option::is_some));
            told.push(outcomes);
        }
        assert_eq!(told[0], told[1], "{mode:?}");
    }
}
