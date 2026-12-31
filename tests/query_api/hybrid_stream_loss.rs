//! A shard lost while a hybrid's vector leg streams beside the lexical
//! calls: whichever of its two calls fails, and whenever, the shard is out
//! of both legs. The others answer again without the floor its rows had
//! raised, so the answer is the one a coordinator that does not stream
//! gives without that shard. And a shard written to between its two calls.

use super::*;
use common::in_process_node::serve_in_process;
use pipestream_search::pb::{HybridHit, HybridSearchResponse, QueryIssueReason, QueryStatus};
use tonic::Code;

fn request(fleet: &FaultyFleet, mode: FusionMode, leg_k: u32) -> HybridSearchRequest {
    HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        text: "zebra".into(),
        vector: fleet.qvec.clone(),
        k: leg_k,
        legs: Some(HybridLegOptions {
            fusion_mode: mode as i32,
            leg_k,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn ask(
    coordinator: &CoordinatorServiceImpl,
    request: &HybridSearchRequest,
) -> Result<HybridSearchResponse, tonic::Status> {
    let answer = coordinator.hybrid_search(Request::new(request.clone()));
    Ok(answer.await?.into_inner())
}

/// A hit's row, shard, score bits and ranks.
type Told = (u64, u32, [u32; 3], [Option<u32>; 2]);

fn told(hits: &[HybridHit]) -> Vec<Told> {
    let told = |hit: &HybridHit| {
        let bits = [hit.fused_score, hit.vector_score, hit.bm25_score].map(f32::to_bits);
        (
            hit.doc_id,
            hit.shard,
            bits,
            [hit.vector_rank, hit.bm25_rank],
        )
    };
    hits.iter().map(told).collect()
}

/// A coordinator over the fleet's shards or, when `relayed`, over a relay
/// that stands before them. A shard names the rows its statistics counted, so
/// both calls read those. A relay names none, so a write between the calls
/// makes the search start again.
fn above(fleet: &FaultyFleet, relayed: bool, stream: bool) -> CoordinatorServiceImpl {
    let shards = fleet.coordinator().with_stream_search(stream);
    if !relayed {
        return shards;
    }
    let relay = pipestream_search::relay::RelayService::new(std::sync::Arc::new(shards));
    let relay = relay.into_server(pipestream_search::MAX_MESSAGE_BYTES);
    let (link, _task) = serve_in_process(relay);
    CoordinatorServiceImpl::new(vec!["in-process://relay".into()])
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_link("in-process://relay", link)
        .with_stream_search(stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_to_either_call_leaves_both_legs() {
    let fleet = FaultyFleet::start().await;
    let unary = fleet.coordinator().with_stream_search(false);
    let streams = [fleet.coordinator(), fleet.replicated()].map(|c| c.with_stream_search(true));
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        for leg_k in [2, 8] {
            let request = request(&fleet, mode, leg_k);
            let well = ask(&unary, &request).await.unwrap();
            fleet.faults.refuse("ShardLegs", Code::Unavailable);
            let want = ask(&unary, &request).await.unwrap();
            fleet.faults.heal();
            assert!(!want.hits.is_empty());
            assert!(want.hits.iter().all(|hit| hit.shard == 0));
            for (coordinator, replicated) in streams.iter().zip([false, true]) {
                let got = ask(coordinator, &request).await.unwrap();
                assert_eq!(got.status, QueryStatus::Success as i32);
                assert_eq!(told(&got.hits), told(&well.hits), "{mode:?} {leg_k}");
                for case in ["stream refused", "stream fails after rows", "legs refused"] {
                    match case {
                        "stream refused" => fleet.faults.refuse("StreamSearch", Code::Unavailable),
                        "legs refused" => fleet.faults.refuse("ShardLegs", Code::Unavailable),
                        _ => fleet.faults.fail_after_rows(Code::Unavailable),
                    }
                    let got = ask(coordinator, &request).await.unwrap();
                    fleet.faults.heal();
                    let case = format!("{mode:?} {leg_k} {case}");
                    assert_eq!(got.status, QueryStatus::Warn as i32, "{case}");
                    if replicated {
                        // Each copy numbers its rows on its own, so no call is
                        // answered by the replica alone: all of them are.
                        assert_eq!(got.coverage, coverage(2, 2, 0), "{case}");
                        assert_eq!(told(&got.hits), told(&well.hits), "{case}");
                        let over = QueryIssueReason::StartedOver;
                        let over = got.issues.iter().any(|issue| issue.reason() == over);
                        assert!(over, "{case}: {:?}", got.issues);
                        continue;
                    }
                    assert_eq!(got.coverage, coverage(2, 1, 1), "{case}");
                    assert_eq!(told(&got.hits), told(&want.hits), "{case}");
                    let [issue] = got.issues.as_slice() else {
                        panic!("{case}: {:?}", got.issues);
                    };
                    let lost = QueryIssueReason::ShardUnavailable as i32;
                    assert_eq!((issue.reason, issue.shard), (lost, Some(1)), "{case}");
                    assert_eq!(issue.target, fleet.primary, "{case}");
                    assert_eq!(issue.rows_retained, 0, "{case}");
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_leg_that_fails_is_an_error_where_no_partial_answer_is_taken() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator().with_stream_search(true);
    let strict = HybridSearchRequest {
        allow_partial_results: Some(false),
        ..request(&fleet, FusionMode::GlobalRank, 8)
    };
    fleet.faults.refuse("StreamSearch", Code::Unavailable);
    let error = ask(&coordinator, &strict).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    // An error no request takes an answer without.
    let lenient = request(&fleet, FusionMode::GlobalRank, 8);
    fleet.faults.refuse("StreamSearch", Code::InvalidArgument);
    let error = ask(&coordinator, &lenient).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
}

/// Whether the shards walk a graph is asked with the vector rows, before the
/// first hybrid search takes a transport, so a coordinator that streams no
/// walks streams the vector leg of that one too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_hybrid_search_of_a_coordinator_streams_its_full_scan() {
    let fleet = FaultyFleet::start().await;
    let request = request(&fleet, FusionMode::GlobalRank, 8);
    let fresh = || fleet.coordinator().with_stream_hnsw(false);
    let unary = fresh().with_stream_search(false);
    let want = ask(&unary, &request).await.unwrap();
    assert_eq!(fleet.faults.calls("StreamSearch"), 0);
    let streaming = fresh().with_stream_search(true);
    for search in 1..=2 {
        let got = ask(&streaming, &request).await.unwrap();
        assert_eq!(told(&got.hits), told(&want.hits));
        assert_eq!(fleet.faults.calls("StreamSearch"), search);
    }
}

/// The call of a shard's two that a write comes before, and whether a relay
/// stands between.
const HELD_UP: [(&str, bool); 4] = [
    ("StreamSearch", false),
    ("ShardLegs", false),
    ("StreamSearch", true),
    ("ShardLegs", true),
];

/// A row deleted between a shard's two calls would be in one leg of the
/// answer and not in the other. Whichever call came first, the search answers
/// as one that ended before the delete or, always over a relay, as one that
/// began after it.
#[tokio::test(start_paused = true)]
async fn a_row_deleted_between_the_two_calls_is_in_both_legs_or_neither() {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        for (held_up, relayed) in HELD_UP {
            let fleet = FaultyFleet::start().await;
            let request = request(&fleet, mode, 8);
            let coordinator = above(&fleet, relayed, true);
            let before = ask(&coordinator, &request).await.unwrap();
            let both = |hit: &&HybridHit| {
                hit.doc_id >= SHARD_DOCS as u64
                    && hit.vector_rank.is_some()
                    && hit.bm25_rank.is_some()
            };
            let row = before.hits.iter().find(both).expect("a row of both legs");
            let row = row.doc_id;
            let late = super::round_trips::delete_a_row(&fleet, row);
            fleet.faults.change_after(held_up, 0, late);
            let got = ask(&coordinator, &request).await.unwrap();
            assert!(fleet.faults.changed(), "{held_up}");
            let unary = above(&fleet, relayed, false);
            let want = ask(&unary, &request).await.unwrap();
            assert!(want.hits.iter().all(|hit| hit.doc_id != row));
            let as_before = !relayed && told(&got.hits) == told(&before.hits);
            assert!(
                as_before || told(&got.hits) == told(&want.hits),
                "{mode:?} {held_up} {relayed}: {:?}",
                got.hits
            );
        }
    }
}

/// Over a relay, a search fetches stale statistics again once. One whose vector leg
/// streams and that a write spoils after that asks for both legs in one
/// call, and has to fetch them again for it: the statistics it holds are
/// older than the write.
#[tokio::test(start_paused = true)]
async fn a_search_whose_every_streamed_round_meets_a_write_is_still_answered() {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        for held_up in ["StreamSearch", "ShardLegs"] {
            let fleet = FaultyFleet::start().await;
            let request = request(&fleet, mode, 8);
            let coordinator = above(&fleet, true, true);
            ask(&coordinator, &request).await.unwrap();
            // The statistics the coordinator holds are stale from here on.
            let row = SHARD_DOCS as u64;
            super::round_trips::delete_a_row(&fleet, row).await;
            // Once it asks for new ones, the next round is held up.
            let faults = fleet.faults.clone();
            let next = super::round_trips::delete_a_row(&fleet, row + 1);
            fleet.faults.change_after("TermStats", 0, async move {
                faults.change_after(held_up, 0, next);
            });
            let got = ask(&coordinator, &request).await.unwrap();
            assert!(fleet.faults.changed(), "{held_up}");
            let unary = above(&fleet, true, false);
            let want = ask(&unary, &request).await.unwrap();
            assert!(want
                .hits
                .iter()
                .all(|hit| hit.doc_id > row + 1 || hit.doc_id < row));
            assert_eq!(told(&got.hits), told(&want.hits), "{mode:?} {held_up}");
        }
    }
}

/// Over a relay, the one call that follows a write starts with new statistics and has the
/// two tries of any search, also when the streamed rounds had used theirs up:
/// a second write before it goes out is survived.
#[tokio::test(start_paused = true)]
async fn the_call_after_a_write_survives_one_more() {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let fleet = FaultyFleet::start().await;
        let request = request(&fleet, mode, 8);
        let coordinator = above(&fleet, true, true);
        ask(&coordinator, &request).await.unwrap();
        // The statistics the coordinator holds are stale from here on.
        let row = SHARD_DOCS as u64;
        super::round_trips::delete_a_row(&fleet, row).await;
        let first = super::round_trips::delete_a_row(&fleet, row + 1);
        let second = super::round_trips::delete_a_row(&fleet, row + 2);
        let [streams, writes, calls] = [(); 3].map(|()| fleet.faults.clone());
        // The first write spoils the streamed round with the new ones. The
        // second lands when they are fetched once more and the one call is
        // on its way.
        fleet.faults.change_after("TermStats", 0, async move {
            streams.change_after("StreamSearch", 0, async move {
                first.await;
                writes.change_after("TermStats", 0, async move {
                    calls.change_after("ShardLegs", 0, second);
                });
            });
        });
        let got = ask(&coordinator, &request).await.unwrap();
        assert!(fleet.faults.changed(), "{mode:?}: both writes were made");
        let unary = above(&fleet, true, false);
        let want = ask(&unary, &request).await.unwrap();
        assert_eq!(told(&got.hits), told(&want.hits), "{mode:?}");
    }
}

/// A row added between a shard's two calls is in both legs or in neither.
#[tokio::test(start_paused = true)]
async fn a_row_added_between_the_two_calls_is_in_both_legs_or_neither() {
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        for (held_up, relayed) in HELD_UP {
            let fleet = FaultyFleet::start().await;
            let request = request(&fleet, mode, 8);
            let coordinator = above(&fleet, relayed, true);
            let before = ask(&coordinator, &request).await.unwrap();
            let (mut node, vector) = (fleet.steady_link(), fleet.qvec.clone());
            fleet.faults.change_after(held_up, 0, async move {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                let row = tokio_stream::iter([fleet_document(100_000, false)]);
                node.add_documents(row).await.unwrap();
                let model = pipestream_search::harness::TEST_MODEL;
                let vector = AddVectorsRequest::vectors_only(vector, DIM as u32, model);
                pipestream_search::harness::add_vectors(&node, tokio_stream::iter([vector]))
                    .await
                    .unwrap();
            });
            let got = ask(&coordinator, &request).await.unwrap();
            assert!(fleet.faults.changed(), "{held_up}");
            let unary = above(&fleet, relayed, false);
            let want = ask(&unary, &request).await.unwrap();
            let as_before = !relayed && told(&got.hits) == told(&before.hits);
            assert!(
                as_before || told(&got.hits) == told(&want.hits),
                "{mode:?} {held_up} {relayed}: {:?}",
                got.hits
            );
        }
    }
}
