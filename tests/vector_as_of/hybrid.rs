//! Hybrid searches while one of their shards is written to.

use pipestream_search::harness;

use super::*;

/// A coordinator that has cached nothing, over the nodes of `fleet`.
pub(super) fn cold(fleet: &Fleet, streams: bool) -> CoordinatorServiceImpl {
    cold_over(&fleet.links, streams)
}

pub(super) fn cold_over(links: &[NodeLink], streams: bool) -> CoordinatorServiceImpl {
    let names = ["in-process://a", "in-process://b"];
    let coordinator = CoordinatorServiceImpl::new(names.map(String::from).to_vec())
        .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
        .with_stream_search(streams);
    let links = names.into_iter().zip(links);
    links.fold(coordinator, |coordinator, (name, link)| {
        coordinator.with_link(name, link.clone())
    })
}

pub(super) fn hybrid(fusion_mode: FusionMode) -> HybridSearchRequest {
    HybridSearchRequest {
        text: "row 5".into(),
        vector: target(),
        k: K,
        analysis: Some(body_spec()),
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        legs: Some(HybridLegOptions {
            fusion_mode: fusion_mode as i32,
            leg_k: 20,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Every mode, with the calls it makes under its statistics.
fn searches() -> Vec<(
    &'static str,
    bool,
    HybridSearchRequest,
    &'static [&'static str],
)> {
    let rrf = hybrid(FusionMode::GlobalRank);
    let red = HybridSearchRequest {
        filter: "color == 'red'".into(),
        ..rrf.clone()
    };
    let with_texts = HybridSearchRequest {
        include_rerank_candidate: true,
        ..rrf.clone()
    };
    let blend = hybrid(FusionMode::ScoreBlend);
    let apart: &[&str] = &["ShardLegs", "StreamSearch"];
    let decomposed: &[&str] = &["ShardLegs", "VectorRescore", "StreamSearch", "Bm25Rescore"];
    vec![
        ("ranks", false, rrf.clone(), &["ShardLegs"]),
        ("ranks, streamed", true, rrf, apart),
        ("ranks, filtered", false, red.clone(), &["ShardLegs"]),
        ("ranks, filtered, streamed", true, red, apart),
        ("ranks, with texts", true, with_texts, &["ShardLegs"]),
        ("blend, streamed", true, blend, apart),
        (
            "two levels",
            true,
            hybrid(FusionMode::TwoLevel),
            &["HybridShard"],
        ),
        (
            "decomposed",
            true,
            hybrid(FusionMode::Decomposed),
            decomposed,
        ),
        (
            "cascade",
            false,
            hybrid(FusionMode::Cascade),
            &["SearchShard", "Bm25Rescore"],
        ),
    ]
}

/// Every row of an answer, its scores as bits, and its text if it has one.
pub(super) type Answer = Vec<(u64, [u32; 4], Option<String>)>;

pub(super) async fn ask(
    service: &CoordinatorServiceImpl,
    search: &HybridSearchRequest,
) -> Result<Answer, Status> {
    let answer = service.hybrid_search(Request::new(search.clone()));
    let answer = answer.await?.into_inner();
    let text = |candidate: Option<RerankCandidatePayload>| candidate.map(|found| found.text);
    let fused = answer.hits.into_iter().map(|hit| {
        let scores = [
            hit.fused_score,
            hit.vector_score,
            hit.bm25_score,
            hit.boost_score,
        ];
        (hit.doc_id, scores, text(hit.rerank_candidate))
    });
    let ranked = answer.cascade_hits.into_iter().map(|hit| {
        let scores = [hit.vector_score, hit.bm25_score, 0.0, hit.boost_score];
        (hit.doc_id, scores, text(hit.rerank_candidate))
    });
    let rows = fused.chain(ranked);
    Ok(rows
        .map(|(row, scores, text)| (row, scores.map(f32::to_bits), text))
        .collect())
}

/// Every search is asked of a coordinator that has cached nothing, with shard
/// 0 written to right before each call it makes once it has the statistics.
#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_hybrid_search() {
    for (what, streams, search, calls) in searches() {
        let fleet = fleet().await;
        for &rpc in calls {
            let case = format!("{what}, a write before {rpc}");
            let expected = ask(&cold(&fleet, streams), &search).await.expect(&case);
            assert_eq!(expected.len(), K as usize, "{case}");
            let gone = expected.iter().find(|(row, ..)| *row < 1000);
            let write = overtake(fleet.nodes[0].clone(), gone.expect("a row of shard 0").0);
            fleet.faults[0].change_after(rpc, 0, write);
            let answer = ask(&cold(&fleet, streams), &search).await;
            assert!(fleet.faults[0].changed(), "{case}");
            assert_eq!(answer.expect(&case), expected, "{case}");
            if search.include_rerank_candidate {
                assert!(expected.iter().all(|(.., text)| text.is_some()), "{case}");
            }
            let now = ask(&cold(&fleet, streams), &search).await.unwrap();
            assert_ne!(now, expected, "{case}: the write is seen afterwards");
        }
    }
}

async fn delete_one(node: Arc<NodeServiceImpl>, row: u64) {
    delete(&node, vec![row]).await;
}

/// Under cached statistics the first call tells whether the shards still stand
/// where they were counted. A write before it is in the answer; one after it is
/// in the whole answer or in none of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_under_cached_statistics_answers_from_one_state() {
    for (what, streams, search, calls) in searches() {
        for &rpc in calls {
            let fleet = fleet().await;
            let coordinator = cold(&fleet, streams);
            let delete_best = |rows: &Answer| {
                let mut rows = rows.iter().map(|(row, ..)| *row);
                let best = rows.find(|row| *row < 1000).expect("a row of shard 0");
                delete_one(fleet.nodes[0].clone(), best)
            };
            let case = format!("{what}, a write before {rpc}");
            let before = ask(&coordinator, &search).await.unwrap();
            // One change: a round may end while a longer write runs.
            fleet.faults[0].change_after(rpc, 0, delete_best(&before));
            let answer = ask(&coordinator, &search).await.expect(&case);
            assert!(fleet.faults[0].changed(), "{case}");
            let after = ask(&cold(&fleet, streams), &search).await.unwrap();
            assert_ne!(after, before, "{case}");
            let whole = answer == after || rpc != calls[0] && answer == before;
            assert!(
                whole,
                "{case}: {answer:?}\nbefore {before:?}\nafter {after:?}"
            );

            delete_best(&after).await;
            let answer = ask(&coordinator, &search).await.expect(&case);
            let now = ask(&cold(&fleet, streams), &search).await.unwrap();
            assert_eq!(answer, now, "{what}, a write before the search");
        }
    }
}

/// A relay names no rows. A write between the two legs of a shard below it is
/// noticed, and the search starts again. One row holds the search's term, so no
/// later call would find the statistics out of date.
#[tokio::test(flavor = "multi_thread")]
async fn legs_through_a_relay_that_read_two_states_are_not_joined() {
    for mode in [FusionMode::GlobalRank, FusionMode::Decomposed] {
        let fleet = fleet().await;
        let one = "in-process://a";
        let below = CoordinatorServiceImpl::new(vec![one.into()]);
        let below = below.with_link(one, fleet.links[0].clone());
        let (relay, _service, _server) = harness::start_relay_over(below).await;
        let through = || {
            CoordinatorServiceImpl::new(vec![relay.clone()])
                .with_bm25(Some(NATIVE_ANALYSIS_BACKEND.into()), Default::default())
                .with_stream_search(true)
        };
        let search = HybridSearchRequest {
            text: "5".into(),
            ..hybrid(mode)
        };
        let before = ask(&through(), &search).await.unwrap();
        assert!(before.iter().any(|(row, ..)| *row == 5), "{mode:?}");
        let write = delete_one(fleet.nodes[0].clone(), 5);
        fleet.faults[0].change_after("StreamSearch", 0, write);
        let answer = ask(&through(), &search).await.unwrap();
        assert!(fleet.faults[0].changed(), "{mode:?}");
        let after = ask(&through(), &search).await.unwrap();
        assert_ne!(after, before, "{mode:?}");
        assert_eq!(answer, after, "{mode:?}");
    }
}

/// The hybrid calls take a version only with its own claim, and refuse one that
/// ended the way a stale claim is refused, also when the claim has more changes
/// behind it than the shard counts now.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_refuses_hybrid_legs_of_a_version_that_ended() {
    let dir = dir::tempdir("hybrid-as-of");
    let node = node(0, Some(dir.as_ref())).await;
    let legs = async |stats: &TermStatsResponse| {
        let request = ShardLegsRequest {
            k: K,
            vector: target(),
            vector_field: "vector".into(),
            embedding_model: TEST_MODEL.into(),
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation.clone(),
            as_of: stats.rows.clone(),
            ..Default::default()
        };
        let mut link = NodeLink::local(node.clone());
        link.shard_legs(request).await.map(|legs| legs.into_inner())
    };
    delete(&node, vec![3]).await;
    let first = version(&node).await;
    let before = legs(&first).await.unwrap();
    add(&node, target(), 1 << 40).await;
    let again = legs(&first).await.unwrap();
    assert_eq!(raw(&again.vector_hits), raw(&before.vector_hits));
    assert!(!before.data_version.is_empty() && again.data_version.is_empty());

    let mut ahead = first.clone();
    ahead.stats_epoch += 100;
    let refused = legs(&ahead).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    let compacted = node.clone();
    let request = CompactShardRequest::default();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&request))
        .await
        .unwrap()
        .unwrap();
    for ended in [&first, &ahead] {
        let refused = legs(ended).await.unwrap_err();
        assert!(is_stale_stats_epoch(&refused), "{refused}");
    }
}
