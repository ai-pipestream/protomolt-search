//! A shard that the filter rules out goes away. A search under remembered
//! statistics takes only its counts, so it goes on with those as if nothing
//! had happened; one that wants a row of the shard does not.

use std::time::Duration;

use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::harness;
use pipestream_search::http2::{dialed, Keepalive};

use super::hybrid::{cold_over, hybrid};
use super::hybrid_shards::{one, placed_over, relayed};
use super::*;

pub(super) const SHARD_TIMEOUT_MS: u32 = 20_000;

/// Far more than a version check may take, and far less than a shard may.
pub(super) const SOON: Duration = Duration::from_secs(5);

/// The filter that rules shard 0 out, where only red rows are.
const BLUE: &str = "color == 'blue'";

/// Longer than a version check waits.
const LATE: Duration = Duration::from_millis(800);

pub(super) type Found = (Vec<(u64, u32)>, QueryStatus);

#[derive(Clone, Copy, Debug)]
pub(super) enum Search {
    Words,
    Hybrid(FusionMode),
    Boosted,
}

/// The rows, their scores and the status of the search.
pub(super) async fn ask(
    service: &CoordinatorServiceImpl,
    search: Search,
    partial: bool,
) -> Result<Found, Status> {
    let mode = match search {
        Search::Words => {
            let words = Bm25SearchRequest {
                text: "row 5".into(),
                k: K,
                analysis: Some(body_spec()),
                filter: BLUE.into(),
                allow_partial_results: Some(partial),
                shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
                ..Default::default()
            };
            let answer = service.bm25_search(Request::new(words)).await?.into_inner();
            let hits = answer.hits.iter();
            let hits = hits.map(|hit| (hit.doc_id, hit.score.to_bits()));
            return Ok((hits.collect(), answer.status()));
        }
        Search::Hybrid(mode) => mode,
        Search::Boosted => FusionMode::GlobalRank,
    };
    let search = HybridSearchRequest {
        filter: BLUE.into(),
        allow_partial_results: Some(partial),
        shard_timeout_ms: Some(SHARD_TIMEOUT_MS),
        boost: matches!(search, Search::Boosted).then(|| BoostRescore {
            text: "row 7".into(),
            boost_weight: 3.0,
            ..Default::default()
        }),
        ..hybrid(mode)
    };
    let answer = service.hybrid_search(Request::new(search)).await?;
    let answer = answer.into_inner();
    let fused = answer.hits.iter();
    let fused = fused.map(|hit| (hit.doc_id, hit.fused_score.to_bits()));
    let ranked = answer.cascade_hits.iter();
    let ranked = ranked.map(|hit| (hit.doc_id, hit.bm25_score.to_bits()));
    Ok((fused.chain(ranked).collect(), answer.status()))
}

/// Shard 0 holds red rows only and shard 1 blue ones, as the placement says.
pub(super) async fn sorted_fleet() -> Fleet {
    let fleet = fleet().await;
    let odd = (0..ROWS as u64).filter(|row| row % 2 == 1);
    delete(&fleet.nodes[0], odd.collect()).await;
    let even = (0..ROWS as u64).filter(|row| row % 2 == 0);
    delete(&fleet.nodes[1], even.map(|row| 1000 + row).collect()).await;
    fleet
}

/// The fleet as the children of one relay, which knows the placement.
async fn below_a_relay(fleet: &Fleet) -> CoordinatorServiceImpl {
    below_a_relay_of(
        placed_over(&fleet.links),
        FanoutLimits::default().version_check_timeout,
    )
    .await
}

/// The same with a relay that gives the version check `wait`.
pub(super) async fn below_a_relay_of(
    below: CoordinatorServiceImpl,
    wait: Duration,
) -> CoordinatorServiceImpl {
    beside_a_relay_of(below, wait, NodeLink::local(node(2000, None).await)).await
}

/// A coordinator over such a relay and the shard `beside` it.
pub(super) async fn beside_a_relay_of(
    below: CoordinatorServiceImpl,
    wait: Duration,
    beside: NodeLink,
) -> CoordinatorServiceImpl {
    cold_over(&[relay_over(below, wait).await, beside], true)
}

/// Calls to a relay over the shards of `below`, which waits `wait` for one it can do
/// without.
pub(super) async fn relay_over(below: CoordinatorServiceImpl, wait: Duration) -> NodeLink {
    let limits = FanoutLimits {
        shard_timeout: Duration::from_millis(SHARD_TIMEOUT_MS.into()),
        version_check_timeout: wait,
        ..Default::default()
    };
    let below = below.with_limits(limits);
    let (relay, _service, _server) = harness::start_relay_over(below).await;
    let relay = tonic::transport::Endpoint::from_shared(relay).unwrap();
    let relay = dialed(relay, Keepalive::default().timeout).await;
    NodeLink::remote(relay.unwrap())
}

pub(super) const DIRECT: [Search; 7] = [
    Search::Words,
    Search::Boosted,
    Search::Hybrid(FusionMode::GlobalRank),
    Search::Hybrid(FusionMode::ScoreBlend),
    Search::Hybrid(FusionMode::TwoLevel),
    Search::Hybrid(FusionMode::Decomposed),
    Search::Hybrid(FusionMode::Cascade),
];

/// The modes whose legs a relay asks its children for under the filter.
const RELAYED: [Search; 2] = [
    Search::Hybrid(FusionMode::GlobalRank),
    Search::Hybrid(FusionMode::ScoreBlend),
];

#[tokio::test(flavor = "multi_thread")]
async fn remembered_searches_do_without_a_ruled_out_shard_that_is_down() {
    let fleet = sorted_fleet().await;
    let (direct, relayed) = (placed_over(&fleet.links), below_a_relay(&fleet).await);
    let searches = DIRECT.map(|search| (&direct, "direct", search)).into_iter();
    let searches: Vec<_> = searches
        .chain(RELAYED.map(|search| (&relayed, "relayed", search)))
        .collect();
    let mut whole = Vec::new();
    for (service, how, search) in &searches {
        let found = ask(service, *search, false).await.unwrap();
        assert_eq!(found.1, QueryStatus::Success, "{how} {search:?}");
        assert!(!found.0.is_empty(), "{how} {search:?}");
        whole.push(found);
    }
    // Gone, and then a machine that takes calls and answers none.
    for frozen in [false, true] {
        match frozen {
            false => fleet.faults[0].take_down(tonic::Code::Unavailable),
            true => fleet.faults[0].freeze(),
        }
        for ((service, how, search), whole) in searches.iter().zip(&whole) {
            for partial in [false, true] {
                let case = format!("{how} {search:?}, frozen {frozen}, partial {partial}");
                let found = tokio::time::timeout(SOON, ask(service, *search, partial)).await;
                assert_eq!(&found.expect(&case).expect(&case), whole, "{case}");
            }
        }
    }
    // Statistics have to be read from every shard.
    fleet.faults[0].take_down(tonic::Code::Unavailable);
    for search in DIRECT {
        let refused = ask(&placed_over(&fleet.links), search, false).await;
        assert_eq!(refused.unwrap_err().code(), tonic::Code::Unavailable);
    }
}

/// A shard that is always too slow for the check is heard all the same: its new
/// version reaches the search after the one that gave it up.
#[tokio::test(flavor = "multi_thread")]
async fn a_ruled_out_shard_that_answers_late_changes_the_next_search() {
    for (how, search) in [
        ("direct", Search::Words),
        ("direct", Search::Hybrid(FusionMode::Cascade)),
        ("relayed", Search::Hybrid(FusionMode::ScoreBlend)),
    ] {
        let case = format!("{how} {search:?}");
        let fleet = sorted_fleet().await;
        let service = match how {
            "direct" => placed_over(&fleet.links),
            _ => below_a_relay(&fleet).await,
        };
        let before = ask(&service, search, false).await.expect(&case);
        one(&fleet.nodes[0], "row 5", target()).await;
        fleet.faults[0].slow_answer("TermStats", LATE);
        // A relay reads the statistics of all its children anew. The blend
        // rests on the order of the scores, which the new row leaves alone.
        let reads = || fleet.faults[1].calls("TermStats");
        let remembered = reads();
        let given_up = ask(&service, search, false).await.expect(&case);
        assert_eq!((&given_up, reads()), (&before, remembered), "{case}");
        tokio::time::sleep(LATE).await;
        let after = ask(&service, search, false).await.expect(&case);
        assert!(after != before || reads() > remembered, "{case}");
        fleet.faults[0].heal();
        service.stats_cache().invalidate_all();
        let now = ask(&service, search, false).await.expect(&case);
        assert_eq!(after, now, "{case}");
    }
}

/// The shard whose rows the filter wants is still lost to such a search.
#[tokio::test(flavor = "multi_thread")]
async fn remembered_searches_miss_the_shard_they_want_when_it_is_down() {
    let fleet = sorted_fleet().await;
    let direct = placed_over(&fleet.links);
    for search in DIRECT {
        ask(&direct, search, false).await.unwrap();
    }
    fleet.faults[1].take_down(tonic::Code::Unavailable);
    for search in DIRECT {
        let refused = ask(&direct, search, false).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable, "{search:?}");
        let partial = ask(&direct, search, true).await;
        assert!(
            partial.is_err() || partial.as_ref().unwrap().1 != QueryStatus::Success,
            "{search:?}: {partial:?}"
        );
    }
}

/// No call names rows once a relay is in the fleet, so a shard that the filter
/// rules out is asked for its version beside the scoring too: a write
/// there refuses the remembered counts, and one that is gone or frozen is done
/// without. The relay stands before that shard, before the other, or both.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_beside_a_relay_checks_the_counts_of_a_ruled_out_shard() {
    let behind = [&[0][..], &[1], &[0, 1]].into_iter();
    let modes = [FusionMode::Cascade, FusionMode::Decomposed];
    for (behind, mode) in behind.flat_map(|behind| modes.map(|mode| (behind, mode))) {
        let fleet = sorted_fleet().await;
        let mut links = fleet.links.clone();
        for shard in behind {
            links[*shard] = relayed(&links[*shard]).await;
        }
        let service = placed_over(&links);
        let search = Search::Hybrid(mode);
        let whole = ask(&service, search, false).await.unwrap();
        fleet.faults[0].take_down(tonic::Code::Unavailable);
        let found = ask(&service, search, false).await;
        assert_eq!(found.unwrap(), whole, "{behind:?} {mode:?}");
        fleet.faults[0].freeze();
        let found = tokio::time::timeout(SOON, ask(&service, search, false)).await;
        assert_eq!(found.unwrap().unwrap(), whole, "{behind:?} {mode:?}");
        fleet.faults[0].heal();
        one(&fleet.nodes[0], "row 5", target()).await;
        let found = ask(&service, search, false).await.unwrap();
        assert_ne!(found, whole, "{behind:?} {mode:?}");
        let now = ask(&placed_over(&links), search, false).await.unwrap();
        assert_eq!(found, now, "{behind:?} {mode:?}");
    }
}

/// A relay whose version check may take longer than its caller waits still
/// answers in time without a frozen child that the filter rules out.
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_answers_within_its_callers_time_beside_a_frozen_child() {
    let fleet = sorted_fleet().await;
    let service = below_a_relay_of(placed_over(&fleet.links), 4 * SOON).await;
    for mode in [FusionMode::GlobalRank, FusionMode::ScoreBlend] {
        let search = HybridSearchRequest {
            filter: BLUE.into(),
            allow_partial_results: Some(false),
            shard_timeout_ms: Some(2_000),
            ..hybrid(mode)
        };
        let found = || service.hybrid_search(Request::new(search.clone()));
        let whole = found().await.unwrap().into_inner();
        fleet.faults[0].hang("TermStats");
        let beside = found().await;
        fleet.faults[0].heal();
        assert_eq!(beside.unwrap().into_inner().hits, whole.hits, "{mode:?}");
    }
}
