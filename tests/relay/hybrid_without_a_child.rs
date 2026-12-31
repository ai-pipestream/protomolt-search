//! A hybrid search over a relay that loses children: what the relay answers a call
//! for both legs, and what the search makes of two calls that lose two children.

use super::placed_hybrid::{asking, over, placed, shard};
use super::*;
use common::older_node::Lacks;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::pb::{
    HybridSearchResponse, QueryIssueReason, ShardLegsRequest, ShardLegsResponse,
};
use pipestream_search::relay::RelayService;
use std::time::Duration;
use tonic::{Code, Request, Status};

const MODES: [FusionMode; 3] = [
    FusionMode::GlobalRank,
    FusionMode::ScoreBlend,
    FusionMode::Cascade,
];

/// The calls a search of `mode` makes for its two parts: at once, except in a
/// cascade, which scores the words of the rows its scan found.
fn calls_of(mode: FusionMode) -> [&'static str; 2] {
    match mode {
        FusionMode::Cascade => ["SearchShard", "Bm25Rescore"],
        _ => ["StreamSearch", "ShardLegs"],
    }
}

struct Shards {
    vectors: Vec<f32>,
    addrs: Vec<String>,
    faults: [Faults; 3],
}

/// Three shards of four rows each.
async fn shards() -> Shards {
    let vectors = unit_vectors(12, DIM, 0x510_0390);
    let faults: [Faults; 3] = Default::default();
    let mut addrs = Vec::new();
    for (index, faults) in faults.iter().enumerate() {
        let years = [0, 3, 5, 9].map(|year| 1990 + 10 * index as i64 + year);
        let node = shard(4 * index, &years, &["year"], &vectors);
        addrs.push(serve_faulty(node, faults.clone()).await.0);
    }
    Shards {
        vectors,
        addrs,
        faults,
    }
}

fn partial(over: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
    let limits = FanoutLimits {
        shard_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    over.with_limits(limits).with_allow_partial_results(true)
}

/// Rows, the shards that answered and those that did not, and the nodes named.
type Told = (Vec<(u64, u32)>, (u32, u32), Vec<String>);

fn told(answer: HybridSearchResponse) -> Told {
    let hits = answer.hits.iter();
    let coverage = answer.coverage.expect("every answer states it");
    let mut lost: Vec<String> = answer.issues.into_iter().map(|it| it.target).collect();
    lost.sort();
    let cascade = answer.cascade_hits.iter();
    let cascade = cascade.map(|hit| {
        let scores = [hit.bm25_score, hit.vector_score].map(f32::to_bits);
        (hit.doc_id, scores[0] ^ scores[1].rotate_left(1))
    });
    (
        hits.map(|hit| (hit.doc_id, hit.fused_score.to_bits()))
            .chain(cascade)
            .collect(),
        (coverage.shards_complete, coverage.shards_missing),
        lost,
    )
}

async fn ask(
    over: &CoordinatorServiceImpl,
    (vectors, filter, mode): (&[f32], &str, FusionMode),
) -> Result<Told, Status> {
    let request = Request::new(asking(vectors, filter, mode));
    Ok(told(over.hybrid_search(request).await?.into_inner()))
}

/// The vector scan loses one child and the call for the words another. Neither is in
/// either part, whether both are below one relay or below two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_calls_that_lose_two_children_leave_both_out_of_both_legs() {
    let it = shards().await;
    let below = || partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let (one, _, _one) = start_relay_over(below()).await;
    let (two, _, _two) =
        start_relay_over(partial(CoordinatorServiceImpl::new(vec![one.clone()]))).await;
    let first = partial(CoordinatorServiceImpl::new(it.addrs[..2].to_vec()));
    let (first, _, _first) = start_relay_over(first).await;
    let last = partial(CoordinatorServiceImpl::new(it.addrs[2..].to_vec()));
    let (last, _, _last) = start_relay_over(last).await;
    let mut lost = it.addrs[1..].to_vec();
    lost.sort();
    for mode in MODES {
        let asked = (&it.vectors[..], "", mode);
        let mut direct = None;
        for (way, targets) in [
            ("no relay", it.addrs.clone()),
            ("one", vec![one.clone()]),
            ("two", vec![two.clone()]),
            ("beside", vec![first.clone(), last.clone()]),
        ] {
            let case = format!("{mode:?}, {way}");
            let over = partial(over(targets, true));
            let whole = ask(&over, asked).await.expect(&case);
            assert_eq!(whole.1, (3, 0), "{case}");
            let [scan, words] = calls_of(mode);
            it.faults[1].refuse(scan, Code::Unavailable);
            it.faults[2].refuse(words, Code::Unavailable);
            let answer = ask(&over, asked).await;
            it.faults.iter().for_each(Faults::heal);
            let mut answer = answer.expect(&case);
            assert_eq!(answer.1, (1, 2), "{case}");
            assert!(!answer.0.is_empty(), "{case}");
            assert!(answer.0.iter().all(|(id, _)| *id < 4), "{case}");
            // A relay with nothing left is itself what the answer lacks.
            answer.2.iter_mut().for_each(|target| {
                if *target == last {
                    target.clone_from(&it.addrs[2]);
                }
            });
            answer.2.sort();
            assert_eq!(answer.2, lost, "{case}");
            assert_eq!(
                direct.get_or_insert_with(|| answer.clone()),
                &answer,
                "{case}"
            );
        }
    }
}

/// A relay loses its children one after the other, or all of them in the scan. It is
/// lost as a whole, and the shard beside it still gives its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_whose_children_are_all_lost_costs_no_more_than_its_rows() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs[..2].to_vec()));
    let (one, _, _one) = start_relay_over(below).await;
    let above = partial(CoordinatorServiceImpl::new(vec![one.clone()]));
    let (two, _, _two) = start_relay_over(above).await;
    let scan = |child: usize, mode| match mode {
        FusionMode::Cascade => it.faults[child].refuse("SearchShard", Code::Unavailable),
        _ => it.faults[child].scan_then_fail(Code::Unavailable),
    };
    let words = |child: usize, mode| it.faults[child].refuse(calls_of(mode)[1], Code::Unavailable);
    let lose: [(&str, &dyn Fn(FusionMode)); 3] = [
        ("another child in each call", &|mode| {
            (scan(0, mode), words(1, mode)).1
        }),
        ("the other way round", &|mode| {
            (words(0, mode), scan(1, mode)).1
        }),
        ("both in the scan", &|mode| (scan(0, mode), scan(1, mode)).1),
    ];
    let mut lost = it.addrs[..2].to_vec();
    lost.sort();
    for (way, targets) in [
        ("no relay", it.addrs.clone()),
        ("one", vec![one.clone(), it.addrs[2].clone()]),
        ("two", vec![two.clone(), it.addrs[2].clone()]),
    ] {
        for (how, lose) in lose {
            for mode in MODES {
                for heard in [false, true] {
                    let case = format!("{way}, {how}, {mode:?}, heard from before: {heard}");
                    let over = partial(over(targets.clone(), true));
                    let asked = (&it.vectors[..], "", mode);
                    if heard {
                        assert_eq!(ask(&over, asked).await.expect(&case).1, (3, 0), "{case}");
                    }
                    lose(mode);
                    let answer = ask(&over, asked).await;
                    it.faults.iter().for_each(Faults::heal);
                    let (rows, shards, mut named) = answer.expect(&case);
                    let told = named.len();
                    named.retain(|target| ![&one, &two].contains(&target));
                    // A relay that has nothing left for the second step of a cascade is
                    // named itself, beside the child that its scan lost.
                    if mode == FusionMode::Cascade && named.len() < told {
                        named = lost.clone();
                    }
                    assert_eq!((shards, &named), ((1, 2), &lost), "{case}");
                    assert_eq!(rows.len(), 4, "{case}");
                    assert!(rows.iter().all(|(id, _)| *id >= 8), "{case}: {rows:?}");
                }
            }
        }
    }
}

/// A shard that refuses only to describe its vectors is still searched, behind a relay
/// as well as without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_refuses_only_the_backend_read_keeps_its_rows() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let (relay, _, _relay) = start_relay_over(below).await;
    for targets in [it.addrs.clone(), vec![relay]] {
        for mode in MODES {
            let over = partial(over(targets.clone(), true));
            it.faults[1].refuse("GetVectorBackend", Code::Unavailable);
            let answer = ask(&over, (&it.vectors, "", mode)).await;
            it.faults[1].heal();
            let (rows, shards, lost) = answer.unwrap();
            assert_eq!((shards, lost), ((3, 0), Vec::new()), "{mode:?}");
            assert!(rows.iter().any(|(id, _)| (4..8).contains(id)), "{mode:?}");
        }
    }
}

/// A child that one of the two calls lost and that is back at once stays out of the
/// search, also for a coordinator that remembers its counts and asks for none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_that_is_back_after_one_call_stays_out_of_both() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let (one, _, _one) = start_relay_over(below).await;
    let above = partial(CoordinatorServiceImpl::new(vec![one.clone()]));
    let (two, _, _two) = start_relay_over(above).await;
    for (way, targets) in [
        ("no relay", it.addrs.clone()),
        ("one", vec![one]),
        ("two", vec![two]),
    ] {
        let over = partial(over(targets, true));
        for mode in MODES {
            for rpc in calls_of(mode) {
                let case = format!("{way}, {mode:?}, {rpc}");
                let asked = (&it.vectors[..], "", mode);
                assert_eq!(ask(&over, asked).await.expect(&case).1, (3, 0), "{case}");
                it.faults[2].refuse_next(rpc, 1, Code::Unavailable);
                let (rows, shards, lost) = ask(&over, asked).await.expect(&case);
                it.faults[2].heal();
                assert_eq!(
                    (shards, lost),
                    ((2, 1), vec![it.addrs[2].clone()]),
                    "{case}"
                );
                assert_eq!(rows.len(), 5, "{case}");
                assert!(rows.iter().all(|(id, _)| *id < 8), "{case}: {rows:?}");
            }
        }
    }
}

/// A child that the filter rules out is not needed, and one that it keeps is lost,
/// the same over a relay as without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filter_over_placed_children_goes_on_without_the_one_that_is_down() {
    let it = shards().await;
    let addrs = it.addrs[..2].to_vec();
    let below = || partial(placed(CoordinatorServiceImpl::new(addrs.clone())));
    let (relay, _, _relay) = start_relay_over(below()).await;
    for stream in [true, false] {
        for (filter, down) in [("year >= 2000", 0), ("year >= 2000", 1), ("year > 0", 1)] {
            for mode in MODES {
                let case = format!("{filter}, {down} down, {mode:?}, streamed {stream}");
                let strict = over(vec![relay.clone()], stream);
                let over = partial(over(vec![relay.clone()], stream));
                let asked = (&it.vectors[..], filter, mode);
                let whole = ask(&over, asked).await.expect(&case);
                assert_eq!(ask(&strict, asked).await.expect(&case), whole, "{case}");
                assert!(whole.2.is_empty(), "{case}: {:?}", whole.2);
                for rpc in calls_of(mode) {
                    it.faults[down].refuse(rpc, Code::Unavailable);
                }
                let answer = ask(&over, asked).await;
                let strict = ask(&strict, asked).await;
                it.faults[down].heal();
                match (filter, down) {
                    // It is asked neither call.
                    ("year >= 2000", 0) => {
                        assert_eq!(answer.expect(&case), whole, "{case}");
                        assert_eq!(strict.expect(&case), whole, "{case}, strict");
                    }
                    // It has all rows there are.
                    ("year >= 2000", _) => {
                        assert_eq!(answer.expect_err(&case).code(), Code::Unavailable, "{case}")
                    }
                    _ => {
                        let answer = answer.expect(&case);
                        assert_eq!(answer.2, [it.addrs[down].clone()], "{case}");
                        assert!(answer.0.iter().all(|(id, _)| *id < 4), "{case}");
                        assert!(!answer.0.is_empty(), "{case}");
                    }
                }
            }
        }
    }
}

/// The call for both legs of a search for all twelve rows.
fn both_legs(vectors: &[f32], left_out: &[String], partial: bool) -> ShardLegsRequest {
    ShardLegsRequest {
        k: 12,
        vector: vectors[..DIM].to_vec(),
        vector_field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        terms: vec!["word".into()],
        global_doc_count: 12,
        global_total_doc_length: 24,
        global_doc_frequencies: vec![12],
        left_out: left_out.to_vec(),
        allow_partial_results: partial,
        ..Default::default()
    }
}

/// A relay below that takes no names answers for all of its children, so the relay
/// above it doesn't say that it heeds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_above_one_that_reads_past_the_names_does_not_vouch_for_them() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let below = RelayService::new(std::sync::Arc::new(below));
    let older = common::older_node::serve_older_relay(below, Lacks::HybridNames).await;
    let above = partial(CoordinatorServiceImpl::new(vec![older]));
    let (relay, _, _relay) = start_relay_over(above).await;
    let mut relay = NodeServiceClient::connect(relay).await.unwrap();
    let request = both_legs(&it.vectors, &it.addrs[2..], true);
    let legs = relay.shard_legs(request).await.unwrap().into_inner();
    assert_eq!((legs.vector_hits.len(), legs.bm25_hits.len()), (12, 12));
    assert!(!legs.left_out_heeded);
}

/// What the relay itself says: which children stand behind the legs, that it heeds
/// the names it is given, and a version that is the same for the same children.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_gives_both_legs_without_a_child_and_says_so() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let (relay, _, _relay) = start_relay_over(below).await;
    let mut relay = NodeServiceClient::connect(relay).await.unwrap();
    let mut legs =
        async |left_out: &[String], partial: bool| -> Result<ShardLegsResponse, Status> {
            let request = both_legs(&it.vectors, left_out, partial);
            Ok(relay.shard_legs(request).await?.into_inner())
        };
    let rows = |legs: &ShardLegsResponse| [legs.vector_hits.len(), legs.bm25_hits.len()];
    let whole = legs(&[], true).await.unwrap();
    assert_eq!(rows(&whole), [12, 12]);
    assert!(whole.issues.is_empty() && !whole.left_out_heeded);

    it.faults[2].take_down(Code::Unavailable);
    let refused = legs(&[], false).await.unwrap_err();
    let lost = legs(&[], true).await.unwrap();
    it.faults[2].heal();
    assert_eq!(refused.code(), Code::Unavailable);
    assert!(refused.message().contains(&it.addrs[2]), "{refused}");
    assert_eq!(rows(&lost), [8, 8]);
    let coverage = lost.coverage.unwrap();
    assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 1));
    let issues = lost.issues.iter();
    let issues: Vec<_> = issues.map(|it| (it.reason(), &it.target[..])).collect();
    let away = QueryIssueReason::ShardUnavailable;
    assert_eq!(issues, [(away, &it.addrs[2][..])]);

    // The child is back, and stays out of a call that names it.
    let named = legs(&it.addrs[2..], true).await.unwrap();
    assert!(named.left_out_heeded);
    assert_eq!(rows(&named), [8, 8]);
    assert!(!named.data_version.is_empty());
    assert_eq!(named.data_version, lost.data_version);
    assert_ne!(named.data_version, whole.data_version);
    let other = legs(&it.addrs[1..2], true).await.unwrap();
    assert_ne!(named.data_version, other.data_version);
    let strict = legs(&it.addrs[2..], false).await.unwrap();
    assert_eq!(rows(&strict), [8, 8]);
    let coverage = strict.coverage.expect("it counts the child that was named");
    assert_eq!((coverage.shards_complete, coverage.shards_missing), (2, 1));
    assert!(strict.issues.is_empty());
}

/// A shard that stays silent when it is asked to describe its vectors has used up its
/// time: it alone is lost and nothing waits for it again, behind a relay as well as
/// without one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_silent_to_the_backend_read_costs_only_itself() {
    let it = shards().await;
    let below = partial(CoordinatorServiceImpl::new(it.addrs.clone()));
    let (relay, _, _relay) = start_relay_over(below).await;
    for targets in [it.addrs.clone(), vec![relay]] {
        for mode in MODES {
            let over = partial(over(targets.clone(), true));
            it.faults[1].hang("GetVectorBackend");
            let asked = || it.faults[1].calls("GetVectorBackend");
            let before = asked();
            let answer = ask(&over, (&it.vectors, "", mode)).await;
            let after = asked();
            it.faults[1].heal();
            let case = format!("{mode:?} over {targets:?}");
            assert_eq!(after - before, 1, "{case}: calls that waited for it");
            let (rows, shards, lost) = answer.expect(&case);
            assert_eq!(
                (shards, lost),
                ((2, 1), vec![it.addrs[1].clone()]),
                "{case}"
            );
            assert!(rows.iter().any(|(id, _)| *id < 4), "{case}: {rows:?}");
            assert!(rows.iter().any(|(id, _)| *id >= 8), "{case}: {rows:?}");
            assert!(
                rows.iter().all(|(id, _)| !(4..8).contains(id)),
                "{case}: {rows:?}"
            );
        }
    }
}
