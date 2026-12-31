//! A relay loses a child while another relay stands ready with copies of all its
//! shards: the answer is whole.

use super::behind_relays::{limited, Search, SEARCHES, TIMEOUT};
use super::*;
use common::in_process_node::{each_by_its_own_clock, serve_in_process};
use pipestream_search::relay::RelayService;
use tonic::Code;

/// A relay with a second copy, over other copies of the same shards. A child that is
/// lost costs no row then, whichever call it is lost to: the copy has them all.
#[test]
fn the_copy_of_a_relay_answers_for_a_child_that_the_first_one_lost() {
    let searches = || SEARCHES.into_iter().chain([Search::Decomposed]);
    let cells = [false, true].map(|stream| searches().map(move |search| (search, stream)));
    let cells: Vec<_> = cells.into_iter().flatten().collect();
    each_by_its_own_clock(&cells, |(search, stream)| {
        lost_after_each_call(search, stream)
    });
}

/// Both copies of a relay lack the child. The answer then lacks that child alone, and
/// not all that is behind the relay.
#[test]
fn a_child_that_both_copies_of_a_relay_lack_costs_no_other_shard() {
    each_by_its_own_clock(&SEARCHES, lost_by_both_copies);
}

async fn lost_by_both_copies(search: Search) {
    let fleet = FaultyFleet::start().await;
    for (stream, warm) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("{search:?}, stream {stream}, warm {warm}");
        let over = over_copied_relays(&fleet, [&fleet.primary; 2], stream);
        if warm {
            search.ask(&over, &fleet.qvec, true).await.expect(&case);
        }
        fleet.faults.take_down(Code::Unavailable);
        let answer = search.ask(&over, &fleet.qvec, true).await;
        let refused = search.ask(&over, &fleet.qvec, false).await;
        fleet.faults.heal();
        let answer = answer.expect(&case);
        let without_it = ((1, 1), search.rows_of(1));
        assert_eq!((answer.shards, answer.rows.len()), without_it, "{case}");
        let refused = refused.expect_err(&case);
        assert_eq!(refused.code(), Code::Unavailable, "{case}");
    }
}

/// A child is silent in both copies of a relay. The answer lacks that child alone, and
/// comes after one wait for it at each copy.
#[test]
fn a_child_silent_in_both_copies_is_waited_for_once_at_each() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.map(|search| ways.map(|way| (search, way)));
    each_by_its_own_clock(cells.as_flattened(), |(search, way)| {
        silent_in_both_copies(search, way)
    });
}

async fn silent_in_both_copies(search: Search, (stream, warm): (bool, bool)) {
    let case = format!("{search:?}, stream {stream}, warm {warm}");
    let fleet = FaultyFleet::start().await;
    let over = over_copied_relays(&fleet, [&fleet.primary; 2], stream);
    if warm {
        search.ask(&over, &fleet.qvec, true).await.expect(&case);
    }
    fleet.faults.freeze();
    let began = tokio::time::Instant::now();
    let answer = search.ask(&over, &fleet.qvec, true).await;
    let waited = began.elapsed();
    fleet.faults.heal();
    let answer = answer.expect(&case);
    let without_it = ((1, 1), search.rows_of(1));
    assert_eq!((answer.shards, answer.rows.len()), without_it, "{case}");
    assert!(waited < TIMEOUT * 9 / 4, "{case}: {waited:?}");
}

/// A child is silent in the first copy of a relay only, and the answer has to be complete.
/// It comes from the other copy, after one wait.
#[test]
fn a_child_silent_in_the_first_copy_is_waited_for_once_by_a_complete_search() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.map(|search| ways.map(|way| (search, way)));
    each_by_its_own_clock(cells.as_flattened(), |(search, way)| {
        silent_in_the_first_copy(search, way)
    });
}

async fn silent_in_the_first_copy(search: Search, (stream, warm): (bool, bool)) {
    let case = format!("{search:?}, stream {stream}, warm {warm}");
    let fleet = FaultyFleet::start().await;
    let over = over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], stream);
    let whole = search.ask(&over, &fleet.qvec, false).await.expect(&case);
    let over = match warm {
        true => over,
        false => over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], stream),
    };
    fleet.faults.freeze();
    let began = tokio::time::Instant::now();
    let answer = search.ask(&over, &fleet.qvec, false).await;
    let waited = began.elapsed();
    fleet.faults.heal();
    let answer = answer.expect(&case);
    assert_eq!(
        (answer.shards, answer.rows),
        (whole.shards, whole.rows),
        "{case}"
    );
    assert!(waited <= TIMEOUT, "{case}: {waited:?}");
}

/// A copy hangs in its scan, and the other one then refuses the search. That ends it: the
/// first one is not asked again.
#[test]
fn a_copy_that_hung_is_not_asked_again_after_the_other_refused() {
    each_by_its_own_clock(&[false, true], hung_beside_a_refusal);
}

async fn hung_beside_a_refusal(warm: bool) {
    let fleet = FaultyFleet::start().await;
    let over = over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], true);
    if warm {
        let whole = Search::Vector.ask(&over, &fleet.qvec, false).await;
        whole.expect("a warm search");
    }
    let before = fleet.faults.calls("StreamSearch");
    fleet.faults.hang("StreamSearch");
    let no = Code::InvalidArgument;
    fleet.steady_calls.refuse("StreamSearch", no);
    let began = tokio::time::Instant::now();
    let answer = Search::Vector.ask(&over, &fleet.qvec, false).await;
    let waited = began.elapsed();
    assert_eq!(answer.expect_err("both copies failed").code(), no);
    assert_eq!(
        fleet.faults.calls("StreamSearch") - before,
        1,
        "warm {warm}"
    );
    assert!(waited < TIMEOUT, "warm {warm}: {waited:?}");
}

/// A relay lost a child, and its replica refuses every call because of the state it is in,
/// as when its shards lack rows. The answer has what the relay has. A primary that refuses
/// ends the search, whatever its replica has.
#[test]
fn a_replica_that_refuses_costs_no_more_than_the_child_that_is_lost() {
    let ways = [(false, false), (false, true), (true, false), (true, true)];
    let cells = SEARCHES.map(|search| ways.map(|way| (search, way)));
    each_by_its_own_clock(cells.as_flattened(), |(search, way)| {
        lost_beside_a_refusal(search, way)
    });
}

async fn lost_beside_a_refusal(search: Search, (stream, warm): (bool, bool)) {
    let fleet = FaultyFleet::start().await;
    for primary_refuses in [false, true] {
        let case = format!("{search:?}, stream {stream}, warm {warm}, {primary_refuses}");
        let over = over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], stream);
        if warm {
            search.ask(&over, &fleet.qvec, true).await.expect(&case);
        }
        let (mut lost, mut refuses) = (&fleet.faults, &fleet.steady_calls);
        if primary_refuses {
            std::mem::swap(&mut lost, &mut refuses);
        }
        lost.take_down(Code::Unavailable);
        refuses.take_down(Code::FailedPrecondition);
        let answer = search.ask(&over, &fleet.qvec, true).await;
        lost.heal();
        refuses.heal();
        if primary_refuses {
            let error = answer.expect_err(&case);
            assert_eq!(error.code(), Code::FailedPrecondition, "{case}");
            continue;
        }
        let answer = answer.expect(&case);
        let without_it = ((1, 1), search.rows_of(1));
        assert_eq!((answer.shards, answer.rows.len()), without_it, "{case}");
    }
}

/// A coordinator over one relay whose replica is a relay too. Below both is the first
/// shard, and below each one of `second`.
pub(super) fn over_copied_relays(
    fleet: &FaultyFleet,
    [one, other]: [&String; 2],
    stream: bool,
) -> CoordinatorServiceImpl {
    let links = [("one", one), ("other", other)].map(|(name, second)| {
        let below = limited(fleet.coordinator_of(&[&fleet.shard_0, second]))
            .with_stream_search(stream)
            .with_bm25_stream(stream);
        let relay = RelayService::new(std::sync::Arc::new(below));
        let (link, _) = serve_in_process(relay.into_server(pipestream_search::MAX_MESSAGE_BYTES));
        (format!("in-process://{name}"), link)
    });
    let [(one, to_one), (other, to_other)] = links;
    limited(fleet.coordinator_of(&[&one]))
        .with_link(&one, to_one)
        .with_link(&other, to_other)
        .with_replicas(vec![Some(other)])
        .with_stream_search(stream)
        .with_bm25_stream(stream)
}

async fn lost_after_each_call(search: Search, stream: bool) {
    let fleet = FaultyFleet::start().await;
    for warm in [false, true] {
        for calls in 0.. {
            let case = format!("{search:?}, stream {stream}, warm {warm}, after {calls} calls");
            let over = over_copied_relays(&fleet, [&fleet.primary, &fleet.steady], stream);
            if warm {
                search.ask(&over, &fleet.qvec, true).await.expect(&case);
            }
            let faults = fleet.faults.clone();
            fleet
                .faults
                .change_after_any(calls, async move { faults.take_down(Code::Unavailable) });
            let answer = search.ask(&over, &fleet.qvec, true).await.expect(&case);
            let lost = fleet.faults.changed();
            fleet.faults.heal();
            let whole = ((2, 0), search.rows_of(2));
            assert_eq!((answer.shards, answer.rows.len()), whole, "{case}");
            if !lost {
                assert!(warm || calls > 0, "{case}: nothing was asked");
                break;
            }
        }
    }
}

/// A shard below a relay fails one call, and the relay's copy has them all. An answer that
/// says every shard is complete has the scores that every shard gives.
#[test]
fn an_answer_that_calls_every_shard_complete_has_the_scores_of_them_all() {
    let searches = || SEARCHES.into_iter();
    let cells = [false, true].map(|stream| searches().map(move |search| (search, stream)));
    let cells: Vec<_> = cells.into_iter().flatten().collect();
    each_by_its_own_clock(&cells, |(search, stream)| one_call_fails(search, stream));
}

async fn one_call_fails(search: Search, stream: bool) {
    let fleet = FaultyFleet::start().await;
    // A row of the shard in trouble is the nearest.
    let vector = &fleet_corpus()[5 * DIM..6 * DIM];
    let whole = over_relays_in_a_row(&fleet, 1, stream);
    let whole = search.ask(&whole, vector, true).await.unwrap();
    let mut wrong = Vec::new();
    for relays in [1, 2] {
        for calls in 0.. {
            let over = over_relays_in_a_row(&fleet, relays, stream);
            let silence = async { tokio::time::sleep(3 * TIMEOUT).await };
            fleet.faults.change_after_any(calls, silence);
            let answer = search.ask(&over, vector, true).await;
            let was_silent = fleet.faults.changed();
            fleet.faults.heal();
            let answer = answer.unwrap();
            if answer.shards == (2, 0) && answer.rows != whole.rows {
                wrong.push(format!(
                    "{relays} relays, after {calls} calls: {:?}",
                    answer.rows
                ));
            }
            if !was_silent {
                break;
            }
        }
    }
    let case = format!("{search:?}, stream {stream}");
    assert!(wrong.is_empty(), "{case}, not {:?}: {wrong:#?}", whole.rows);
}

/// A shard below one relay or two in a row fails one call, and no relay has a copy. The
/// answer has every shard, or goes on without that one. A later read that is silent takes
/// the only relay with it, and the search ends by its time. Nothing else ends it.
#[test]
fn relays_in_a_row_go_on_without_a_child_that_fails_one_call() {
    let cells = [false, true].map(|stream| SEARCHES.map(move |search| (search, stream)));
    each_by_its_own_clock(&cells.concat(), |(search, stream)| async move {
        let fleet = FaultyFleet::start().await;
        for relays in [1, 2] {
            for calls in 0.. {
                let case = format!("{search:?}, stream {stream}, {relays} relays, call {calls}");
                let over = over_relays_in_a_row(&fleet, relays, stream).with_replicas(vec![None]);
                let silence = async { tokio::time::sleep(3 * TIMEOUT).await };
                fleet.faults.change_after_any(calls, silence);
                let answer = search.ask(&over, &fleet.qvec, true).await;
                let was_silent = fleet.faults.changed();
                fleet.faults.heal();
                match answer {
                    Ok(answer) => {
                        let shards = answer.shards;
                        let rows = search.rows_of(shards.0 as usize);
                        assert!([(2, 0), (1, 1)].contains(&shards), "{case}: {shards:?}");
                        assert_eq!(answer.rows.len(), rows, "{case}");
                    }
                    Err(status) => {
                        assert_eq!(status.code(), Code::DeadlineExceeded, "{case}: {status:?}")
                    }
                }
                if !was_silent {
                    break;
                }
            }
        }
    });
}

/// A coordinator over `relays` relays, one above the other, whose lowest has both shards. A
/// copy of them stands beside, with the steady address of the second shard.
fn over_relays_in_a_row(
    fleet: &FaultyFleet,
    relays: usize,
    stream: bool,
) -> CoordinatorServiceImpl {
    let streamed = |over: CoordinatorServiceImpl| {
        limited(over)
            .with_stream_search(stream)
            .with_bm25_stream(stream)
    };
    let links = [("one", &fleet.primary), ("other", &fleet.steady)].map(|(name, second)| {
        let mut below = streamed(fleet.coordinator_of(&[&fleet.shard_0, second]));
        for level in 0.. {
            let relay = RelayService::new(std::sync::Arc::new(below));
            let relay = relay.into_server(pipestream_search::MAX_MESSAGE_BYTES);
            let link = serve_in_process(relay).0;
            let address = format!("in-process://{name}-{level}");
            if level + 1 == relays {
                return (address, link);
            }
            below = streamed(fleet.coordinator_of(&[&address])).with_link(&address, link);
        }
        unreachable!("the last level returns")
    });
    let [(one, to_one), (other, to_other)] = links;
    streamed(fleet.coordinator_of(&[&one]))
        .with_link(&one, to_one)
        .with_link(&other, to_other)
        .with_replicas(vec![Some(other)])
}
