//! A shard with two copies whose answering copy pauses: only that copy is
//! told the bar, nothing the other one says counts before or after the
//! pause, and when the copy that paused is lost its answer stands and the
//! other copy is not asked for it again.

use super::*;

/// The requests a copy got: how many bars, and whether it was stopped.
fn asked(requests: &mut mpsc::Receiver<StreamSearchRequest>) -> (Vec<StreamWidenBar>, bool) {
    let (mut bars, mut stopped) = (Vec::new(), false);
    while let Ok(request) = requests.try_recv() {
        match request.payload {
            Some(stream_search_request::Payload::WidenBar(bar)) => bars.push(bar),
            Some(stream_search_request::Payload::Stop(_)) => stopped = true,
            _ => {}
        }
    }
    (bars, stopped)
}

/// What the copy that lost the race still has queued: rows better than any
/// other, a pause of its own with scores that would raise the bar, and the
/// end of its scan.
fn leftovers() -> Vec<StreamSearchResponse> {
    vec![
        one_row(99, 0.99, b"lost"),
        unsettled(1, &[0.99, 0.98]),
        settled(1, &[0.99, 0.98], 1),
    ]
}

/// Shard A's two copies race and one of them sends first.
struct Raced {
    winner: CopyTag,
    loser: CopyTag,
    replica_asked: mpsc::Receiver<StreamSearchRequest>,
    replica_wins: bool,
}

impl Raced {
    fn start(run: &mut StreamRun<'_>, replica_wins: bool) -> Self {
        let (replica, replica_asked) = run.fanout.race_stand_in(0);
        let (winner, loser) = if replica_wins {
            (replica, A)
        } else {
            (A, replica)
        };
        Self {
            winner,
            loser,
            replica_asked,
            replica_wins,
        }
    }

    /// What the winner was asked, and the loser.
    fn asked(&mut self, primary: &mut mpsc::Receiver<StreamSearchRequest>) -> [Asked; 2] {
        let (primary, replica) = (asked(primary), asked(&mut self.replica_asked));
        if self.replica_wins {
            [replica, primary]
        } else {
            [primary, replica]
        }
    }
}

type Asked = (Vec<StreamWidenBar>, bool);

const BAR: StreamWidenBar = StreamWidenBar { score: Some(0.4) };

#[tokio::test(start_paused = true)]
async fn only_the_copy_that_won_the_race_is_told_the_bar_and_only_its_rows_count() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    for (replica_wins, b_first) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("replica_wins={replica_wins} b_first={b_first}");
        let (mut run, mut shards) = two_shard_run_over(query(&filters), 32);
        let mut raced = Raced::start(&mut run, replica_wins);
        if b_first {
            send(&shards, B, from_b()).await;
        }
        send(&shards, raced.winner, from_a()).await;
        send(&shards, raced.loser, leftovers()).await;
        take(&mut run, &coordinator).await.unwrap();
        assert!(!run.fanout.racing(0), "{case}");
        if !b_first {
            assert_eq!(raced.asked(&mut shards.requests[0])[0], (vec![], false));
            send(&shards, B, from_b()).await;
            take(&mut run, &coordinator).await.unwrap();
        } else {
            let [winner, loser] = raced.asked(&mut shards.requests[0]);
            assert_eq!(winner, (vec![BAR], false), "{case}");
            assert_eq!(loser, (vec![], true), "{case}");
        }
        // The loser's leftovers go on after the bar is out.
        send(&shards, raced.loser, leftovers()).await;
        let more = vec![one_row(2, 0.85, b"a2"), settled(2, &[0.9, 0.5], 1)];
        send(&shards, raced.winner, more).await;
        send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
        run.collect(&coordinator).await.unwrap();
        if !b_first {
            let [winner, loser] = raced.asked(&mut shards.requests[0]);
            assert_eq!(winner, (vec![BAR], false), "{case}");
            assert_eq!(loser.0, [], "{case}");
        }
        assert_eq!(bars(&mut shards.requests[1]), [BAR], "{case}");
        let result = run.finish(&coordinator).await.unwrap();
        assert_eq!(ids(&result), [1, 2], "{case}");
        assert_eq!(skipped(&result), 0, "{case}");
        let outcome = coordinator.request_outcome().unwrap();
        assert_eq!(outcome.coverage.shards_complete, 2, "{case}");
    }
}

/// The copy that won pauses and is then lost, before the bar or after it,
/// with or without more rows. What it had sent is the shard's answer.
#[tokio::test(start_paused = true)]
async fn the_answer_of_a_race_winner_that_is_lost_while_it_waits_stands() {
    let filters = RequestFilters::default();
    for replica_wins in [true, false] {
        for (told, more) in [(false, false), (true, false), (true, true)] {
            let case = format!("replica_wins={replica_wins} told={told} more={more}");
            // A query that takes no partial answer: this one is not partial.
            let coordinator = scoped(false);
            let (mut run, mut shards) = two_shard_run_over(query(&filters), 32);
            let raced = Raced::start(&mut run, replica_wins);
            send(&shards, raced.winner, from_a()).await;
            if told {
                send(&shards, B, from_b()).await;
            }
            take(&mut run, &coordinator).await.unwrap();
            if more {
                send(&shards, raced.winner, vec![one_row(2, 0.85, b"a2")]).await;
            }
            let away = Err(Status::unavailable("the copy went away"));
            shards.replies.send((raced.winner, away)).await.unwrap();
            send(&shards, raced.loser, leftovers()).await;
            if !told {
                send(&shards, B, from_b()).await;
            }
            take(&mut run, &coordinator).await.unwrap();
            assert!(run.completion.failed_over[0].is_none(), "{case}");
            assert_eq!(bars(&mut shards.requests[1]), [BAR], "{case}");
            send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
            run.collect(&coordinator).await.unwrap();
            let result = run.finish(&coordinator).await.unwrap();
            let rows = if more { [1, 2] } else { [1, 11] };
            assert_eq!(ids(&result), rows, "{case}");
            assert_eq!(skipped(&result), 1, "{case}");
            let outcome = coordinator.request_outcome().unwrap();
            assert_eq!(outcome.status, QueryStatus::Success, "{case}");
            assert_eq!(outcome.coverage.shards_complete, 2, "{case}");
        }
    }
}

/// The primary fails while it still scans and its replica takes over: the
/// replica pauses and is told the bar, and a pause the primary had queued
/// is not taken for the replica's.
#[tokio::test(start_paused = true)]
async fn a_copy_that_took_over_pauses_in_place_of_the_one_that_failed() {
    let coordinator = scoped(false);
    let filters = RequestFilters::default();
    let (mut run, mut shards) = two_shard_run_over(query(&filters), 32);
    send(&shards, A, vec![one_row(5, 0.95, b"a")]).await;
    take(&mut run, &coordinator).await.unwrap();
    let replica = run.fanout.answer_with_replica(0);
    run.set_rows_aside(0, &Status::unavailable("the primary went away"));
    send(&shards, B, from_b()).await;
    send(&shards, A, leftovers()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(bars(&mut shards.requests[1]), [], "A has yet to pause");
    send(&shards, replica, from_a()).await;
    take(&mut run, &coordinator).await.unwrap();
    assert_eq!(bars(&mut shards.requests[0]), [BAR]);
    assert_eq!(bars(&mut shards.requests[1]), [BAR]);
    let more = vec![one_row(2, 0.85, b"a2"), settled(2, &[0.9, 0.5], 1)];
    send(&shards, replica, more).await;
    send(&shards, B, vec![settled(1, &[0.8, 0.4], 1)]).await;
    run.collect(&coordinator).await.unwrap();
    let result = run.finish(&coordinator).await.unwrap();
    assert_eq!((ids(&result), skipped(&result)), (vec![1, 2], 0));
}
