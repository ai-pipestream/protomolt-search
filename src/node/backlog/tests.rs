//! What a stream does when its client lags: a scan that runs is never held
//! back, a large one waits its turn before it starts, and only a client that
//! stopped reading loses its stream, once others need the memory.

use super::*;
use crate::pb::{stream_search_response::Payload, StreamSearchBatch, StreamSearchResponse};
use std::future::Future;
use std::time::Duration;
use tokio_stream::StreamExt;

type Tx = BacklogTx<StreamSearchResponse>;
type Rx = BacklogRx<StreamSearchResponse>;

const ROWS: usize = 100;
const STOPPED: Duration = Duration::from_secs(30);

fn batch(first: u64) -> StreamSearchResponse {
    let hits = (first..first + ROWS as u64)
        .flat_map(|id| [&id.to_le_bytes()[..], &1.0f32.to_le_bytes()].concat())
        .collect();
    StreamSearchResponse {
        payload: Some(Payload::Batch(StreamSearchBatch {
            hits,
            identities: Vec::new(),
            opportunistic: false,
        })),
    }
}

fn batch_bytes() -> u64 {
    batch(0).encoded_len() as u64
}

fn fill(tx: &Tx, batches: u64) {
    for i in 0..batches {
        tx.send(batch(i)).unwrap();
    }
}

/// Read to the end: the batches, and the error the stream ended with.
async fn drain(mut rx: Rx) -> (u64, Option<Status>) {
    let mut batches = 0;
    while let Some(message) = rx.next().await {
        match message {
            Ok(_) => batches += 1,
            Err(status) => {
                assert!(rx.next().await.is_none(), "nothing follows the error");
                return (batches, Some(status));
            }
        }
    }
    (batches, None)
}

/// Room that must be there, or come without anyone's help.
async fn room(tx: &Tx, bytes: u64) -> Room<StreamSearchResponse> {
    let room = tokio::time::timeout(2 * STOPPED, tx.make_room(bytes)).await;
    room.expect("there is room").unwrap()
}

/// Whether `future` is still waiting after everything else that can run ran.
async fn waits<F: Future + Unpin>(future: &mut F) -> bool {
    tokio::time::timeout(Duration::from_millis(1), future)
        .await
        .is_err()
}

#[tokio::test]
async fn what_waits_is_held_until_it_is_read_or_the_client_leaves() {
    let budget = StreamBacklog::new(100 * batch_bytes());
    let (tx, mut rx) = backlog(&budget);
    fill(&tx, 3);
    assert_eq!(budget.used(), 3 * batch_bytes());
    rx.next().await.unwrap().unwrap();
    assert_eq!(budget.used(), 2 * batch_bytes());
    assert!(!tx.is_idle());
    drop(rx);
    assert_eq!(budget.used(), 0);
    tx.closed().await;
    assert!(tx.is_closed());
    assert_eq!(tx.read_out().await, Err(Refused::Closed));
    assert_eq!(tx.send(batch(0)), Err(Refused::Closed));
    assert_eq!(tx.finish(Ok(batch(0))), Err(Refused::Closed));
    assert_eq!(budget.used(), 0);
}

/// A scan that runs holds its shard's lock, so it neither waits nor fails for
/// want of memory, and its client gets every row.
#[tokio::test]
async fn a_running_scan_goes_over_a_budget_that_is_used_up() {
    let budget = StreamBacklog::new(5 * batch_bytes());
    let (tx, rx) = backlog(&budget);
    fill(&tx, 500);
    assert_eq!(budget.used(), 500 * batch_bytes());
    tx.finish(Ok(batch(0))).unwrap();
    drop(tx);
    assert_eq!(drain(rx).await.0, 501);
    assert_eq!(budget.used(), 0);
}

/// A floor is worth sending only to a client that has read everything else.
#[tokio::test]
async fn an_offer_goes_only_to_a_client_that_keeps_up() {
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    assert!(tx.offer(batch(0)));
    assert!(!tx.offer(batch(1)));
    rx.next().await.unwrap().unwrap();
    assert!(tx.offer(batch(2)));
}

#[tokio::test]
async fn an_answer_that_is_not_large_starts_whatever_the_budget_says() {
    let budget = StreamBacklog::new(STARTS_AT_ONCE);
    let (_slow, _unread) = {
        let (tx, rx) = backlog(&budget);
        fill(&tx, 1 + STARTS_AT_ONCE / batch_bytes());
        (tx, rx)
    };
    assert!(budget.used() > budget.limit());
    let (tx, _rx) = backlog::<StreamSearchResponse>(&budget);
    let mut room = Box::pin(tx.make_room(STARTS_AT_ONCE));
    assert!(!waits(&mut room).await);
}

/// Room is kept while the scan runs, and then only what is unread is held.
#[tokio::test]
async fn a_large_scan_waits_its_turn_and_holds_nothing_until_then() {
    let large = 4 * STARTS_AT_ONCE;
    let budget = StreamBacklog::new(2 * large);
    let (first, mut first_rx) = backlog(&budget);
    let (second, _second_rx) = backlog::<StreamSearchResponse>(&budget);
    let (third, _third_rx) = backlog::<StreamSearchResponse>(&budget);
    let first_room = room(&first, large).await;
    let second_room = room(&second, large).await;
    assert_eq!(budget.used(), 2 * large);
    let mut waiting = Box::pin(third.make_room(large));
    assert!(waits(&mut waiting).await);
    assert_eq!(budget.used(), 2 * large, "a scan that waits holds nothing");

    // What the scan sends comes out of its room.
    fill(&first, 2);
    assert_eq!(budget.used(), 2 * large);
    drop(first_room);
    assert_eq!(budget.used(), large + 2 * batch_bytes());
    assert!(waits(&mut waiting).await, "two batches are unread");
    first_rx.next().await.unwrap().unwrap();
    first_rx.next().await.unwrap().unwrap();
    let third_room = waiting.await.unwrap();
    assert_eq!(budget.used(), 2 * large);
    drop((second_room, third_room));
    assert_eq!(budget.used(), 0);
}

/// First come first served, and one that gives up does not hold up the next.
#[tokio::test]
async fn the_line_goes_on_when_one_that_waits_leaves() {
    let large = 4 * STARTS_AT_ONCE;
    let budget = StreamBacklog::new(2 * large);
    let streams: Vec<(Tx, Rx)> = (0..4).map(|_| backlog(&budget)).collect();
    // Half a room is left: too little for a large scan, enough for a small one.
    let _a = room(&streams[0].0, large).await;
    let _b = room(&streams[1].0, large / 2).await;
    let mut wide = Box::pin(streams[2].0.make_room(large));
    let mut narrow = Box::pin(streams[3].0.make_room(large / 2));
    assert!(waits(&mut wide).await);
    assert!(waits(&mut narrow).await, "no one overtakes");
    drop(wide);
    assert!(!waits(&mut narrow).await);
}

#[tokio::test]
async fn a_client_that_leaves_the_line_is_not_waited_for() {
    let budget = StreamBacklog::new(STARTS_AT_ONCE);
    let running: Vec<(Tx, Rx)> = (0..2).map(|_| backlog(&budget)).collect();
    let _a = room(&running[0].0, u64::MAX).await;
    let _b = room(&running[1].0, u64::MAX).await;
    let (tx, rx) = backlog::<StreamSearchResponse>(&budget);
    let mut room = Box::pin(tx.make_room(u64::MAX));
    assert!(waits(&mut room).await);
    drop(rx);
    assert!(matches!(room.await, Err(Refused::Closed)));
    assert_eq!(budget.used(), budget.limit());
}

/// Every scan of a crowd asks for more than there is. As a scan that waits
/// holds nothing, those that run end and let the others in.
#[tokio::test(start_paused = true)]
async fn a_crowd_of_large_scans_gets_through_a_small_budget() {
    let budget = StreamBacklog::new(STARTS_AT_ONCE);
    let all: Vec<_> = (0..200)
        .map(|_| {
            let (tx, rx) = backlog(&budget);
            let scan = tokio::spawn(async move {
                let room = tx.make_room(10 * STARTS_AT_ONCE).await.unwrap();
                fill(&tx, 300);
                drop(room);
                tx.finish(Ok(batch(0))).unwrap();
                tx.read_out().await
            });
            (scan, tokio::spawn(drain(rx)))
        })
        .collect();
    let ended = tokio::time::timeout(Duration::from_secs(3600), async {
        for (scan, client) in all {
            let (batches, error) = client.await.unwrap();
            assert!(error.is_none(), "{error:?}");
            assert_eq!(batches, 301);
            assert_eq!(scan.await.unwrap(), Ok(()));
        }
    });
    ended.await.expect("no scan waits for another that waits");
    assert_eq!(budget.used(), 0);
}

/// A client that takes nothing keeps its stream until others need the memory,
/// and then only one that has taken nothing for long loses it.
#[tokio::test(start_paused = true)]
async fn only_a_client_that_stopped_reading_is_let_go_and_only_for_others() {
    let budget = StreamBacklog::letting_go_after(8 * STARTS_AT_ONCE, STOPPED);
    let half = 4 * STARTS_AT_ONCE;
    let batches = half / batch_bytes() + 1;
    let (stopped, stopped_rx) = backlog(&budget);
    let (slow, mut slow_rx) = backlog(&budget);
    fill(&stopped, batches);
    let mut stopped_out = Box::pin(stopped.read_out());
    tokio::time::timeout(100 * STOPPED, &mut stopped_out)
        .await
        .expect_err("nobody needs the memory");

    // The other client leaves nearly as much unread, and there is no room for
    // a large scan. That costs the first one its stream, at once.
    fill(&slow, batches - 2);
    let slow_out = tokio::spawn({
        let slow = slow.clone();
        async move { slow.read_out().await }
    });
    let (tx, _rx) = backlog::<StreamSearchResponse>(&budget);
    let asked = Instant::now();
    let mut large = Box::pin(room(&tx, half));
    assert!(waits(&mut large).await);
    let end = tokio::time::timeout(STOPPED, &mut stopped_out).await;
    assert_eq!(end.expect("others need the memory"), Err(Refused::LetGo));
    drop(stopped_out);
    let large = large.await;
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "it had long stopped"
    );

    // Now a scan waits for the other client, which takes one message shortly
    // before it would count as stopped, again and again.
    let (waiter, _rx) = backlog::<StreamSearchResponse>(&budget);
    let waiting = tokio::spawn(async move { drop(waiter.make_room(half).await.unwrap()) });
    for _ in 0..20 {
        tokio::time::sleep(STOPPED * 9 / 10).await;
        slow_rx.next().await.unwrap().unwrap();
    }
    assert!(!waiting.is_finished() && !slow_out.is_finished());
    drop(large);
    waiting.await.unwrap();
    assert!(!slow_out.is_finished(), "a slow client keeps its stream");

    // The one that was let go gets the reason, and nothing after it.
    assert_eq!(stopped.send(batch(0)), Err(Refused::LetGo));
    assert_eq!(stopped.finish(Ok(batch(0))), Err(Refused::LetGo));
    assert_eq!(stopped.read_out().await, Err(Refused::LetGo));
    assert!(!stopped.offer(batch(0)));
    drop(stopped);
    let (read, error) = drain(stopped_rx).await;
    assert_eq!(read, 0, "what it did not read was dropped");
    let error = error.expect("the stream has a hole");
    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
    assert!(error.message().contains("--stream-backlog-mib"), "{error}");
}

/// As many are let go as it takes, not all that stopped.
#[tokio::test(start_paused = true)]
async fn no_more_clients_are_let_go_than_the_memory_needs() {
    let budget = StreamBacklog::letting_go_after(10 * batch_bytes(), STOPPED);
    let streams: Vec<(Tx, Rx)> = (0..4).map(|_| backlog(&budget)).collect();
    for (tx, _) in &streams {
        fill(tx, 4);
    }
    assert!(budget.is_short());
    let outs: Vec<_> = streams
        .iter()
        .map(|(tx, _)| {
            let tx = tx.clone();
            tokio::spawn(async move { tx.read_out().await })
        })
        .collect();
    tokio::time::sleep(10 * STOPPED).await;
    let let_go = outs.iter().filter(|out| out.is_finished()).count();
    assert_eq!(let_go, 2, "16 batches wait, 10 fit");
    assert_eq!(budget.used(), 8 * batch_bytes());
}

#[tokio::test]
async fn trimmed_rows_give_their_memory_back_and_the_rest_stays_in_order() {
    let budget = StreamBacklog::default();
    let (tx, mut rx) = backlog(&budget);
    let keep_even = |message: &mut StreamSearchResponse| {
        let Some(Payload::Batch(batch)) = &message.payload else {
            unreachable!("a batch");
        };
        batch.hits[0].is_multiple_of(2)
    };
    fill(&tx, 10);
    tx.trim(keep_even);
    assert_eq!(budget.used(), 10 * batch_bytes(), "not worth a look yet");

    let most = STARTS_AT_ONCE / batch_bytes();
    fill(&tx, most - 9);
    tx.trim(keep_even);
    let left = 5 + (most - 9).div_ceil(2);
    assert_eq!(budget.used(), left * batch_bytes());
    // The next look is due once as many bytes came in as are left, or as many
    // as the first look waited for.
    tx.trim(|_| panic!("too soon"));

    tx.finish(Err(Status::internal("the end"))).unwrap();
    drop(tx);
    let mut firsts = Vec::new();
    while let Some(Ok(message)) = rx.next().await {
        let Some(Payload::Batch(batch)) = message.payload else {
            unreachable!("a batch");
        };
        firsts.push(batch.hits[0]);
    }
    assert_eq!(firsts.len() as u64, left);
    assert_eq!(firsts[..7], [0, 2, 4, 6, 8, 0, 2]);
    assert!(rx.next().await.is_none());
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn read_out_resolves_once_the_client_has_all_of_it_or_is_gone() {
    let budget = StreamBacklog::default();
    let (tx, mut rx) = backlog(&budget);
    assert_eq!(tx.read_out().await, Ok(()));
    fill(&tx, 3);
    let out = tokio::spawn({
        let tx = tx.clone();
        async move { tx.read_out().await }
    });
    for left in [2, 1, 0] {
        tokio::task::yield_now().await;
        assert!(!out.is_finished(), "{} messages are unread", left + 1);
        rx.next().await.unwrap().unwrap();
    }
    assert_eq!(out.await.unwrap(), Ok(()));
    fill(&tx, 3);
    let out = tokio::spawn(async move { tx.read_out().await });
    tokio::task::yield_now().await;
    drop(rx);
    assert_eq!(out.await.unwrap(), Err(Refused::Closed));
}

/// The client of a scoped scan reads its first message, then those of the
/// other shards, then the rows. The scan waits for no room, and the time the
/// client spends on the others is not held against it, only what it takes
/// before the first message or after the second.
#[tokio::test(start_paused = true)]
async fn a_scan_whose_client_reads_others_first_neither_waits_nor_is_let_go() {
    let budget = StreamBacklog::letting_go_after(2 * STARTS_AT_ONCE, STOPPED);
    let (other, _other_rx) = backlog::<StreamSearchResponse>(&budget);
    let _full = other.take_room(3 * STARTS_AT_ONCE);
    for reads in [0, 1, 2] {
        let (tx, mut rx) = backlog(&budget);
        let room = tx.take_room(STARTS_AT_ONCE);
        assert_eq!(budget.used(), 4 * STARTS_AT_ONCE);
        fill(&tx, 3);
        drop(room);
        let began = Instant::now();
        for _ in 0..reads {
            tokio::time::sleep(STOPPED / 2).await;
            rx.next().await.unwrap().unwrap();
        }
        let ended = tokio::time::timeout(100 * STOPPED, tx.read_out()).await;
        if reads == 1 {
            ended.expect_err("the client waits for other shards");
        } else {
            assert_eq!(ended, Ok(Err(Refused::LetGo)), "{reads} read");
            assert_eq!(began.elapsed(), STOPPED + reads * STOPPED / 2);
        }
    }
}

/// Waiting for something to read takes nothing: every message is still there,
/// however often it is asked, and so is the end.
#[tokio::test(start_paused = true)]
async fn waiting_until_something_can_be_read_takes_nothing() {
    let (tx, mut rx) = backlog(&StreamBacklog::default());
    let wait = tokio::time::timeout(STOPPED, rx.ready()).await;
    wait.expect_err("nothing can be read yet");
    fill(&tx, 2);
    rx.ready().await;
    rx.ready().await;
    assert_eq!(rx.next().await.unwrap().unwrap(), batch(0));
    rx.ready().await;
    tx.finish(Ok(batch(2))).unwrap();
    drop(tx);
    let (rest, error) = drain(rx).await;
    assert!(rest == 2 && error.is_none(), "{rest} {error:?}");
    let (tx, mut rx) = backlog::<StreamSearchResponse>(&StreamBacklog::default());
    drop(tx);
    rx.ready().await;
    assert!(rx.next().await.is_none());
}

/// The task of the scan may not run again for a while. Its client has the last
/// message by then, and the stream is over for it.
#[tokio::test(start_paused = true)]
async fn a_stream_ends_with_its_last_message() {
    for last in [Ok(batch(0)), Err(Status::internal("the end"))] {
        let (tx, rx) = backlog(&StreamBacklog::default());
        fill(&tx, 2);
        let failed = last.is_err();
        tx.finish(last).unwrap();
        let read = tokio::time::timeout(STOPPED, drain(rx)).await;
        let (batches, error) = read.expect("the end waits for nobody");
        assert_eq!((batches, error.is_some()), (3 - u64::from(failed), failed));
        assert_eq!(tx.read_out().await, Ok(()), "it left with everything");
    }
    let (tx, rx) = backlog::<StreamSearchResponse>(&StreamBacklog::default());
    tx.finish(Ok(batch(0))).unwrap();
    drop(rx);
    assert_eq!(tx.read_out().await, Err(Refused::Closed));
}
