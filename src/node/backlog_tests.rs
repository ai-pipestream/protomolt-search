//! What a stream does when its reader lags: nothing waits, memory stays
//! within the shared budget, and only the stream that needs more ends.

use super::*;
use crate::pb::{stream_search_response::Payload, StreamSearchBatch, StreamSearchResponse};
use tokio_stream::StreamExt;

type Tx = BacklogTx<StreamSearchResponse>;
type Rx = BacklogRx<StreamSearchResponse>;

const ROWS: usize = 100;

fn batch(first: u64) -> StreamSearchResponse {
    let hits = (first..first + ROWS as u64)
        .flat_map(|id| [&id.to_le_bytes()[..], &1.0f32.to_le_bytes()].concat())
        .collect();
    StreamSearchResponse {
        payload: Some(Payload::Batch(StreamSearchBatch {
            hits,
            identities: Vec::new(),
        })),
    }
}

fn batch_bytes() -> u64 {
    batch(0).encoded_len() as u64
}

/// Send until the stream refuses, and return how many batches it took.
fn fill(tx: &Tx, most: usize) -> usize {
    (0..most)
        .take_while(|&i| tx.send(batch(i as u64)).is_ok())
        .count()
}

/// Read to the end: the batches, and the error the stream ended with.
async fn drain(mut rx: Rx) -> (usize, Option<Status>) {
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

#[tokio::test]
async fn unread_messages_past_the_free_ones_are_charged_until_they_are_read() {
    let budget = StreamBacklog::new(10 * batch_bytes());
    let (tx, mut rx) = backlog(&budget);
    assert_eq!(fill(&tx, FREE_MESSAGES), FREE_MESSAGES);
    assert_eq!(budget.used(), 0, "a reader that keeps up costs nothing");
    assert_eq!(fill(&tx, 3), 3);
    assert_eq!(budget.used(), 3 * batch_bytes());
    // The free messages were sent first, so they are read first.
    for _ in 0..FREE_MESSAGES {
        rx.next().await.unwrap().unwrap();
    }
    assert_eq!(budget.used(), 3 * batch_bytes());
    rx.next().await.unwrap().unwrap();
    assert_eq!(budget.used(), 2 * batch_bytes());
    assert!(!tx.is_idle());
    rx.next().await.unwrap().unwrap();
    rx.next().await.unwrap().unwrap();
    assert_eq!(budget.used(), 0);
    assert!(tx.is_idle());
}

#[tokio::test]
async fn only_the_stream_that_finds_no_room_ends_and_it_ends_with_the_reason() {
    let budget = StreamBacklog::new(5 * batch_bytes());
    let (slow, slow_rx) = backlog(&budget);
    let (healthy, healthy_rx) = backlog(&budget);
    let taken = fill(&slow, 1000);
    assert_eq!(taken, FREE_MESSAGES + 5);
    assert_eq!(slow.send(batch(0)), Err(Refused::Behind));
    assert!(!slow.offer(batch(0)), "a stream with a hole sends no floor");

    // A stream that keeps up is served while the budget is used up.
    assert_eq!(fill(&healthy, FREE_MESSAGES), FREE_MESSAGES);
    healthy.finish(Ok(batch(0))).unwrap();
    drop(healthy);
    let (batches, error) = drain(healthy_rx).await;
    assert_eq!(batches, FREE_MESSAGES + 1);
    assert!(error.is_none(), "{error:?}");

    // The slow one gets all that was waiting, then the reason, even where its
    // scan reports success.
    slow.finish(Ok(batch(0))).unwrap();
    drop(slow);
    let (batches, error) = drain(slow_rx).await;
    assert_eq!(batches, taken);
    let error = error.expect("the stream has a hole");
    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
    assert!(error.message().contains("--stream-backlog-mib"), "{error}");
    assert_eq!(budget.used(), 0);
}

/// Room that comes back does not hide the message that was refused.
#[tokio::test]
async fn a_stream_with_a_hole_takes_nothing_more_once_there_is_room_again() {
    let budget = StreamBacklog::new(batch_bytes());
    let (tx, mut rx) = backlog(&budget);
    let taken = fill(&tx, 1000);
    for _ in 0..taken {
        rx.next().await.unwrap().unwrap();
    }
    assert!(tx.is_idle());
    assert_eq!(tx.send(batch(0)), Err(Refused::Behind));
    tx.finish(Err(Status::internal("the scan's own report")))
        .unwrap();
    let last = rx.next().await.unwrap().unwrap_err();
    assert_eq!(last.code(), tonic::Code::ResourceExhausted, "{last}");
}

#[tokio::test]
async fn a_client_that_leaves_gives_its_bytes_back_and_closes_the_stream() {
    let budget = StreamBacklog::new(100 * batch_bytes());
    let (tx, rx) = backlog(&budget);
    fill(&tx, FREE_MESSAGES + 50);
    assert_eq!(budget.used(), 50 * batch_bytes());
    drop(rx);
    assert_eq!(budget.used(), 0);
    tx.closed().await;
    assert!(tx.is_closed());
    assert_eq!(tx.send(batch(0)), Err(Refused::Closed));
    assert_eq!(tx.finish(Ok(batch(0))), Err(Refused::Closed));
    assert_eq!(budget.used(), 0);
}

/// A floor is worth sending only to a reader that will see it soon, and the
/// last message always has room.
#[tokio::test]
async fn an_offer_takes_free_room_only_and_the_last_message_needs_none() {
    let budget = StreamBacklog::new(100 * batch_bytes());
    let (tx, rx) = backlog(&budget);
    assert!(tx.offer(batch(0)));
    assert_eq!(fill(&tx, FREE_MESSAGES - 1), FREE_MESSAGES - 1);
    assert!(!tx.offer(batch(0)));
    assert_eq!(fill(&tx, 100), 100);
    tx.finish(Ok(batch(0))).unwrap();
    drop(tx);
    let (batches, error) = drain(rx).await;
    assert_eq!(batches, FREE_MESSAGES + 101);
    assert!(error.is_none(), "{error:?}");
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn drained_resolves_once_the_reader_has_all_of_it_or_is_gone() {
    let budget = StreamBacklog::new(100 * batch_bytes());
    let (tx, mut rx) = backlog(&budget);
    tx.drained().await;
    assert_eq!(fill(&tx, 3), 3);
    let waiter = tokio::spawn({
        let tx = tx.clone();
        async move { tx.drained().await }
    });
    for left in [2, 1, 0] {
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "{} messages are unread", left + 1);
        rx.next().await.unwrap().unwrap();
    }
    waiter.await.unwrap();
    assert_eq!(fill(&tx, 3), 3);
    let waiter = tokio::spawn(async move { tx.drained().await });
    drop(rx);
    waiter.await.unwrap();
}
