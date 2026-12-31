//! A relay's paused children whose wait ends without the parent's bar: the
//! relay's time for them runs out, a child's stream fails, or a child sends
//! rows nobody told it to.

use super::*;
use pipestream_search::coordinator::FanoutLimits;
use pipestream_search::harness::TEST_MODEL;
use tonic::Code;

/// A relay over `leaves` that waits `shard_timeout` for its children.
async fn relay_waiting(leaves: Vec<String>, shard_timeout: Duration) -> String {
    let limits = FanoutLimits {
        shard_timeout,
        ..Default::default()
    };
    let below = CoordinatorServiceImpl::new(leaves)
        .with_vector_field("vector", TEST_MODEL)
        .with_limits(limits);
    pipestream_search::harness::start_relay_over(below).await.0
}

async fn two_shards(tag: &str) -> (Vec<Shard>, Vec<String>) {
    let mut shards = Vec::new();
    for at in 0..2 {
        shards.push(shard(tag, at, None).await);
    }
    let addrs = shards.iter().map(|it| it.addr.clone()).collect();
    (shards, addrs)
}

/// The rows shard `addr` sends for `q` before it pauses.
async fn rows_to_pause(addr: &str, q: u64) -> BTreeMap<u64, u32> {
    let mut talk = Talk::open(addr, start(q, offer(60_000))).await;
    talk.paused().await;
    talk.rows
}

/// The relay's time for its children runs out while they wait for a bar
/// that does not come: what each paused child sent is its whole answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_child_keeps_its_first_answer_when_the_relays_time_is_up() {
    let (shards, addrs) = two_shards("relay_time").await;
    let q = widening_query(&addrs[0], 0).await;
    let relay = relay_waiting(addrs, Duration::from_secs(2)).await;
    let mut talk = Talk::open(&relay, start(q, offer(60_000))).await;
    let paused = talk.paused().await;
    let first = talk.rows.clone();
    let summary = tokio::time::timeout(Duration::from_secs(30), talk.summary())
        .await
        .expect("the relay's own time ends the wait");
    assert!(summary.certified(), "{summary:?}");
    assert_eq!(summary.coverage.unwrap().shards_complete, 2);
    assert_eq!(talk.rows, first);
    assert_eq!(summary.emitted, first.len() as u64);
    let widening = summary.widening.unwrap();
    assert_eq!(widening.went_on, 0);
    assert_eq!(widening.paused, paused.widening.unwrap().paused);
    drop(shards);
}

/// A paused child whose stream then fails has given its answer: the relay
/// takes what it sent up to its pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_child_whose_stream_fails_keeps_its_first_answer() {
    let (shards, addrs) = two_shards("relay_fails").await;
    let q = widening_query(&addrs[0], 0).await;
    let first = rows_to_pause(&addrs[0], q).await;
    shards[0].faults.pause_then_fail(Code::Unavailable);
    let relay = relay(addrs).await;
    let mut talk = Talk::open(&relay, start(q, offer(60_000))).await;
    let summary = match talk.next().await.unwrap() {
        Said::Unsettled(_) => {
            talk.bar(None).await;
            talk.summary().await
        }
        Said::Summary(summary) => summary,
        other => panic!("{other:?}"),
    };
    assert!(summary.certified(), "{summary:?}");
    assert_eq!(summary.coverage.unwrap().shards_complete, 2);
    assert_eq!(summary.emitted, talk.rows.len() as u64);
    for (id, score) in &first {
        assert_eq!(talk.rows.get(id), Some(score), "row {id} of the pause");
    }
    shards[0].faults.heal();
}

/// A paused child that sends rows before it is told to go on, to a caller
/// whose offer did not say it takes them, breaks the rule the relay's answer
/// rests on: the stream fails and says why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_child_that_sends_rows_untold_fails_the_stream() {
    let (shards, addrs) = two_shards("relay_untold").await;
    let q = widening_query(&addrs[0], 0).await;
    shards[0].faults.rows_after_pause();
    let relay = relay(addrs).await;
    let waits = StreamWidenOffer {
        rows_before_bar: false,
        ..offer(60_000).unwrap()
    };
    let mut talk = Talk::open(&relay, start(q, Some(waits))).await;
    let failed = async {
        loop {
            match talk.next().await {
                Err(error) => break error,
                Ok(Said::Unsettled(_)) => {}
                Ok(other) => panic!("{other:?}"),
            }
        }
    };
    let error = tokio::time::timeout(Duration::from_secs(60), failed)
        .await
        .expect("the relay ends the stream");
    assert!(
        error.message().contains("while its scan was paused"),
        "{error}"
    );
    shards[0].faults.heal();
}
