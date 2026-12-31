use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::task::Poll;

use tonic::metadata::MetadataValue;
use tonic::Code;

use super::*;

fn call(writer: u8, number: u64, still_open: &[u64]) -> MetadataMap {
    let name = WriteCall {
        writer: vec![writer; 16],
        number,
        still_open: still_open.to_vec(),
        ..WriteCall::default()
    };
    let mut metadata = MetadataMap::new();
    let value = MetadataValue::from_bytes(&name.encode_to_vec());
    metadata.insert_bin(WRITE_CALL_METADATA, value);
    metadata
}

fn open_writes() -> OpenWrites {
    OpenWrites::behind(Keepalive::from_millis(1_000, 2_000))
}

async fn is_ready<F: Future>(mut future: Pin<&mut F>) -> bool {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_ready())).await
}

#[tokio::test]
async fn a_call_that_is_over_ends_and_finishes_before_the_next_goes_on() {
    let writes = open_writes();
    let old = writes.begin(&call(1, 1, &[])).await.unwrap().unwrap();
    let still_stores = Arc::clone(&old);
    let (next, metadata) = (writes.clone(), call(1, 2, &[]));
    let mut next = pin!(next.begin(&metadata));
    {
        let mut end = pin!(old.end());
        assert!(!is_ready(end.as_mut()).await);
        assert!(!is_ready(next.as_mut()).await);
        assert_eq!(end.await.code(), Code::Aborted);
    }
    drop(old);
    assert!(!is_ready(next.as_mut()).await);
    drop(still_stores);
    next.await.unwrap().unwrap();
}

#[tokio::test]
async fn nobody_ends_a_call_that_its_sender_waits_for_or_that_is_another_s() {
    let writes = open_writes();
    let waits = writes.begin(&call(1, 1, &[])).await.unwrap().unwrap();
    let other = writes.begin(&call(2, 1, &[])).await.unwrap().unwrap();
    writes.begin(&call(1, 2, &[1])).await.unwrap();
    writes.begin(&call(3, 9, &[])).await.unwrap();
    assert!(writes.begin(&MetadataMap::new()).await.unwrap().is_none());
    for open in [&waits, &other] {
        assert!(!is_ready(pin!(open.end())).await);
    }
}

/// It was held up on its way, while the next one took another connection and has finished.
#[tokio::test]
async fn a_call_that_comes_after_its_end_is_refused() {
    let writes = open_writes();
    writes.begin(&call(1, 5, &[3])).await.unwrap();
    let late = writes.begin(&call(1, 4, &[3])).await.err().unwrap();
    assert_eq!(late.code(), Code::Aborted);
    writes.begin(&call(1, 3, &[])).await.unwrap();
}

/// The node closes a silent connection within 3 s. What it knows of a writer goes some time
/// after that, or there would be more with each process that ever wrote.
#[tokio::test(start_paused = true)]
async fn a_writer_is_known_for_as_long_as_a_late_call_can_come() {
    let writes = open_writes();
    let open = writes.begin(&call(2, 1, &[])).await.unwrap();
    writes.begin(&call(1, 1, &[])).await.unwrap();
    writes.begin(&call(1, 3, &[])).await.unwrap();
    for _ in 0..3 {
        // Each arrival begins the time anew, also one that is refused.
        tokio::time::advance(Duration::from_millis(5_900)).await;
        assert!(writes.begin(&call(1, 2, &[])).await.is_err());
    }
    tokio::time::advance(Duration::from_secs(6)).await;
    writes.begin(&call(3, 1, &[])).await.unwrap();
    let known = |writer: u8| {
        writes
            .writers
            .lock()
            .unwrap()
            .contains_key(&vec![writer; 16])
    };
    assert!(!known(1) && known(2) && known(3));
    drop(open);
}

/// The connection closed before it had taken all of the call, so the call went out again.
#[tokio::test]
async fn a_call_that_arrives_twice_ends_its_first_arrival() {
    let writes = open_writes();
    let first = writes.begin(&call(1, 1, &[])).await.unwrap().unwrap();
    let metadata = call(1, 1, &[]);
    let mut again = pin!(writes.begin(&metadata));
    assert!(!is_ready(again.as_mut()).await);
    first.end().await;
    drop(first);
    again.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_name_that_is_none_is_refused() {
    let writes = open_writes();
    let mut metadata = call(1, 1, &[]);
    let short = WriteCall::default().encode_to_vec();
    for name in [&short[..], &[0xff]] {
        metadata.insert_bin(WRITE_CALL_METADATA, MetadataValue::from_bytes(name));
        let refused = writes.begin(&metadata).await.err().unwrap();
        assert_eq!(refused.code(), Code::InvalidArgument);
    }
}
