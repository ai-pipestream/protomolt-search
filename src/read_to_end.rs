//! A request stream that is read to its end even after the RPC has stopped
//! caring for it.
//!
//! A coordinator raises a shard's floor until it has read the shard's last
//! word, so some raises reach a shard whose scan is over. HTTP/2 counts
//! each small message a connection brings, and takes it off again only when
//! it is read: messages for a stream nobody reads stay counted for as long
//! as the connection lives, and once a few thousand have gathered the
//! library closes the connection, with every other call on it.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::time::Instant;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Status};

/// How long a sender may go on after its RPC let go of the stream, unless
/// the call's own time limit ends sooner. A sender has nothing more to say
/// once it reads the answer, about one round trip away, so this is a margin
/// far above any round trip and not a measured value. A sender that is still
/// going then has its stream reset and cannot hold the server; the answer,
/// which is complete by then, stays readable.
const LATE_LIMIT: Duration = Duration::from_secs(5);

/// The messages of `S`. Dropped before their end, the rest are read and
/// thrown away until the sender ends them, the call is cancelled or out of
/// time, or [`LATE_LIMIT`] passes.
pub(crate) struct ReadToEnd<S: Stream + Unpin + Send + 'static> {
    /// None once read to the end.
    messages: Option<S>,
    /// When the call's own time limit ends.
    deadline: Option<Instant>,
}

impl<S: Stream + Unpin + Send + 'static> ReadToEnd<S> {
    /// The messages of `request`, whose `grpc-timeout` started just now.
    pub(crate) fn new(request: Request<S>) -> Self {
        let timeout = crate::relay::grpc_timeout(request.metadata());
        Self {
            messages: Some(request.into_inner()),
            deadline: timeout.and_then(|timeout| Instant::now().checked_add(timeout)),
        }
    }
}

impl<M, S> ReadToEnd<S>
where
    S: Stream<Item = Result<M, Status>> + Unpin + Send + 'static,
{
    /// The next message, or none at the end.
    pub(crate) async fn message(&mut self) -> Result<Option<M>, Status> {
        self.next().await.transpose()
    }
}

impl<S: Stream + Unpin + Send + 'static> Stream for ReadToEnd<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let Some(messages) = self.messages.as_mut() else {
            return Poll::Ready(None);
        };
        let next = Pin::new(messages).poll_next(cx);
        if matches!(next, Poll::Ready(None)) {
            self.messages = None;
        }
        next
    }
}

impl<S: Stream + Unpin + Send + 'static> Drop for ReadToEnd<S> {
    fn drop(&mut self) {
        let Some(mut messages) = self.messages.take() else {
            return;
        };
        // Without a runtime the connection is gone too.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let limit = Instant::now() + LATE_LIMIT;
            let limit = self.deadline.map_or(limit, |deadline| deadline.min(limit));
            runtime.spawn(tokio::time::timeout_at(limit, async move {
                while messages.next().await.is_some() {}
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

    #[tokio::test(start_paused = true)]
    async fn messages_after_the_drop_are_read_until_the_sender_ends() {
        let (tx, rx) = mpsc::channel(1);
        let mut messages = ReadToEnd::new(Request::new(ReceiverStream::new(rx)));
        tx.send(1).await.unwrap();
        assert_eq!(messages.next().await, Some(1));
        drop(messages);
        // The channel holds one: these go through only if each is read.
        for late in 0..1_000 {
            tx.send(late).await.unwrap();
        }
        drop(tx);
    }

    /// How many messages of a sender that sends one every 100 ms for good
    /// are read after the drop, for a call with this `grpc-timeout`.
    async fn read_of_an_endless_sender(timeout: Option<Duration>) -> usize {
        let read = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&read);
        let every = tokio::time::interval(Duration::from_millis(100));
        let mut request = Request::new(IntervalStream::new(every).map(move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
        }));
        if let Some(timeout) = timeout {
            request.set_timeout(timeout);
        }
        drop(ReadToEnd::new(request));
        tokio::time::sleep(2 * LATE_LIMIT).await;
        // The stream, and with it the counter's other owner, is gone.
        assert_eq!(Arc::strong_count(&read), 1);
        read.load(Ordering::Relaxed)
    }

    #[tokio::test(start_paused = true)]
    async fn a_sender_that_never_ends_is_cut_off() {
        let most = LATE_LIMIT.as_millis() as usize / 100 + 1;
        let read = read_of_an_endless_sender(None).await;
        assert!((most - 1..=most).contains(&read), "{read}");
        let read = read_of_an_endless_sender(Some(4 * LATE_LIMIT)).await;
        assert!((most - 1..=most).contains(&read), "{read}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_shorter_time_limit_of_the_call_cuts_a_sender_off_sooner() {
        let read = read_of_an_endless_sender(Some(Duration::from_secs(1))).await;
        assert!((10..=11).contains(&read), "{read}");
    }

    #[tokio::test]
    async fn a_stream_read_to_its_end_is_let_go_at_once() {
        let held = Arc::new(());
        let owner = Arc::clone(&held);
        let mut messages = ReadToEnd::new(Request::new(tokio_stream::iter([1]).map(move |m| {
            let _owner = &owner;
            m
        })));
        assert_eq!(messages.next().await, Some(1));
        assert_eq!(messages.next().await, None);
        assert_eq!(Arc::strong_count(&held), 1);
        assert_eq!(messages.next().await, None);
    }
}
