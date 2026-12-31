//! The response leg of a scan that sends while it holds its shard's lock.
//!
//! Such a scan must not wait for its client. A write queues behind the scan's
//! read of the shard and every later read queues behind that write, so one
//! client that stops reading would stop the whole shard, and a client whose
//! machine is gone would stop it for as long as the connection takes to fail.
//! [`BacklogTx::send`] therefore returns at once, whatever the client does,
//! and what the client has not read waits in memory.
//!
//! That memory is bounded without failing a search whose client reads:
//!
//! - A scan that knows how many rows its answer has takes the rows that can no
//!   longer be in it back out of what waits ([`BacklogTx::trim`]), so a stream
//!   leaves at most about twice its answer unread.
//! - All streams of the process draw on one budget ([`StreamBacklog`]). A scan
//!   whose answer is larger than [`STARTS_AT_ONCE`] asks for the room first
//!   ([`BacklogTx::make_room`]). It waits before it starts, while it has
//!   no thread and no lock and keeps nothing that another scan waits for.
//!   One whose client waits for it before it reads others does not wait
//!   itself ([`BacklogTx::take_room`]).
//! - When the budget is short, a stream whose client has taken nothing for
//!   [`StreamBacklog::stopped_reading`] ends with `RESOURCE_EXHAUSTED`
//!   ([`BacklogTx::read_out`]) and gives its memory back. A client that reads
//!   keeps its stream, however slow it is.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use prost::Message;
use tokio::sync::{mpsc, Notify};
use tokio::time::Instant;
use tonic::Status;

mod budget;
#[cfg(test)]
mod tests;
mod unread;

pub use budget::{StreamBacklog, DEFAULT_STREAM_BACKLOG_BYTES};
use unread::{Unread, Waiting};

/// The bytes of the largest answer whose scan starts whatever the budget
/// says: 21,845 rows of 12 bytes, twice the default `--max-k`. So clients
/// that read slowly never hold up an ordinary search.
pub(in crate::node) const STARTS_AT_ONCE: u64 = 256 * 1024;

/// What both ends of one stream know about it.
struct Shared<T> {
    unread: Mutex<Unread<T>>,
    /// The number of unread messages, for a look without the lock.
    waiting: AtomicUsize,
    /// Told whenever the client has taken the last waiting message.
    read: Notify,
    /// Holds a scan open in a test: [`BacklogTx::send`] waits while this many
    /// messages are unread.
    #[cfg(test)]
    pace: Option<usize>,
}

impl<T> Shared<T> {
    /// A scan that panics while it trims costs its own stream: what is left
    /// of the messages is whole, and dropping it needs the lock again.
    fn unread(&self) -> MutexGuard<'_, Unread<T>> {
        self.unread.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change what is unread, and publish how many messages that leaves.
    fn change<R>(&self, with: impl FnOnce(&mut Unread<T>) -> R) -> R {
        let mut unread = self.unread();
        let result = with(&mut unread);
        let left = unread.messages.len();
        let before = self.waiting.swap(left, Ordering::AcqRel);
        drop(unread);
        if left == 0 && before > 0 {
            self.read.notify_waiters();
        }
        result
    }
}

/// Why a message was not queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node) enum Refused {
    /// The client is gone.
    Closed,
    /// The client stopped reading, and its stream was ended.
    LetGo,
}

/// The sending end. Clones send on the same stream.
pub(in crate::node) struct BacklogTx<T> {
    /// One note a message. A note whose message was trimmed says nothing.
    notes: mpsc::UnboundedSender<()>,
    shared: Arc<Shared<T>>,
}

impl<T> Clone for BacklogTx<T> {
    fn clone(&self) -> Self {
        Self {
            notes: self.notes.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The receiving end: the response stream itself.
pub struct BacklogRx<T> {
    /// Whether [`Self::ready`] took a note whose message is still to be read.
    noted: bool,
    notes: mpsc::UnboundedReceiver<()>,
    shared: Arc<Shared<T>>,
}

/// One response stream over the process's budget.
pub(in crate::node) fn backlog<T>(budget: &StreamBacklog) -> (BacklogTx<T>, BacklogRx<T>) {
    open(Shared {
        unread: Mutex::new(Unread::nothing(budget)),
        waiting: AtomicUsize::new(0),
        read: Notify::new(),
        #[cfg(test)]
        pace: None,
    })
}

/// A stream whose scan stays open while `unread` messages wait for the test.
#[cfg(test)]
pub(in crate::node) fn held_backlog<T>(unread: usize) -> (BacklogTx<T>, BacklogRx<T>) {
    open(Shared {
        unread: Mutex::new(Unread::nothing(&StreamBacklog::default())),
        waiting: AtomicUsize::new(0),
        read: Notify::new(),
        pace: Some(unread),
    })
}

fn open<T>(shared: Shared<T>) -> (BacklogTx<T>, BacklogRx<T>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let shared = Arc::new(shared);
    (
        BacklogTx {
            notes: sender,
            shared: Arc::clone(&shared),
        },
        BacklogRx {
            noted: false,
            notes: receiver,
            shared,
        },
    )
}

impl<T: Message> BacklogTx<T> {
    /// Queue one message, without waiting for the client.
    pub(in crate::node) fn send(&self, message: T) -> Result<(), Refused> {
        #[cfg(test)]
        self.keep_pace();
        let bytes = message.encoded_len() as u64;
        self.push(Ok(message), bytes, false)
    }

    /// Queue a message that a later one replaces, such as a floor. It goes
    /// only to a client that has read everything else.
    pub(in crate::node) fn offer(&self, message: T) -> bool {
        self.is_idle() && self.send(message).is_ok()
    }

    /// Queue the stream's last message: its result, or the error it ended
    /// with. There is one a stream, and the stream ends with it: whoever reads
    /// it learns so at once, not when the scan's task has run on and let go.
    /// A client hangs up once it has the last message, and on a busy machine
    /// it would do so before the end, which cancels a call that is complete.
    pub(in crate::node) fn finish(&self, last: Result<T, Status>) -> Result<(), Refused> {
        let bytes = last.as_ref().map_or(0, |last| last.encoded_len() as u64);
        self.push(last, bytes, true)
    }

    /// Go through the unread messages when many bytes of them wait. `keep`
    /// may make a message smaller, and drops it by answering `false`. The
    /// next look comes after as many bytes again, so its cost is a part of
    /// what the messages cost to send.
    pub(in crate::node) fn trim(&self, mut keep: impl FnMut(&mut T) -> bool) {
        self.shared.change(|unread| {
            if unread.bytes <= unread.trim_over {
                return;
            }
            unread.messages.retain_mut(|waiting| {
                let Ok(message) = &mut waiting.message else {
                    return true;
                };
                let kept = keep(message);
                waiting.bytes = message.encoded_len() as u64;
                kept
            });
            unread.bytes = unread.messages.iter().map(|waiting| waiting.bytes).sum();
            unread.trim_over = STARTS_AT_ONCE.max(unread.bytes.saturating_mul(2));
            unread.settle();
        });
    }

    /// Keep room for a scan whose answer has `bytes`, for as long as the
    /// guard lives. Waits only for a large answer, and must be called with no
    /// lock and no thread of its own in hand.
    pub(in crate::node) async fn make_room(&self, bytes: u64) -> Result<Room<T>, Refused> {
        if bytes > STARTS_AT_ONCE {
            let budget = self.shared.unread().hold.budget().clone();
            let hold = tokio::select! {
                hold = budget.room(bytes) => hold,
                () = self.closed() => return Err(Refused::Closed),
            };
            self.shared.change(|unread| {
                unread.room = hold.bytes();
                unread.hold.join(hold);
                unread.settle();
            });
        }
        Ok(Room(Arc::clone(&self.shared)))
    }

    /// Take the room at once, there or not, for a scan whose client reads the
    /// first message of several scans before it reads on. If this one waited,
    /// it could be for the room of the others.
    pub(in crate::node) fn take_room(&self, bytes: u64) -> Room<T> {
        self.shared.change(|unread| {
            unread.room = bytes;
            unread.reads_firsts = true;
            unread.settle();
        });
        Room(Arc::clone(&self.shared))
    }

    /// Whether the client has read everything sent so far.
    pub(in crate::node) fn is_idle(&self) -> bool {
        self.shared.waiting.load(Ordering::Acquire) == 0
    }

    /// Resolves when the client has read everything sent so far, or is gone.
    /// A client that stopped reading is let go here once others need the
    /// memory: what it did not read is dropped, and an error ends its stream.
    pub(in crate::node) async fn read_out(&self) -> Result<(), Refused> {
        if self.shared.unread().let_go {
            return Err(Refused::LetGo);
        }
        tokio::select! {
            biased;
            // Of a client that left, nothing is unread either.
            () = self.closed() => self.left(),
            () = self.all_read() => Ok(()),
            () = self.stopped_reading() => Err(Refused::LetGo),
        }
    }

    /// How a client that is gone left. After the last message it has read
    /// everything.
    fn left(&self) -> Result<(), Refused> {
        let unread = self.shared.unread();
        match unread.finished && !unread.let_go {
            true => Ok(()),
            false => Err(Refused::Closed),
        }
    }

    pub(in crate::node) fn is_closed(&self) -> bool {
        self.notes.is_closed()
    }

    /// Resolves when the client is gone.
    pub(in crate::node) async fn closed(&self) {
        self.notes.closed().await;
    }

    async fn all_read(&self) {
        loop {
            let read = self.shared.read.notified();
            if self.is_idle() {
                return;
            }
            read.await;
        }
    }

    /// Resolves when the client was let go.
    async fn stopped_reading(&self) {
        let budget = self.shared.unread().hold.budget().clone();
        loop {
            let idle = self.shared.unread().idle();
            tokio::time::sleep(budget.stopped_reading().saturating_sub(idle)).await;
            budget.short().await;
            if self.let_go(&budget) {
                return;
            }
        }
    }

    /// End the stream if its client has taken nothing for too long while the
    /// budget is short. Another stream may have given back enough by now.
    fn let_go(&self, budget: &StreamBacklog) -> bool {
        self.shared.change(|unread| {
            let idle = unread.idle();
            if idle < budget.stopped_reading() || !budget.is_short() {
                return false;
            }
            let reason = Status::resource_exhausted(format!(
                "the client read nothing of this stream for {} s, and other searches need the \
                 memory that held {} unread bytes of it (--stream-backlog-mib)",
                idle.as_secs(),
                unread.bytes,
            ));
            unread.clear();
            unread.let_go = true;
            unread.queue(Err(reason), 0);
            unread.finished = true;
            let _ = self.notes.send(());
            true
        })
    }

    fn push(&self, message: Result<T, Status>, bytes: u64, last: bool) -> Result<(), Refused> {
        self.shared.change(|unread| {
            if unread.let_go {
                return Err(Refused::LetGo);
            }
            unread.queue(message, bytes);
            self.notes.send(()).map_err(|_| {
                unread.clear();
                Refused::Closed
            })?;
            unread.finished = last;
            Ok(())
        })
    }

    #[cfg(test)]
    fn keep_pace(&self) {
        while let Some(unread) = self.shared.pace {
            if self.is_closed() || self.shared.waiting.load(Ordering::Acquire) < unread {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

/// The room a running scan keeps in the budget. Once the scan has ended the
/// stream holds only what its client has not read.
pub(in crate::node) struct Room<T>(Arc<Shared<T>>);

impl<T> Drop for Room<T> {
    fn drop(&mut self) {
        self.0.change(|unread| {
            unread.room = 0;
            unread.settle();
        });
    }
}

impl<T> BacklogRx<T> {
    /// Wait until the client has something to read, or the stream has ended.
    pub(in crate::node) async fn ready(&mut self) {
        self.noted = self.noted || self.notes.recv().await.is_some();
    }

    /// The next message, if it is still there.
    fn take(&self) -> Option<Result<T, Status>> {
        self.shared.change(|unread| {
            let Waiting { message, bytes } = unread.messages.pop_front()?;
            unread.bytes -= bytes;
            unread.since = Instant::now();
            unread.taken += 1;
            unread.settle();
            Some(message)
        })
    }

    /// Whether the client has taken the last message.
    fn is_over(&self) -> bool {
        let unread = self.shared.unread();
        unread.finished && unread.messages.is_empty()
    }

    #[cfg(test)]
    pub(in crate::node) async fn recv(&mut self) -> Option<Result<T, Status>> {
        tokio_stream::StreamExt::next(self).await
    }

    /// What is waiting now, if anything is.
    #[cfg(test)]
    pub(in crate::node) fn try_recv(&mut self) -> Option<Result<T, Status>> {
        while std::mem::take(&mut self.noted) || self.notes.try_recv().is_ok() {
            if let Some(message) = self.take() {
                return Some(message);
            }
        }
        None
    }
}

impl<T> tokio_stream::Stream for BacklogRx<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        while std::mem::take(&mut self.noted)
            || !self.is_over() && std::task::ready!(self.notes.poll_recv(cx)).is_some()
        {
            if let Some(message) = self.take() {
                return Poll::Ready(Some(message));
            }
        }
        Poll::Ready(None)
    }
}

impl<T> Drop for BacklogRx<T> {
    fn drop(&mut self) {
        self.notes.close();
        self.shared.change(|unread| {
            unread.finished &= unread.messages.is_empty();
            unread.clear();
        });
    }
}
