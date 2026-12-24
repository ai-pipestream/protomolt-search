//! The response leg of a scan that sends while it holds its shard's lock.
//!
//! Such a scan must not wait for its reader. A write queues behind the scan's
//! read of the shard and every later read queues behind that write, so one
//! client that stops reading would stop the whole shard, and a client whose
//! machine is gone would stop it for as long as the connection takes to fail.
//! [`BacklogTx::send`] therefore answers at once, whatever the reader does.
//!
//! What the reader has not taken yet waits in memory, and that memory is
//! bounded. A stream keeps [`FREE_MESSAGES`] messages waiting at no charge, so
//! a client that keeps up is served whatever slower ones hold. Beyond them
//! every message is charged, in encoded bytes, to one budget that all streams
//! of the process share ([`StreamBacklog`]). When the budget has no room, the stream that
//! asked for more ends: its scan stops, and the client gets what was already
//! waiting and then `RESOURCE_EXHAUSTED`. No other stream is touched.

use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use prost::Message;
use tokio::sync::{mpsc, Notify};
use tonic::Status;

#[cfg(test)]
#[path = "backlog_tests.rs"]
mod tests;

/// Messages one stream keeps waiting without a charge to the shared budget.
/// The largest batch a scan sends is 8,192 rows of 12 bytes, so this is at
/// most about 6 MiB a stream.
const FREE_MESSAGES: usize = 64;

/// The default budget for what slow readers have not taken yet: 256 MiB.
pub const DEFAULT_STREAM_BACKLOG_BYTES: u64 = 256 * 1024 * 1024;

/// The byte budget that every stream of a process draws on once its reader is
/// more than a few messages behind. Clones share the one budget.
#[derive(Clone, Debug)]
pub struct StreamBacklog(Arc<Budget>);

#[derive(Debug)]
struct Budget {
    limit: u64,
    used: AtomicU64,
}

impl StreamBacklog {
    pub fn new(limit_bytes: u64) -> Self {
        Self(Arc::new(Budget {
            limit: limit_bytes,
            used: AtomicU64::new(0),
        }))
    }

    /// The bytes the budget allows.
    pub fn limit(&self) -> u64 {
        self.0.limit
    }

    /// The bytes waiting for slow readers now.
    pub fn used(&self) -> u64 {
        self.0.used.load(Ordering::Acquire)
    }

    fn charge(&self, bytes: u64) -> Option<Charge> {
        self.0
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|sum| *sum <= self.0.limit)
            })
            .ok()?;
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}

impl Default for StreamBacklog {
    fn default() -> Self {
        Self::new(DEFAULT_STREAM_BACKLOG_BYTES)
    }
}

/// Bytes taken from the budget, given back when the message they stand for
/// is taken by the reader or dropped with its stream.
struct Charge {
    budget: StreamBacklog,
    bytes: u64,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.0.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

struct Waiting<T> {
    message: Result<T, Status>,
    charge: Option<Charge>,
}

/// What both ends of one stream know about it.
struct Shared {
    budget: StreamBacklog,
    waiting: AtomicUsize,
    /// Set once a message found no room. The stream has a hole from then on,
    /// so nothing but its last message may follow.
    behind: AtomicBool,
    /// Told whenever the reader has taken the last waiting message.
    drained: Notify,
    /// Holds a scan open in a test: [`BacklogTx::send`] waits while this many
    /// messages are unread.
    #[cfg(test)]
    hold: Option<usize>,
}

/// Why a message was not queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node) enum Refused {
    /// The client is gone.
    Closed,
    /// The client is too far behind and the shared budget has no room.
    Behind,
}

/// The sending end. Clones send on the same stream.
pub(in crate::node) struct BacklogTx<T> {
    queue: mpsc::UnboundedSender<Waiting<T>>,
    shared: Arc<Shared>,
}

impl<T> Clone for BacklogTx<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The receiving end: the response stream itself.
pub struct BacklogRx<T> {
    queue: mpsc::UnboundedReceiver<Waiting<T>>,
    shared: Arc<Shared>,
}

/// One response stream over the process's budget.
pub(in crate::node) fn backlog<T>(budget: &StreamBacklog) -> (BacklogTx<T>, BacklogRx<T>) {
    open(Shared {
        budget: budget.clone(),
        waiting: AtomicUsize::new(0),
        behind: AtomicBool::new(false),
        drained: Notify::new(),
        #[cfg(test)]
        hold: None,
    })
}

/// A stream whose scan stays open while `unread` messages wait for the test.
#[cfg(test)]
pub(in crate::node) fn held_backlog<T>(unread: usize) -> (BacklogTx<T>, BacklogRx<T>) {
    open(Shared {
        budget: StreamBacklog::default(),
        waiting: AtomicUsize::new(0),
        behind: AtomicBool::new(false),
        drained: Notify::new(),
        hold: Some(unread),
    })
}

fn open<T>(shared: Shared) -> (BacklogTx<T>, BacklogRx<T>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let shared = Arc::new(shared);
    (
        BacklogTx {
            queue: sender,
            shared: Arc::clone(&shared),
        },
        BacklogRx {
            queue: receiver,
            shared,
        },
    )
}

impl<T: Message> BacklogTx<T> {
    /// Queue one message, without waiting for the reader.
    pub(in crate::node) fn send(&self, message: T) -> Result<(), Refused> {
        #[cfg(test)]
        self.wait_while_held();
        if self.shared.behind.load(Ordering::Acquire) {
            return Err(Refused::Behind);
        }
        let charge = if self.shared.waiting.load(Ordering::Acquire) < FREE_MESSAGES {
            None
        } else if let Some(charge) = self.shared.budget.charge(message.encoded_len() as u64) {
            Some(charge)
        } else {
            self.shared.behind.store(true, Ordering::Release);
            return Err(Refused::Behind);
        };
        self.push(Ok(message), charge)
    }

    /// Queue a message that a later one replaces, such as a floor. It goes
    /// only where a message costs nothing.
    pub(in crate::node) fn offer(&self, message: T) -> bool {
        !self.shared.behind.load(Ordering::Acquire)
            && self.shared.waiting.load(Ordering::Acquire) < FREE_MESSAGES
            && self.push(Ok(message), None).is_ok()
    }

    /// Queue the stream's last message: its result, or the error it ended
    /// with. There is one a stream, and it always has room. A stream that
    /// lost a message ends with the reason, whatever its scan reports.
    pub(in crate::node) fn finish(&self, last: Result<T, Status>) -> Result<(), Refused> {
        let last = if self.shared.behind.load(Ordering::Acquire) {
            Err(self.behind_status())
        } else {
            last
        };
        self.push(last, None)
    }

    /// Whether the reader has taken everything sent so far.
    pub(in crate::node) fn is_idle(&self) -> bool {
        self.shared.waiting.load(Ordering::Acquire) == 0
    }

    /// Resolves when the reader has taken everything sent so far, or is gone.
    pub(in crate::node) async fn drained(&self) {
        loop {
            let drained = self.shared.drained.notified();
            if self.is_idle() {
                return;
            }
            tokio::select! {
                () = drained => {}
                () = self.closed() => return,
            }
        }
    }

    pub(in crate::node) fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }

    /// Resolves when the client is gone.
    pub(in crate::node) async fn closed(&self) {
        self.queue.closed().await;
    }

    fn behind_status(&self) -> Status {
        Status::resource_exhausted(format!(
            "the client reads this stream too slowly: {} messages wait for it, and the {} bytes \
             this process keeps for slow readers are in use (--stream-backlog-mib)",
            self.shared.waiting.load(Ordering::Acquire),
            self.shared.budget.limit(),
        ))
    }

    fn push(&self, message: Result<T, Status>, charge: Option<Charge>) -> Result<(), Refused> {
        self.shared.waiting.fetch_add(1, Ordering::AcqRel);
        self.queue.send(Waiting { message, charge }).map_err(|_| {
            self.shared.waiting.fetch_sub(1, Ordering::AcqRel);
            Refused::Closed
        })
    }

    #[cfg(test)]
    fn wait_while_held(&self) {
        while let Some(unread) = self.shared.hold {
            if self.is_closed() || self.shared.waiting.load(Ordering::Acquire) < unread {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

impl<T> BacklogRx<T> {
    fn taken(&self, next: Option<Waiting<T>>) -> Option<Result<T, Status>> {
        let Waiting { message, charge } = next?;
        drop(charge);
        if self.shared.waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.drained.notify_waiters();
        }
        Some(message)
    }

    #[cfg(test)]
    pub(in crate::node) async fn recv(&mut self) -> Option<Result<T, Status>> {
        let next = self.queue.recv().await;
        self.taken(next)
    }

    /// What is waiting now, if anything is.
    #[cfg(test)]
    pub(in crate::node) fn try_recv(&mut self) -> Option<Result<T, Status>> {
        let next = self.queue.try_recv().ok();
        self.taken(next)
    }
}

impl<T> tokio_stream::Stream for BacklogRx<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = std::task::ready!(self.queue.poll_recv(cx));
        Poll::Ready(self.taken(next))
    }
}
