//! What the client of one stream has not read yet.

use std::collections::VecDeque;
use std::time::Duration;

use tokio::time::Instant;
use tonic::Status;

use super::budget::{Hold, StreamBacklog};
use super::STARTS_AT_ONCE;

pub(super) struct Waiting<T> {
    pub(super) message: Result<T, Status>,
    pub(super) bytes: u64,
}

/// What the client has not read yet.
pub(super) struct Unread<T> {
    pub(super) messages: VecDeque<Waiting<T>>,
    pub(super) bytes: u64,
    /// Room kept for a scan that has not ended.
    pub(super) room: u64,
    /// The larger of the two.
    pub(super) hold: Hold,
    /// More bytes than this are worth a look at what may be taken out.
    pub(super) trim_over: u64,
    /// When the client last took a message, or the first of these came.
    pub(super) since: Instant,
    /// How many messages the client has taken.
    pub(super) taken: u64,
    /// The client reads the first message of several scans before it reads on.
    pub(super) reads_firsts: bool,
    /// Set once the client was found to have stopped reading.
    pub(super) let_go: bool,
    /// The last message was queued, and the client did not leave before it took
    /// it.
    pub(super) finished: bool,
}

impl<T> Unread<T> {
    pub(super) fn nothing(budget: &StreamBacklog) -> Self {
        Self {
            messages: VecDeque::new(),
            bytes: 0,
            room: 0,
            hold: budget.hold(),
            trim_over: STARTS_AT_ONCE,
            since: Instant::now(),
            taken: 0,
            reads_firsts: false,
            let_go: false,
            finished: false,
        }
    }

    /// Hold as much of the budget as this stream needs now.
    pub(super) fn settle(&mut self) {
        self.hold.set(self.bytes.max(self.room));
    }

    pub(super) fn queue(&mut self, message: Result<T, Status>, bytes: u64) {
        if self.messages.is_empty() {
            self.since = Instant::now();
        }
        self.messages.push_back(Waiting { message, bytes });
        self.bytes += bytes;
        self.settle();
    }

    /// How long the client has taken nothing of what waits for it. The time
    /// between a first message and the next does not count for one that waits
    /// for the first messages of other scans: they may be slow, not it.
    pub(super) fn idle(&self) -> Duration {
        if self.messages.is_empty() || (self.reads_firsts && self.taken == 1) {
            return Duration::ZERO;
        }
        self.since.elapsed()
    }

    pub(super) fn clear(&mut self) {
        self.messages.clear();
        self.bytes = 0;
        self.settle();
    }
}
