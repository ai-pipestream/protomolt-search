//! The memory a process gives to results that its clients have not read, and
//! the line of large scans that wait for room in it.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{oneshot, Notify};

/// The default memory for results that clients have not read: 256 MiB.
pub const DEFAULT_STREAM_BACKLOG_BYTES: u64 = 256 * 1024 * 1024;

/// How long a client may take nothing of what waits for it before it counts
/// as one that stopped reading. A client whose machine is silent for as long
/// loses its connection by default.
const STOPPED_READING: Duration = Duration::from_millis(
    (crate::http2::DEFAULT_KEEPALIVE_MS + crate::http2::DEFAULT_KEEPALIVE_TIMEOUT_MS) as u64,
);

/// The memory that every response stream of a process draws on for what its
/// client has not read. Clones share the one budget.
#[derive(Clone, Debug)]
pub struct StreamBacklog(Arc<Budget>);

#[derive(Debug)]
struct Budget {
    limit: u64,
    stopped_reading: Duration,
    ledger: Mutex<Ledger>,
    /// Told whenever the budget is, or stays, short.
    short: Notify,
}

#[derive(Debug, Default)]
struct Ledger {
    used: u64,
    /// The scans that wait for room, first come first served.
    line: VecDeque<Place>,
}

#[derive(Debug)]
struct Place {
    bytes: u64,
    turn: oneshot::Sender<Hold>,
}

impl Ledger {
    /// Take the places out of the line that there is room for now.
    fn turns(&mut self, limit: u64) -> Vec<Place> {
        let mut turns = Vec::new();
        while let Some(next) = self.line.front() {
            if self.used.saturating_add(next.bytes) > limit {
                break;
            }
            self.used += next.bytes;
            turns.extend(self.line.pop_front());
        }
        turns
    }

    fn is_short(&self, limit: u64) -> bool {
        self.used > limit || !self.line.is_empty()
    }
}

impl StreamBacklog {
    pub fn new(limit_bytes: u64) -> Self {
        Self::letting_go_after(limit_bytes, STOPPED_READING)
    }

    /// A budget that counts a client as one that stopped reading after
    /// `stopped_reading`.
    pub fn letting_go_after(limit_bytes: u64, stopped_reading: Duration) -> Self {
        Self(Arc::new(Budget {
            limit: limit_bytes,
            stopped_reading,
            ledger: Mutex::default(),
            short: Notify::new(),
        }))
    }

    /// The bytes the budget allows.
    pub fn limit(&self) -> u64 {
        self.0.limit
    }

    /// The bytes taken now: what clients have not read, and the room kept
    /// for large scans that are still running.
    pub fn used(&self) -> u64 {
        self.ledger().used
    }

    pub(super) fn stopped_reading(&self) -> Duration {
        self.0.stopped_reading
    }

    /// Whether more is in use than the budget allows, or a scan waits for room.
    pub(super) fn is_short(&self) -> bool {
        self.ledger().is_short(self.0.limit)
    }

    /// Resolves when the budget is short.
    pub(super) async fn short(&self) {
        loop {
            let told = self.0.short.notified();
            if self.is_short() {
                return;
            }
            told.await;
        }
    }

    /// A hold on no bytes.
    pub(super) fn hold(&self) -> Hold {
        Hold {
            budget: self.clone(),
            bytes: 0,
        }
    }

    /// Wait until there is room for `bytes`, after everyone who came before.
    /// Whoever waits here holds nothing that another one needs. A scan that
    /// wants more than half of the budget waits for that half, so that it
    /// gets its turn while others come and go.
    pub(super) async fn room(&self, bytes: u64) -> Hold {
        let bytes = bytes.min(self.0.limit / 2);
        let (turn, granted) = oneshot::channel();
        self.change(|ledger| ledger.line.push_back(Place { bytes, turn }));
        let mut waiting = InLine {
            budget: self,
            granted,
        };
        (&mut waiting.granted)
            .await
            .expect("a place leaves the line with its turn or with its owner")
    }

    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        self.0.ledger.lock().expect("backlog budget poisoned")
    }

    /// Change the ledger, let in whoever has room now, and tell the streams
    /// that watch for a stopped reader when memory is short.
    fn change(&self, with: impl FnOnce(&mut Ledger)) {
        let (turns, short) = {
            let mut ledger = self.ledger();
            with(&mut ledger);
            let turns = ledger.turns(self.0.limit);
            (turns, ledger.is_short(self.0.limit))
        };
        if short {
            self.0.short.notify_waiters();
        }
        for Place { bytes, turn } in turns {
            let budget = self.clone();
            // One that left the line at this moment drops its hold here.
            let _ = turn.send(Hold { budget, bytes });
        }
    }
}

/// Two are equal when they are one budget.
impl PartialEq for StreamBacklog {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for StreamBacklog {}

impl Default for StreamBacklog {
    fn default() -> Self {
        Self::new(DEFAULT_STREAM_BACKLOG_BYTES)
    }
}

/// A place in the line. One that is given up leaves the line at once, so the
/// next one does not wait behind it.
struct InLine<'a> {
    budget: &'a StreamBacklog,
    granted: oneshot::Receiver<Hold>,
}

impl Drop for InLine<'_> {
    fn drop(&mut self) {
        self.granted.close();
        self.budget
            .change(|ledger| ledger.line.retain(|place| !place.turn.is_closed()));
    }
}

/// Bytes taken from the budget, given back on drop.
#[derive(Debug)]
pub(super) struct Hold {
    budget: StreamBacklog,
    bytes: u64,
}

impl Hold {
    pub(super) fn budget(&self) -> &StreamBacklog {
        &self.budget
    }

    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Hold `bytes` from now on. More is taken even where there is no room:
    /// a scan that runs is not held back.
    pub(super) fn set(&mut self, bytes: u64) {
        let held = std::mem::replace(&mut self.bytes, bytes);
        if held != bytes {
            self.budget
                .change(|ledger| ledger.used = ledger.used - held + bytes);
        }
    }

    /// Hold what `other` holds as well.
    pub(super) fn join(&mut self, mut other: Hold) {
        self.bytes += std::mem::take(&mut other.bytes);
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.set(0);
    }
}
