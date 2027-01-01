//! A primary that takes no more writes, because its shard moves to another node.
//!
//! No reader of the log gets a row that lacks its vector or its document, and
//! nobody could bring that to a closed shard. So clients bring what the open rows
//! wait for before the shard closes, and begin nothing new meanwhile. A call that is
//! there gets a round to come to its end, so that its client knows what the shard has.

use std::sync::atomic::Ordering;

use crate::node::*;

/// How far such a shard is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Closing {
    /// Each row that a client has written is in the shard, or refused.
    Closed,
    /// Clients still bring what the open rows wait for, or a call is under way.
    WaitsForClients,
    /// No row had become whole since the last call, so clients are let in again.
    GivenUp,
    /// The rows that the last stop kept are on their way back from the log, and one
    /// of them can be open.
    WaitsForItsRows,
}

#[derive(Clone)]
pub(super) struct HandsOver {
    reason: String,
    /// What the shard waited for at the last look. `None` once it is closed.
    waits: Option<Awaited>,
}

#[derive(Clone, Copy)]
enum Awaited {
    /// What makes the open rows whole. The shard had so many whole ones.
    Parts { whole_rows: u64 },
    /// The end of a call, with every row whole.
    Call,
}

impl HandsOver {
    pub(super) fn closed(reason: String) -> Self {
        Self {
            reason,
            waits: None,
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        self.waits.is_none()
    }

    pub(super) fn reason(&self) -> &String {
        &self.reason
    }

    /// Refuse a call that would begin a row. One that is there may wait for what
    /// the call brings, as `awaited` says.
    ///
    /// Nothing of the call is in the shard, and the same call gets in once the
    /// shard has moved, or here if it does not. So its code is the one for calls
    /// that can be sent again.
    pub(super) fn check_start(
        &self,
        brings: Brings,
        awaited: impl FnOnce() -> Option<RowPart>,
    ) -> Result<(), Status> {
        match brings {
            Brings::Replay(_) | Brings::Image(_) | Brings::OwnLog => return Ok(()),
            Brings::Part(part) if !self.is_closed() && awaited() == Some(part) => return Ok(()),
            _ => {}
        }
        Err(Status::unavailable(format!(
            "ingest is fenced on this shard: {}. Nothing of this call was stored. Send it again \
             in a few seconds, to the address that the shard has then",
            self.reason
        )))
    }

    /// Cut a stream off that is still open when the shard closes.
    pub(super) fn check_goes_on(&self, brings: Brings) -> Result<(), Status> {
        if !self.is_closed()
            || matches!(
                brings,
                Brings::Replay(_) | Brings::Image(_) | Brings::OwnLog
            )
        {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "ingest is fenced on this shard: {}. What this stream has brought so far is in the \
             shard and moves with it. Send the rest to the address that the shard has then",
            self.reason
        )))
    }
}

impl NodeServiceImpl {
    /// Take nothing from clients, for `reason`, until [`Self::lift_ingest_fence`].
    /// What another copy has taken over goes on in that one, so a stream that is
    /// open ends as well. Each row is in the shard before this returns, or refused.
    pub fn close_for_a_move(&self, reason: &str) {
        // The agent asks again on every tick, and searches would wait each
        // time for a lock that waits for the ones before them.
        if self.keeps_clients_out(reason) {
            return;
        }
        let _between_rows = self.write_awaited();
        self.ingest_fence.send_modify(|fences| {
            fences.hands_over = Some(HandsOver::closed(reason.to_string()));
        });
    }

    /// [`Self::close_for_a_move`] for the primary, which waits for its open rows, and
    /// then a round for a call that is under way. To be called in every round until
    /// the shard is closed. When no row has become whole since the last round, what
    /// is awaited may never come, and clients are let in again.
    pub fn close_after_open_rows(&self, reason: &str) -> Closing {
        if self.keeps_clients_out(reason) {
            return Closing::Closed;
        }
        let between_rows = self.write_awaited();
        if between_rows.rows_in_the_log().is_some() {
            return Closing::WaitsForItsRows;
        }
        let (vectors, documents) = between_rows.vector_and_document_slots();
        let whole_rows = vectors.min(documents);
        let is_open = between_rows.open_rows(self.config.slot_offset).is_some();
        let mut closing = Closing::WaitsForClients;
        self.ingest_fence.send_modify(|fences| {
            // A stream takes its place first and then asks for the fence. So one that is
            // not seen here sees this fence, and is refused before it brings anything.
            let is_busy = self.ingest_busy.load(Ordering::Acquire);
            let before = fences.hands_over.take().and_then(|it| it.waits);
            let waits = match before {
                Some(Awaited::Parts { whole_rows: before }) if is_open && whole_rows <= before => {
                    closing = Closing::GivenUp;
                    return;
                }
                _ if is_open => Some(Awaited::Parts { whole_rows }),
                Some(Awaited::Call) => None,
                _ => is_busy.then_some(Awaited::Call),
            };
            if waits.is_none() {
                closing = Closing::Closed;
            }
            fences.hands_over = Some(HandsOver {
                reason: reason.to_string(),
                waits,
            });
        });
        closing
    }

    /// Let clients begin new rows again, unless the shard is closed by now.
    pub fn let_new_rows_in(&self) {
        self.ingest_fence.send_if_modified(|fences| {
            let waits = fences.hands_over.take_if(|it| !it.is_closed());
            waits.is_some()
        });
    }
}
