//! The ingest fence: which writes a shard refuses, and until when.

use std::sync::RwLockWriteGuard;

use crate::node::*;
use crate::replication_wire::REPLICA_WRITE_METADATA;

/// Why a shard refuses writes, and what it still takes.
#[derive(Clone)]
pub(in crate::node) struct IngestFence {
    reason: String,
    lets_in: LetsIn,
}

#[derive(Clone, Copy)]
enum LetsIn {
    Nothing,
    /// What the last row still waits for.
    OpenRow,
    /// What a replica gets from its primary.
    Primary,
}

/// What a write brings, as far as a fence goes by it.
#[derive(Clone, Copy)]
pub(in crate::node) enum Brings {
    /// One part of each row.
    Part(RowPart),
    /// A record of the primary's log.
    Replay,
    /// A whole shard for the place of this one.
    Image,
    Other,
}

impl IngestFence {
    /// Whether the fence ends a stream that was open before it. A split waits
    /// for such a stream and hands on what it brings. Nobody does that for a
    /// replica, and its primary never gets the rows.
    fn ends_stream_of(&self, brings: Brings) -> bool {
        matches!(self.lets_in, LetsIn::Primary) && !matches!(brings, Brings::Replay)
    }

    fn refusal(&self) -> Status {
        let copy = match self.lets_in {
            LetsIn::Primary => {
                ". This node holds a copy of the shard now. A copy takes only what its primary \
                 has, from a sender that may replay a log"
            }
            LetsIn::Nothing | LetsIn::OpenRow => "",
        };
        Status::failed_precondition(format!(
            "ingest is fenced on this shard: {}{copy}",
            self.reason
        ))
    }
}

impl NodeServiceImpl {
    /// Fence ingest on this shard: every later ingest stream, delete,
    /// replacement, mapping, vector backend, snapshot install and compaction
    /// is refused naming `reason`; queries, flushes and exports are
    /// unaffected. Idempotent.
    pub fn fence_ingest(&self, reason: String) {
        self.raise_fence(reason, LetsIn::Nothing);
    }

    /// [`Self::fence_ingest`] for a shard that hands its rows over: a stream
    /// of what the last row still waits for is let in, so that no client is
    /// left with half a row. It is asked at its start only, so it can bring
    /// more than that. The stream shows in the shard's health, and what it
    /// brings moves the log's clock.
    pub fn fence_new_rows(&self, reason: String) {
        self.raise_fence(reason, LetsIn::OpenRow);
    }

    /// Keep a shard closed for `reason` that is a replica now: what its
    /// catch-up sends ([`REPLICA_WRITE_METADATA`]) and a snapshot are let in.
    /// What a client sends would be in this copy alone, also in a stream that
    /// is open already, and that ends. A fence that is up for another reason
    /// stays as it is.
    pub fn fence_clients(&self, reason: String) {
        self.ingest_fence.send_if_modified(|fence| {
            let closes = fence.as_ref().is_none_or(|fence| fence.reason == reason);
            if closes {
                *fence = Some(IngestFence {
                    reason,
                    lets_in: LetsIn::Primary,
                });
            }
            closes
        });
    }

    fn raise_fence(&self, reason: String, lets_in: LetsIn) {
        let fence = IngestFence { reason, lets_in };
        self.ingest_fence.send_replace(Some(fence));
    }

    /// Take back the fence raised with `reason`. One that was raised since
    /// for another reason stays.
    pub fn lift_ingest_fence(&self, reason: &str) {
        self.ingest_fence.send_if_modified(|fence| {
            let lifts = fence.as_ref().is_some_and(|fence| fence.reason == reason);
            if lifts {
                *fence = None;
            }
            lifts
        });
    }

    /// The fence reason, when the shard is fenced.
    pub fn ingest_fence(&self) -> Option<String> {
        self.raised_fence().map(|fence| fence.reason)
    }

    fn raised_fence(&self) -> Option<IngestFence> {
        self.ingest_fence.borrow().clone()
    }

    /// Refuse a write to a fenced shard.
    ///
    /// A write first takes what the one who raises the fence looks at
    /// afterwards, and asks for the fence then: a stream the shard's one place
    /// for streams, any other write the shard's lock. So a write that finds no
    /// fence is seen by whoever raises it next.
    pub(crate) fn check_ingest_fence(&self) -> Result<(), Status> {
        self.check_fence_for(Brings::Other)
    }

    /// [`Self::check_ingest_fence`] for a write that a fence can let in.
    pub(in crate::node) fn check_fence_for(&self, brings: Brings) -> Result<(), Status> {
        let Some(fence) = self.raised_fence() else {
            return Ok(());
        };
        let passes = match (fence.lets_in, brings) {
            (LetsIn::OpenRow, Brings::Part(part)) => self.awaited_part() == Some(part),
            (LetsIn::Primary, Brings::Replay | Brings::Image) => true,
            _ => false,
        };
        match passes {
            true => Ok(()),
            false => Err(fence.refusal()),
        }
    }

    /// What `request` brings: a record of the primary's log when it says so
    /// and its sender may replay one here, `or` anything else.
    pub(in crate::node) fn brought_by<T>(&self, request: &Request<T>, or: Brings) -> Brings {
        let says_so = request.metadata().contains_key(REPLICA_WRITE_METADATA);
        match says_so && self.authorize_wal_replay(request, true).is_ok() {
            true => Brings::Replay,
            false => or,
        }
    }

    /// The shard for a write outside a stream, or the refusal of the fence.
    pub(in crate::node) fn write_unfenced(
        &self,
        brings: Brings,
    ) -> Result<RwLockWriteGuard<'_, ShardState>, Status> {
        let guard = self.write_awaited()?;
        self.check_fence_for(brings)?;
        Ok(guard)
    }

    /// The shard for the next row of a stream, or the refusal of a fence that
    /// ends the stream.
    pub(in crate::node) fn write_in_stream(
        &self,
    ) -> Result<RwLockWriteGuard<'_, ShardState>, Status> {
        let guard = self.write_awaited()?;
        self.check_stream_goes_on()?;
        Ok(guard)
    }

    fn check_stream_goes_on(&self) -> Result<(), Status> {
        match self.raised_fence() {
            Some(fence) if fence.ends_stream_of(self.stream_brings) => Err(fence.refusal()),
            _ => Ok(()),
        }
    }

    /// This node for one stream, which brings `brings`.
    pub(in crate::node) fn for_stream(&self, brings: Brings) -> Self {
        Self {
            stream_brings: brings,
            ..self.clone()
        }
    }

    /// Answer the stream that this handle is for ([`Self::for_stream`]): with
    /// what `served` makes of it, or with the refusal of a fence that ends it.
    /// The refusal does not wait for the next row, because the shard has one
    /// place for streams, and another one may be let in.
    pub(in crate::node) async fn unless_fenced<T>(
        &self,
        served: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        tokio::select! {
            biased;
            refused = self.end_of_stream() => Err(refused),
            answer = served => answer,
        }
    }

    async fn end_of_stream(&self) -> Status {
        let mut fences = self.ingest_fence.subscribe();
        loop {
            if let Err(refused) = self.check_stream_goes_on() {
                return refused;
            }
            fences.changed().await.expect("this node has the sender");
        }
    }

    fn write_awaited(&self) -> Result<RwLockWriteGuard<'_, ShardState>, Status> {
        #[cfg(test)]
        if let Some(path) = self.config.index_path.as_deref() {
            use crate::compaction::segment_staging_hook::{run_in_call, Point};
            run_in_call(Point::ShardAwaited, self, path)?;
        }
        Ok(write_shard(&self.state))
    }

    /// Claim the single-writer ingest gate, or refuse the stream.
    pub(in crate::node) fn claim_ingest(&self) -> Result<IngestGuard, Status> {
        use std::sync::atomic::Ordering;
        let brings = self.stream_brings;
        // For the caller that need not claim anything: while it holds the
        // claim, a split waits for it.
        self.check_fence_for(brings)?;
        validate_column_tables(&self.config).map_err(Status::failed_precondition)?;
        #[cfg(test)]
        if let Some(path) = self.config.index_path.as_deref() {
            use crate::compaction::segment_staging_hook::{run_in_call, Point};
            run_in_call(Point::IngestAllowed, self, path)?;
        }
        if self
            .ingest_busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Err(Status::failed_precondition(
                "another ingest stream is active on this shard",
            ));
        }
        let claimed = IngestGuard(self.ingest_busy.clone());
        self.check_fence_for(brings)?;
        Ok(claimed)
    }
}
