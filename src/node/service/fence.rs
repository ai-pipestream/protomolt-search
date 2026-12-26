//! The ingest fence: which writes a shard refuses, and until when.

use std::sync::RwLockWriteGuard;

use crate::node::*;
use crate::replication_wire::REPLICA_WRITE_METADATA;

/// What keeps writes out of a shard. A write goes in when both let it.
#[derive(Clone, Default)]
pub(in crate::node) struct IngestFences {
    raised: Option<IngestFence>,
    /// What keeps clients out of a shard that is a copy now, or will be one. They
    /// stay out also while another fence is up, and after that one is gone.
    copy: Option<ClientFence>,
}

#[derive(Clone)]
struct ClientFence {
    reason: String,
    /// Whether clients are let in again soon, so that nobody may go by what the
    /// shard holds meanwhile.
    is_brief: bool,
}

/// Why a shard refuses writes, and what it still takes.
#[derive(Clone)]
struct IngestFence {
    reason: String,
    lets_in: LetsIn,
}

#[derive(Clone, Copy)]
enum LetsIn {
    Nothing,
    /// What the last row still waits for.
    OpenRow,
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

impl IngestFences {
    /// A shard has one fence besides that of a copy, and the last one counts.
    fn raise(&mut self, reason: String, lets_in: LetsIn) {
        self.lift(&reason);
        self.raised = Some(IngestFence { reason, lets_in });
    }

    fn close_for_clients(&mut self, fence: ClientFence) {
        self.lift(&fence.reason);
        self.copy = Some(fence);
    }

    /// Whether a fence with `reason` was up.
    fn lift(&mut self, reason: &str) -> bool {
        let raised = self.raised.take_if(|fence| fence.reason == reason);
        let copy = self.copy.take_if(|copy| copy.reason == reason);
        raised.is_some() || copy.is_some()
    }

    /// Refuse what a copy does not take: all that is not from its primary.
    /// This also ends a stream that was open before. A split waits for such a
    /// stream and hands on what it brings. Nobody does that for a replica, and
    /// its primary never gets the rows.
    fn check_as_copy(&self, brings: Brings) -> Result<(), Status> {
        match (&self.copy, brings) {
            (None, _) | (_, Brings::Replay | Brings::Image) => Ok(()),
            (Some(ClientFence { reason, .. }), _) => Err(refusal(&format!(
                "{reason}. This node holds a copy of the shard now, or will when the shard has \
                 moved. A copy takes only what its primary has, from a sender that may replay a log"
            ))),
        }
    }
}

fn refusal(why: &str) -> Status {
    Status::failed_precondition(format!("ingest is fenced on this shard: {why}"))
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

    /// Keep a shard closed for `reason` that is a replica now, or will be one
    /// because it moves to another node: what its catch-up sends
    /// ([`REPLICA_WRITE_METADATA`]) and a snapshot are let in, unless a fence
    /// that is up for another reason keeps them out. What a client sends would be
    /// in this copy alone, also in a stream that is open already, and that ends.
    /// Each row is in the shard before this returns, or refused.
    pub fn fence_clients(&self, reason: String) {
        self.raise_client_fence(reason, false);
    }

    /// [`Self::fence_clients`] for a step after which they can be let in again.
    /// The shard's health doesn't say meanwhile that it takes no writes.
    pub fn fence_clients_briefly(&self, reason: String) {
        self.raise_client_fence(reason, true);
    }

    fn raise_client_fence(&self, reason: String, is_brief: bool) {
        // The agent asks again on every tick, and searches would wait each
        // time for a lock that waits for the ones before them.
        if self.fence_of_clients().as_ref() == Some(&reason) {
            return;
        }
        let fence = ClientFence { reason, is_brief };
        let _between_rows = self.write_awaited();
        self.ingest_fence
            .send_modify(|fences| fences.close_for_clients(fence));
    }

    fn raise_fence(&self, reason: String, lets_in: LetsIn) {
        self.ingest_fence
            .send_modify(|fences| fences.raise(reason, lets_in));
    }

    /// Take back the fence raised with `reason`. One that was raised since
    /// for another reason stays.
    pub fn lift_ingest_fence(&self, reason: &str) {
        self.ingest_fence
            .send_if_modified(|fences| fences.lift(reason));
    }

    /// Why clients stay out ([`Self::fence_clients`]), if they do.
    pub fn fence_of_clients(&self) -> Option<String> {
        let fences = self.ingest_fence.borrow();
        fences.copy.as_ref().map(|fence| fence.reason.clone())
    }

    /// Whether what clients have written is final: they stay out, and not only
    /// for a moment. Another copy takes over by this.
    pub(in crate::node) fn takes_no_writes(&self) -> bool {
        let fences = self.ingest_fence.borrow();
        fences.copy.as_ref().is_some_and(|fence| !fence.is_brief)
    }

    /// The fence reason, when the shard is fenced. That of a copy comes last,
    /// because the other one keeps out more.
    pub fn ingest_fence(&self) -> Option<String> {
        let fences = self.ingest_fence.borrow().clone();
        let copy = fences.copy.map(|fence| fence.reason);
        fences.raised.map(|fence| fence.reason).or(copy)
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
        let fences = self.ingest_fence.borrow().clone();
        fences.check_as_copy(brings)?;
        let Some(fence) = fences.raised else {
            return Ok(());
        };
        let passes = match (fence.lets_in, brings) {
            (LetsIn::OpenRow, Brings::Part(part)) => self.awaited_part() == Some(part),
            _ => false,
        };
        match passes {
            true => Ok(()),
            false => Err(refusal(&fence.reason)),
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
        let guard = self.write_awaited();
        self.check_fence_for(brings)?;
        Ok(guard)
    }

    /// The shard for the next row of a stream, or the refusal of a fence that
    /// ends the stream.
    pub(in crate::node) fn write_in_stream(
        &self,
    ) -> Result<RwLockWriteGuard<'_, ShardState>, Status> {
        let guard = self.write_awaited();
        self.check_stream_goes_on()?;
        Ok(guard)
    }

    fn check_stream_goes_on(&self) -> Result<(), Status> {
        self.ingest_fence.borrow().check_as_copy(self.stream_brings)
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
        let answer = tokio::select! {
            biased;
            refused = self.end_of_stream() => Err(refused),
            answer = served => answer,
        }?;
        // The shard can have become a copy while `served` came to its end.
        self.check_stream_goes_on()?;
        Ok(answer)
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

    fn write_awaited(&self) -> RwLockWriteGuard<'_, ShardState> {
        #[cfg(test)]
        if let Some(path) = self.config.index_path.as_deref() {
            use crate::compaction::segment_staging_hook::{run_in_call, Point};
            run_in_call(Point::ShardAwaited, self, path).unwrap();
        }
        write_shard(&self.state)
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
