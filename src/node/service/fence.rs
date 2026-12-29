//! The ingest fence: which writes a shard refuses, and until when.

use std::sync::RwLockWriteGuard;

use super::grants::WriteGrants;
use super::hand_over::HandsOver;
use crate::node::*;
use crate::replication_wire::REPLICA_WRITE_METADATA;

/// What keeps writes out of a shard. A write goes in when each lets it.
#[derive(Clone, Default)]
pub(in crate::node) struct IngestFences {
    raised: Option<IngestFence>,
    /// What keeps clients out of a shard that is a copy now, or will be one, in the
    /// order in which it came. They are let in after the last of these is gone, and
    /// stay out also while another fence is up, and after that.
    copy: Vec<String>,
    /// The shard moves to another node.
    pub(super) hands_over: Option<HandsOver>,
    /// The shard is a copy, and another node has the primary one.
    follows: Option<Follows>,
    /// The control plane that says whether clients may write, if there is one.
    plane: Option<Arc<UnderPlane>>,
}

/// That another node has the primary copy.
#[derive(Clone, PartialEq)]
struct Follows {
    /// Where that one is, as far as this node knows.
    primary_addr: Option<String>,
}

/// A shard whose clients write only when the grants say so.
struct UnderPlane {
    shard_id: String,
    grants: Arc<WriteGrants>,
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
    /// The rows that the shard has, in other files.
    Rewrite,
    Other,
}

impl IngestFences {
    /// A shard has one fence besides that of a copy, and the last one counts.
    fn raise(&mut self, reason: String, lets_in: LetsIn) {
        self.lift(&reason);
        self.raised = Some(IngestFence { reason, lets_in });
    }

    fn close_for_clients(&mut self, reason: String) {
        self.lift(&reason);
        self.copy.push(reason);
    }

    /// Why clients stay out, each reason by itself.
    fn for_clients(&self) -> impl Iterator<Item = &String> {
        let closed = self.hands_over.iter().filter(|it| it.is_closed());
        self.copy.iter().chain(closed.map(HandsOver::reason))
    }

    /// Whether a fence with `reason` was up.
    fn lift(&mut self, reason: &str) -> bool {
        let raised = self.raised.take_if(|fence| fence.reason == reason);
        let moves = self.hands_over.take_if(|it| it.reason() == reason);
        let before = self.copy.len();
        self.copy.retain(|copy| copy != reason);
        raised.is_some() || moves.is_some() || self.copy.len() < before
    }

    /// Refuse what a copy does not take: all that is not from its primary.
    /// This also ends a stream that was open before. A split waits for such a
    /// stream and hands on what it brings. Nobody does that for a replica, and
    /// its primary never gets the rows.
    fn check_as_copy(&self, brings: Brings) -> Result<(), Status> {
        let follows = match brings {
            Brings::Replay | Brings::Image => return Ok(()),
            Brings::Rewrite => None,
            Brings::Part(_) | Brings::Other => self.follows.as_ref().map(Follows::reason),
        };
        let Some(reason) = self.copy.first().cloned().or(follows) else {
            return Ok(());
        };
        Err(refusal(&format!(
            "{reason}. This node holds a copy of the shard now, or will when the shard has moved. \
             A copy takes only what its primary has, from a sender that may replay a log"
        )))
    }
}

impl Follows {
    /// Why the copy takes nothing from clients.
    fn reason(&self) -> String {
        let why = "another node has the primary copy of the shard".to_string();
        match &self.primary_addr {
            Some(addr) => format!("{why}, at {addr:?} as far as this one knows"),
            None => why,
        }
    }
}

impl UnderPlane {
    /// Refuse what is from a client while the plane has not granted that.
    fn check(&self, brings: Brings) -> Result<(), Status> {
        match brings {
            Brings::Replay | Brings::Image | Brings::Rewrite => Ok(()),
            Brings::Part(_) | Brings::Other => {
                let granted = self.grants.check(&self.shard_id);
                granted.map_err(refusal)
            }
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
        // The agent asks again on every tick, and searches would wait each
        // time for a lock that waits for the ones before them.
        if self.keeps_clients_out(&reason) {
            return;
        }
        let _between_rows = self.write_awaited();
        self.ingest_fence
            .send_modify(|fences| fences.close_for_clients(reason));
    }

    /// Take no rows from clients, because another node has the primary copy, until
    /// [`Self::lead`]. What the shard's catch-up sends, an image and a compaction
    /// are let in. As with [`Self::fence_clients`], each row is in the shard before
    /// this returns, or refused. Clients that are refused hear of `primary_addr`, or
    /// of the last one that was known.
    pub fn follow_a_primary(&self, primary_addr: Option<&str>) {
        let known = self.ingest_fence.borrow().follows.clone();
        let _between_rows = known.is_none().then(|| self.write_awaited());
        let known = known.and_then(|known| known.primary_addr);
        let follows = Some(Follows {
            primary_addr: primary_addr.map(str::to_string).or(known),
        });
        self.ingest_fence.send_if_modified(|fences| {
            let is_news = fences.follows != follows;
            fences.follows = follows;
            is_news
        });
    }

    /// This is the primary copy, and clients write to it.
    pub fn lead(&self) {
        self.ingest_fence
            .send_if_modified(|fences| fences.follows.take().is_some());
    }

    /// Take writes of clients only when `grants` has them for the shard. The
    /// last call counts.
    pub fn go_by_grants(&self, shard_id: &str, grants: &Arc<WriteGrants>) {
        let plane = self.ingest_fence.borrow().plane.clone();
        if plane.is_some_and(|plane| Arc::ptr_eq(&plane.grants, grants)) {
            return;
        }
        let plane = Arc::new(UnderPlane {
            shard_id: shard_id.to_string(),
            grants: Arc::clone(grants),
        });
        let _between_rows = self.write_awaited();
        self.ingest_fence
            .send_modify(|fences| fences.plane = Some(plane));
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
        self.ingest_fence.borrow().for_clients().next().cloned()
    }

    /// Whether they stay out for `reason`, maybe among others.
    pub fn keeps_clients_out(&self, reason: &str) -> bool {
        let fences = self.ingest_fence.borrow();
        let mut reasons = fences.for_clients();
        reasons.any(|it| it == reason)
    }

    /// The fence reason, when the shard is fenced. That of a copy comes last,
    /// because the other one keeps out more.
    pub fn ingest_fence(&self) -> Option<String> {
        let fences = self.ingest_fence.borrow().clone();
        let raised = fences.raised.map(|fence| fence.reason);
        let moves = fences.hands_over.map(|it| it.reason().clone());
        raised.or(fences.copy.into_iter().next()).or(moves)
    }

    /// Refuse to rewrite a fenced shard.
    ///
    /// A write first takes what the one who raises the fence looks at
    /// afterwards, and asks for the fence then: a stream the shard's one place
    /// for streams, any other write the shard's lock. So a write that finds no
    /// fence is seen by whoever raises it next.
    pub(crate) fn check_ingest_fence(&self) -> Result<(), Status> {
        self.check_fence_for(Brings::Rewrite)
    }

    /// [`Self::check_ingest_fence`] for a write of `brings`.
    pub(in crate::node) fn check_fence_for(&self, brings: Brings) -> Result<(), Status> {
        let fences = self.ingest_fence.borrow().clone();
        if let Some(moves) = &fences.hands_over {
            moves.check_start(brings, || self.awaited_part())?;
        }
        self.check_right_to(brings)?;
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
        if let Some(moves) = &self.ingest_fence.borrow().hands_over {
            moves.check_goes_on(self.stream_brings)?;
        }
        self.check_right_to(self.stream_brings)
    }

    /// Refuse a write that is not for this copy to take.
    fn check_right_to(&self, brings: Brings) -> Result<(), Status> {
        let plane = {
            let fences = self.ingest_fence.borrow();
            fences.check_as_copy(brings)?;
            fences.plane.clone()
        };
        let granted = plane.map_or(Ok(()), |plane| plane.check(brings));
        granted.map_err(|refused| match &self.ingest_fence.borrow().raised {
            // The shard stays closed also when the plane grants the write.
            Some(fence) => refusal(&fence.reason),
            None => refused,
        })
    }

    /// The `answer` to a write that is done. It is refused all the same when the
    /// right to it has ended meanwhile, because another copy can have taken over
    /// without it.
    pub(in crate::node) fn confirmed<T>(&self, brings: Brings, answer: T) -> Result<T, Status> {
        self.check_right_to(brings).map(|()| answer)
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
    /// place for streams, and another one may be let in. A stream that comes when
    /// the fence is up gets the refusal of a call that brought nothing yet.
    pub(in crate::node) async fn unless_fenced<T>(
        &self,
        served: impl std::future::Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        self.check_fence_for(self.stream_brings)?;
        let answer = tokio::select! {
            biased;
            refused = self.end_of_stream() => Err(refused),
            answer = served => answer,
        }?;
        // The shard can have become a copy while `served` came to its end. One that
        // has only closed to move has all that the stream brought, and takes it along.
        self.confirmed(self.stream_brings, answer)
    }

    async fn end_of_stream(&self) -> Status {
        let mut fences = self.ingest_fence.subscribe();
        loop {
            let plane = fences.borrow_and_update().plane.clone();
            let change = plane.as_ref().map(|plane| plane.grants.change());
            if let Err(refused) = self.check_stream_goes_on() {
                return refused;
            }
            let regranted = async {
                match change {
                    Some(change) => change.await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                changed = fences.changed() => changed.expect("this node has the sender"),
                () = regranted => {}
            }
        }
    }

    pub(super) fn write_awaited(&self) -> RwLockWriteGuard<'_, ShardState> {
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
