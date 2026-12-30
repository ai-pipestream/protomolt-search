//! The ingest fence: which writes a shard refuses, and until when.

use std::sync::atomic::AtomicU64;
use std::sync::RwLockWriteGuard;

use super::grants::WriteGrants;
use super::hand_over::HandsOver;
#[cfg(feature = "net")]
use crate::node::snapshot::has_only_begun;
use crate::node::*;
use crate::replication_wire::{FOLLOW_TURN_METADATA, REPLICA_WRITE_METADATA};

/// Why a copy takes nothing from clients.
const FOLLOWS: &str = "another node has the primary copy of the shard";

/// The last turn handed out in this process: each role a shard is given takes
/// the next, so no turn of a shard's earlier role, or of a shard that was here
/// before under the same name, matches a later one.
static TURNS: AtomicU64 = AtomicU64::new(0);

/// Who a shard takes rows from. A shard that no control plane placed has the
/// first one, and takes what it did before roles were kept.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(in crate::node) enum Role {
    #[default]
    Unplaced,
    /// A copy that takes only the log of its primary, from a catch-up that
    /// began in this turn.
    Follows(u64),
    /// The primary copy: it takes rows from clients, and nothing from the log
    /// of another.
    Leads(u64),
}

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
    /// Who the shard takes rows from.
    role: Role,
    /// Where the primary copy is that this one follows, as far as this node knows.
    primary_addr: Option<String>,
    /// Why the node's agent takes no plan for the shard now, if it does not.
    plan_refused: Option<String>,
    /// The control plane that says whether clients may write, if there is one.
    plane: Option<Arc<UnderPlane>>,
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
    /// A whole shard for the place of this one.
    Image,
}

/// What a write brings, as far as a fence goes by it.
#[derive(Clone, Copy)]
pub(in crate::node) enum Brings {
    /// One part of each row.
    Part(RowPart),
    /// A record of the primary's log, sent in the turn named, if one is.
    Replay(Option<u64>),
    /// A whole shard for the place of this one, laid in the turn named, if one
    /// is. An operator's restore names none.
    Image(Option<u64>),
    /// A record of the shard's own log, brought back when it opens.
    OwnLog,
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
        // Nothing of a client is lost with the rows of a closed shard, and only an image
        // of an operator brings them back, whatever role it has.
        let is_closed = |fence: &IngestFence| matches!(fence.lets_in, LetsIn::Image);
        if matches!(brings, Brings::Image(None)) && self.raised.as_ref().is_some_and(is_closed) {
            return Ok(());
        }
        let follows = match brings {
            Brings::OwnLog => return Ok(()),
            Brings::Replay(turn) => return self.role.check_replay(turn),
            Brings::Image(turn) => return self.role.check_image(turn),
            Brings::Rewrite => None,
            Brings::Part(_) | Brings::Other => self.follows().then(|| self.why_it_follows()),
        };
        let Some(reason) = self.copy.first().cloned().or(follows) else {
            return Ok(());
        };
        Err(refusal(&format!(
            "{reason}. This node holds a copy of the shard now, or will when the shard has moved. \
             A copy takes only what its primary has, from a sender that may replay a log"
        )))
    }

    /// Refuse all but an image for a shard that lacks the rows it should have. This
    /// also ends a stream that was open before: its rows would be in a shard that is
    /// not the real one.
    fn check_as_closed(&self, brings: Brings) -> Result<(), Status> {
        let is_closed = |fence: &&IngestFence| matches!(fence.lets_in, LetsIn::Image);
        match (self.raised.as_ref().filter(is_closed), brings) {
            (None, _) | (_, Brings::Image(_)) => Ok(()),
            (Some(fence), _) => Err(refusal(&fence.reason)),
        }
    }
}

impl IngestFences {
    fn follows(&self) -> bool {
        matches!(self.role, Role::Follows(_))
    }

    /// Why a copy that follows takes nothing from clients.
    fn why_it_follows(&self) -> String {
        match &self.primary_addr {
            Some(addr) => format!("{FOLLOWS}, at {addr:?} as far as this one knows"),
            None => FOLLOWS.to_string(),
        }
    }
}

impl Role {
    /// A record of another log comes only to a copy that follows, from the
    /// catch-up of its present turn. One that names no turn comes from a
    /// sender outside the control plane, and only an unplaced shard takes it.
    fn check_replay(self, turn: Option<u64>) -> Result<(), Status> {
        match (self, turn) {
            (Role::Unplaced, _) => Ok(()),
            (Role::Follows(now), Some(turn)) if turn == now => Ok(()),
            (Role::Follows(now), Some(turn)) => Err(refusal(&format!(
                "this record of the primary's log was sent in turn {turn}, and the copy follows \
                 in turn {now} since: its role changed after the catch-up that sent it began"
            ))),
            (Role::Follows(_), None) => Err(refusal(
                "a record of a primary's log came with no turn, and the control plane placed \
                 this copy: only its own catch-up writes to it",
            )),
            (Role::Leads(_), _) => Err(refusal(
                "this copy is the primary, and applies nothing from the log of another",
            )),
        }
    }

    /// An image comes to a copy that follows, laid in by its present turn or by
    /// an operator, or to an unplaced shard.
    fn check_image(self, turn: Option<u64>) -> Result<(), Status> {
        match (self, turn) {
            (Role::Unplaced | Role::Follows(_), None) => Ok(()),
            (Role::Follows(now), Some(turn)) if turn == now => Ok(()),
            (Role::Follows(now), Some(turn)) => Err(refusal(&format!(
                "this image was fetched in turn {turn}, and the copy follows in turn {now} \
                 since: its role changed after the image was asked for"
            ))),
            (Role::Unplaced, Some(_)) => {
                Err(refusal("an image of a turn came to an unplaced shard"))
            }
            (Role::Leads(_), _) => Err(refusal(
                "this copy is the primary, and an image would take rows of clients from it. \
                 Restore it where the control plane has it as a copy: drain the node, or make \
                 another copy the primary with ForcePromoteReplica, and install the image there",
            )),
        }
    }
}

impl UnderPlane {
    /// Refuse what is from a client while the plane has not granted that.
    fn check(&self, brings: Brings) -> Result<(), Status> {
        match brings {
            Brings::OwnLog | Brings::Replay(_) | Brings::Image(_) | Brings::Rewrite => Ok(()),
            Brings::Part(_) | Brings::Other => {
                let granted = self.grants.check(&self.shard_id);
                granted.map_err(refusal)
            }
        }
    }
}

fn next_turn() -> u64 {
    TURNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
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

    /// [`Self::fence_ingest`] for a shard that lacks rows which an image can bring. A
    /// stream that is open ends, too.
    pub(super) fn fence_all_but_images(&self, reason: String) {
        self.raise_fence(reason, LetsIn::Image);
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
    /// of the last one that was known. Whether the shard took rows from clients before.
    pub fn follow_a_primary(&self, primary_addr: Option<&str>) -> bool {
        let took_rows = !self.ingest_fence.borrow().follows();
        let _between_rows = took_rows.then(|| self.write_awaited());
        self.ingest_fence.send_if_modified(|fences| {
            let known = fences.primary_addr.clone();
            let addr = primary_addr.map(str::to_string).or(known.clone());
            if took_rows {
                fences.role = Role::Follows(next_turn());
            }
            fences.primary_addr = addr;
            took_rows || fences.primary_addr != known
        });
        took_rows
    }

    /// This is the primary copy, and clients write to it. A record of another
    /// log that is being applied is in the shard before this returns; any that
    /// comes after is refused. Whether the shard did not lead before.
    pub fn lead(&self) -> bool {
        self.lead_holding().is_some()
    }

    /// [`Self::lead`], with what the shard held as it began to lead: its vector
    /// slots, document slots and deleted rows, as its health counts them. `None`
    /// when it led already.
    pub fn lead_holding(&self) -> Option<(u64, u64, u64)> {
        if matches!(self.ingest_fence.borrow().role, Role::Leads(_)) {
            return None;
        }
        let guard = self.write_awaited();
        let (vectors, documents) = guard.vector_and_document_slots();
        let held = (vectors, documents, guard.deleted_with_the_log());
        self.ingest_fence.send_modify(|fences| {
            fences.role = Role::Leads(next_turn());
            fences.primary_addr = None;
        });
        Some(held)
    }

    /// Refuse a call of a catch-up whose turn is not the shard's now. Any other
    /// call passes.
    pub(in crate::node) fn check_replay_turn(&self, brings: Brings) -> Result<(), Status> {
        match brings {
            Brings::Replay(turn) => self.ingest_fence.borrow().role.check_replay(turn),
            _ => Ok(()),
        }
    }

    /// Who the shard takes rows from now.
    pub(in crate::node) fn role(&self) -> Role {
        self.ingest_fence.borrow().role
    }

    /// Say in the shard's health why its agent takes no plan now, or, with
    /// `None`, that it takes them again.
    pub fn refuse_plans(&self, why: Option<String>) {
        self.ingest_fence.send_if_modified(|fences| {
            std::mem::replace(&mut fences.plan_refused, why.clone()) != why
        });
    }

    /// Why the agent takes no plan for the shard now, if it does not.
    pub fn plan_refused(&self) -> Option<String> {
        self.ingest_fence.borrow().plan_refused.clone()
    }

    /// The turn of the copy's present role, whichever it is; 0 while unplaced.
    /// Equal at two moments when the role did not change between them.
    pub fn role_turn(&self) -> u64 {
        match self.role() {
            Role::Unplaced => 0,
            Role::Follows(turn) | Role::Leads(turn) => turn,
        }
    }

    /// The turn of the copy's catch-up, while it follows.
    pub fn follow_turn(&self) -> Option<u64> {
        match self.role() {
            Role::Follows(turn) => Some(turn),
            _ => None,
        }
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

    /// Refuse an image for a closed shard that leads and has taken anything since it
    /// began.
    #[cfg(feature = "net")]
    pub(in crate::node) fn check_no_row_of_clients(
        &self,
        guard: &ShardState,
    ) -> Result<(), Status> {
        let role = self.ingest_fence.borrow().role;
        match role {
            Role::Leads(_) if !has_only_begun(guard) => role.check_image(None),
            _ => Ok(()),
        }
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
            (LetsIn::Image, Brings::Image(_)) => true,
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
        if !(says_so && self.authorize_wal_replay(request, true).is_ok()) {
            return or;
        }
        let turn = request.metadata().get(FOLLOW_TURN_METADATA);
        let turn = turn.and_then(|it| it.to_str().ok()?.parse().ok());
        Brings::Replay(turn)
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
            fences.check_as_closed(brings)?;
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
        // The shard can have become a copy while `served` came to its end, or turned out
        // to lack its rows. One that has only closed to move has all that the stream
        // brought, and takes it along.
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
