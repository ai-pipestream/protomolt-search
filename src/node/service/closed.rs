//! A shard that answers no call, because it does not have the rows that it should.

use std::convert::Infallible;
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use tonic::codegen::http::{Request, Response};
use tonic::codegen::{BoxFuture, Service};
use tonic::server::NamedService;
use tonic::Status;

use crate::node::snapshot::has_only_begun;
use crate::node::{read_shard, write_shard, NodeServiceImpl, RepositoryManifest, ShardState};

type Answer = Response<tonic::body::Body>;

/// The calls that a closed shard still takes: an image can give it the rows.
const GIVE_IT_ROWS: [&str; 2] = ["/InstallSnapshot", "/InstallSnapshotFrom"];

/// Whether the shard is closed, and whether it is known to be the right one.
#[derive(Clone, Default)]
pub(in crate::node) struct Closed(Arc<RwLock<State>>);

#[derive(Default)]
struct State {
    /// Why it is closed, if it is.
    reason: Option<String>,
    /// What it needs to be open again, as far as the plane knows.
    #[cfg(feature = "net")]
    lacks: Option<(super::Lacks, Arc<dyn super::KnowsTheRows>)>,
    /// Nobody has asked the plane yet, so not even an image is taken: whether the
    /// shard would become that of the image depends on the answer.
    is_asked_for: bool,
    /// Its agent has found that it is the shard that it should be, with or without
    /// rows.
    is_the_one: bool,
}

impl Closed {
    fn reason(&self) -> Option<String> {
        self.0.read().expect("closed lock").reason.clone()
    }

    /// Returns why it was closed before.
    fn set(&self, reason: Option<String>, is_asked_for: bool) -> Option<String> {
        let mut state = self.0.write().expect("closed lock");
        state.is_asked_for = is_asked_for;
        #[cfg(feature = "net")]
        state.lacks.take();
        state.is_the_one &= reason.is_none();
        std::mem::replace(&mut state.reason, reason)
    }

    fn refusal_of(&self, path: &str) -> Option<Status> {
        let state = self.0.read().expect("closed lock");
        let is_image = GIVE_IT_ROWS.iter().any(|call| path.ends_with(call));
        if is_image && !state.is_asked_for {
            return None;
        }
        let reason = state.reason.as_ref()?;
        Some(Status::unavailable(format!(
            "this shard is closed: {reason}"
        )))
    }
}

impl NodeServiceImpl {
    /// Refuse every call for `reason`, but for an image, which can give the shard
    /// the rows that it lacks. A search would get an answer without them, and a
    /// write would go to a shard that is not the real one. `None` opens it again.
    pub fn close_for(&self, reason: Option<String>) {
        if self.closed.reason() == reason {
            return;
        }
        if let Some(reason) = &reason {
            self.fence_all_but_images(reason.clone());
        }
        if let Some(before) = self.closed.set(reason, false) {
            self.lift_ingest_fence(&before);
        }
    }

    /// [`Self::close_for`] a shard whose files are lost. It takes an image that has
    /// what it `lacks`, by what `agent` knows.
    #[cfg(feature = "net")]
    pub(crate) fn close_without_rows(
        &self,
        reason: String,
        lacks: super::Lacks,
        agent: Arc<dyn super::KnowsTheRows>,
    ) {
        if self.closed.reason().as_ref() != Some(&reason) {
            // It takes the place of the one that was up for another reason.
            self.fence_all_but_images(reason.clone());
        }
        // Both at once, or an image in between would go unchecked.
        let mut state = self.closed.0.write().expect("closed lock");
        state.lacks = Some((lacks, agent));
        state.is_asked_for = false;
        state.reason = Some(reason);
    }

    /// `given`, with what the shard lacks by now if the operator gives that up: a copy
    /// can have come up since the agent read the plan, and it has the rows.
    #[cfg(feature = "net")]
    pub(in crate::node) async fn ask_what_it_lacks(
        &self,
        given: super::GivenBy,
    ) -> Result<super::GivenBy, Status> {
        let agent = {
            let state = self.closed.0.read().expect("closed lock");
            state.lacks.as_ref().map(|(_, agent)| Arc::clone(agent))
        };
        let Some(agent) = agent.filter(|_| given.accepts_loss) else {
            return Ok(given);
        };
        let asked = agent.lacks_now().await.map_err(|error| {
            Status::unavailable(format!(
                "nobody can tell whether another node has the rows that this image lacks, \
                 because the control plane does not say: {error}"
            ))
        })?;
        if let Some(lacks) = &asked {
            // What the image is measured by is also what tells whether rows were given up.
            let mut state = self.closed.0.write().expect("closed lock");
            state.lacks = state.lacks.take().map(|(_, agent)| (lacks.clone(), agent));
        }
        Ok(super::GivenBy { asked, ..given })
    }

    /// Tell the agent if the image that the shard has now is one without all rows.
    #[cfg(feature = "net")]
    pub(in crate::node) fn note_rows_given_up(&self) -> Result<(), Status> {
        let state = self.closed.0.read().expect("closed lock").lacks.clone();
        match state {
            Some((lacks, agent)) if !lacks.can_be(&self.first_log_id()) => {
                agent.goes_on_without().map_err(|error| {
                    Status::internal(format!(
                        "the shard has the image, but stays closed until give-up-copy says that \
                         the missing rows are given up: {error}"
                    ))
                })
            }
            _ => Ok(()),
        }
    }

    /// Refuse every call for `reason`, an image as well, until [`Self::close_for`]
    /// says how it goes on.
    pub fn close_until_known(&self, reason: String) {
        self.fence_ingest(reason.clone());
        self.closed.set(Some(reason), true);
    }

    /// Note that the shard is the one that it should be, if it still names
    /// `first_log_id`: an image can have made it another one since that was read. It
    /// keeps that name from now on, whatever rows somebody gives it.
    pub fn is_the_one(&self, first_log_id: &str) -> bool {
        let guard = read_shard(&self.state);
        let own = guard.wal.as_ref().map_or("", |wal| wal.first_log_id());
        let still = own == first_log_id;
        if still {
            let mut state = self.closed.0.write().expect("closed lock");
            state.is_the_one = true;
        }
        still
    }

    /// Name `first_log_id` as the first log of the shard, which names none
    /// ([`crate::wal::WalManifest::first_log_id`]).
    pub fn take_name(&self, first_log_id: &str) -> Result<(), String> {
        let mut guard = write_shard(&self.state);
        let Some(wal) = guard.wal.as_mut() else {
            return Ok(());
        };
        wal.take_name(first_log_id)
            .map_err(|error| format!("name the first log of the shard: {error}"))
    }

    /// The first log that the shard of `guard` names once an operator has installed
    /// `image`. A closed shard goes on as the one that it should be, if the image has
    /// the rows of that.
    pub(in crate::node) fn first_log_with(
        &self,
        guard: &ShardState,
        image: &RepositoryManifest,
        #[cfg(feature = "net")] given: &super::GivenBy,
    ) -> Result<String, Status> {
        #[cfg(feature = "net")]
        if let Some((lacks, _)) = self.closed.0.read().expect("closed lock").lacks.clone() {
            self.check_no_row_of_clients(guard)?;
            return given
                .asked
                .as_ref()
                .unwrap_or(&lacks)
                .first_log_with(image, given);
        }
        match guard.wal.as_ref() {
            Some(wal) if !self.becomes_that_of_an_image(guard) => Ok(wal.first_log_id().into()),
            _ => Ok(image.wal_first_log_id.clone()),
        }
    }

    /// Whether an image makes the shard of `guard` the one that the image is from.
    /// That is so for one that has nothing and of which nobody knows that it is the
    /// right one, as after a disk was lost.
    pub(in crate::node) fn becomes_that_of_an_image(&self, guard: &ShardState) -> bool {
        let is_the_one = self.closed.0.read().expect("closed lock").is_the_one;
        !is_the_one && has_only_begun(guard)
    }

    /// Why the shard is closed, if it is ([`Self::close_for`]).
    pub fn closed_for(&self) -> Option<String> {
        self.closed.reason()
    }
}

/// The server of a shard, which asks first whether that is closed.
#[derive(Clone)]
pub struct WhileOpen<S> {
    closed: Closed,
    inner: S,
}

impl<S> WhileOpen<S> {
    pub(in crate::node) fn of(node: &NodeServiceImpl, inner: S) -> Self {
        let closed = node.closed.clone();
        WhileOpen { closed, inner }
    }
}

impl<S, B> Service<Request<B>> for WhileOpen<S>
where
    S: Service<
        Request<B>,
        Response = Answer,
        Error = Infallible,
        Future = BoxFuture<Answer, Infallible>,
    >,
{
    type Response = Answer;
    type Error = Infallible;
    type Future = BoxFuture<Answer, Infallible>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        match self.closed.refusal_of(request.uri().path()) {
            Some(refusal) => Box::pin(std::future::ready(Ok(refusal.into_http()))),
            None => self.inner.call(request),
        }
    }
}

impl<S: NamedService> NamedService for WhileOpen<S> {
    const NAME: &'static str = S::NAME;
}
