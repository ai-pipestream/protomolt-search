//! The reads a parent begins a request with, and its scoring rounds, which a relay
//! answers without a child that failed when the parent accepts that: it says which one it lacks,
//! and the parent leaves that child out of every later call.

use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{
    Bm25QueryRequest, Bm25RescoreRequest, QueryCoverage, QueryIssue, QueryStage, ShardLegsRequest,
};
use crate::placement::ShardMask;

use super::stream_search::child_error;

/// What a parent says of how it reads, as every such call carries it.
pub(super) struct Terms<'a> {
    pub(super) allow_partial: bool,
    pub(super) caller_timeout_ms: Option<u32>,
    /// The deadline of the parent's call.
    pub(super) timeout: Option<Duration>,
    pub(super) left_out: &'a [String],
}

impl<'a> Terms<'a> {
    /// Those of a scoring round.
    pub(super) fn of_scoring(req: &'a Bm25QueryRequest, timeout: Option<Duration>) -> Self {
        Self {
            allow_partial: req.allow_partial_results,
            caller_timeout_ms: req.caller_timeout_ms,
            timeout,
            left_out: &req.left_out,
        }
    }

    /// Those of a hybrid round.
    pub(super) fn of_legs(req: &'a ShardLegsRequest, timeout: Option<Duration>) -> Self {
        Self {
            allow_partial: req.allow_partial_results,
            caller_timeout_ms: req.caller_timeout_ms,
            timeout,
            left_out: &req.left_out,
        }
    }

    /// Those of the scoring of a cascade's pool.
    pub(super) fn of_rescoring(req: &'a Bm25RescoreRequest, timeout: Option<Duration>) -> Self {
        Self {
            allow_partial: req.allow_partial_results,
            caller_timeout_ms: req.caller_timeout_ms,
            timeout,
            left_out: &req.left_out,
        }
    }

    /// `frozen` for one read under these terms.
    pub(super) fn applied_to(&self, frozen: CoordinatorServiceImpl) -> CoordinatorServiceImpl {
        let waits = super::parent_waits(self.caller_timeout_ms, self.timeout);
        frozen
            .passing_on_beside_its_scope()
            .relaying(self.allow_partial, waits)
            .leaving_out(self.left_out)
    }
}

/// An answer that says what it lacks.
pub(super) trait SaysWhatItLacks {
    fn take_told(&mut self) -> (Option<QueryCoverage>, Vec<QueryIssue>);
    fn tell(&mut self, coverage: QueryCoverage, issues: Vec<QueryIssue>);
}

macro_rules! says_what_it_lacks {
    ($($response:ty),* $(,)?) => {$(
        impl SaysWhatItLacks for $response {
            fn take_told(&mut self) -> (Option<QueryCoverage>, Vec<QueryIssue>) {
                (self.coverage.take(), std::mem::take(&mut self.issues))
            }

            fn tell(&mut self, coverage: QueryCoverage, issues: Vec<QueryIssue>) {
                (self.coverage, self.issues) = (Some(coverage), issues);
            }
        }
    )*};
}

says_what_it_lacks!(
    crate::pb::TermStatsResponse,
    crate::pb::GetVectorBackendResponse,
    crate::pb::BrowseShardResponse,
    crate::pb::Bm25QueryResponse,
    crate::pb::Bm25StreamCompletion,
    crate::pb::ShardLegsResponse,
    crate::pb::Bm25RescoreResponse,
);

/// Ask each child of `relaying` that is not left out for its share, by the
/// `requests` made for it, and note what the answers lack. A child that fails is
/// left out when the parent accepts that, and fails the read otherwise. A read
/// that every child failed fails too, and names them all.
pub(super) async fn ask_children<Req, Resp, F, Fut>(
    relaying: &CoordinatorServiceImpl,
    requests: Vec<Option<Req>>,
    route: &'static str,
    stage: QueryStage,
    call: F,
) -> Result<Vec<(usize, Resp)>, Status>
where
    Req: Clone + Send + 'static,
    Resp: SaysWhatItLacks + Send + 'static,
    F: Fn(crate::link::NodeLink, Request<Req>) -> Fut,
    Fut: std::future::Future<Output = Result<Response<Resp>, Status>> + Send + 'static,
{
    ask_wanted_children(relaying, None, requests, (route, stage), call).await
}

/// As [`ask_children`], for a request whose filter rules out the children of
/// `mask`, which have no request. It may rule out all of them.
pub(super) async fn ask_wanted_children<Req, Resp, F, Fut>(
    relaying: &CoordinatorServiceImpl,
    mask: Option<&ShardMask>,
    requests: Vec<Option<Req>>,
    (route, stage): (&'static str, QueryStage),
    call: F,
) -> Result<Vec<(usize, Resp)>, Status>
where
    Req: Clone + Send + 'static,
    Resp: SaysWhatItLacks + Send + 'static,
    F: Fn(crate::link::NodeLink, Request<Req>) -> Fut,
    Fut: std::future::Future<Output = Result<Response<Resp>, Status>> + Send + 'static,
{
    let ask = |child: usize, link| {
        let request = requests[child].clone();
        call(
            link,
            Request::new(request.expect("only children with a request are asked")),
        )
    };
    let named = |child: usize, error| {
        let addr = &relaying.node_addresses()[child];
        child_error(child, addr, route, error)
    };
    let children = (0..requests.len()).filter(|child| requests[*child].is_some());
    let shares = relaying.ask_shards_naming(stage, route, children, ask, named);
    let mut shares = match shares.await {
        Ok(shares) => shares,
        Err(refused) => return Err(super::shards_left::after_a_read(relaying, refused).await),
    };
    for (child, share) in &mut shares {
        let (coverage, issues) = share.take_told();
        // What a relay says of a filtered read leaves out the shards that its
        // filter rules out.
        match mask {
            None => relaying.first_read_told(*child, coverage, issues)?,
            Some(_) => relaying.round_told(*child, coverage, issues)?,
        }
    }
    relaying.children_answered(mask);
    if shares.is_empty() && (mask.is_none() || relaying.require_an_answer().is_err()) {
        return Err(no_child_answered(relaying, route));
    }
    Ok(shares)
}

/// The error of a read that every child failed.
pub(super) fn no_child_answered(relaying: &CoordinatorServiceImpl, route: &str) -> Status {
    let told = relaying.lost_children();
    let told: Vec<&str> = told.iter().map(|issue| &issue.detail[..]).collect();
    let told = format!("relay: no child answered {route}: {}", told.join("; "));
    match relaying.require_an_answer() {
        Err(error) => Status::new(error.code(), told),
        Ok(()) => Status::unavailable(told),
    }
}

/// Say in `merged` how many shards it stands for, and what became of the others. A parent
/// that does not accept a partial answer named those itself, and gets their number alone.
pub(super) fn tell_parent(
    relaying: &CoordinatorServiceImpl,
    merged: &mut impl SaysWhatItLacks,
    allow_partial: bool,
) -> Result<(), Status> {
    let outcome = relaying.request_outcome()?;
    let issues = if allow_partial {
        outcome.issues
    } else {
        Vec::new()
    };
    merged.tell(outcome.coverage, issues);
    Ok(())
}
