//! The nodes below a relay that a request already goes on without.

use super::{Coverage, RequestScope, ScopeState};
use std::sync::Arc;

use tonic::Status;

use crate::coordinator::CoordinatorServiceImpl;
use crate::pb::{
    Bm25RescoreResponse, QueryCoverage, QueryIssue, QueryIssueReason, QueryStage, QueryStatus,
};
use crate::query_status::{is_shard_loss, lacks_a_child_status};

impl ScopeState {
    /// The first node the relay `shard` said it answered without.
    pub(super) fn loss_below(&self, shard: usize) -> Option<&QueryIssue> {
        self.relayed[shard].iter().find(|it| is_shard_loss(it))
    }

    /// The addresses of the nodes the relay `shard` said it answered
    /// without. One whose rows the answer kept is not among them: those rows
    /// still need it.
    pub(super) fn left_out(&self, shard: usize) -> Vec<String> {
        let lost = || self.relayed[shard].iter().filter(|i| is_shard_loss(i));
        let kept: Vec<&str> = lost()
            .filter(|issue| issue.rows_retained > 0)
            .map(|issue| issue.target.as_str())
            .collect();
        let mut out: Vec<String> = Vec::new();
        for issue in lost() {
            let target = issue.target.as_str();
            let named = out.iter().any(|known| known == target);
            if !target.is_empty() && !named && !kept.contains(&target) {
                out.push(target.to_string());
            }
        }
        out
    }
}

impl RequestScope {
    /// The scope of a request whose shards have these `replicas`. A reader that is
    /// pinned to one copy of each shard no longer names them.
    pub(crate) fn beside(mut self, replicas: &[Option<String>]) -> Self {
        for (copied, replica) in self.copied.iter_mut().zip(replicas) {
            *copied = replica.is_some();
        }
        self
    }

    /// A fan-out of this request asks fewer shards than there are, by its filter.
    pub(crate) fn rules_shards_out(&self) {
        self.state().ruled_shards_out = true;
    }

    pub(crate) fn ruled_shards_out(&self) -> bool {
        self.state().ruled_shards_out
    }

    /// Count the shards at `targets` as missing from the start: the caller
    /// of this relay already goes on without them. Their health is not
    /// marked, since nothing was asked of them.
    fn leave_out(&self, targets: &[String]) {
        let mut state = self.state();
        state.told_left_out = targets.to_vec();
        for (shard, primary) in self.primaries.iter().enumerate() {
            if !targets.contains(primary) {
                continue;
            }
            state.shards[shard] = Coverage::Missing;
            state.lost_targets.insert(primary.clone());
            state.issues.push(QueryIssue {
                reason: QueryIssueReason::ShardUnavailable as i32,
                stage: QueryStage::Admission as i32,
                shard: Some(shard as u32),
                target: primary.clone(),
                detail: "left out: the request already goes on without it".to_string(),
                rows_retained: 0,
            });
        }
    }
}

impl CoordinatorServiceImpl {
    /// What this request tells the relay `shard` it already goes on without:
    /// the nodes below it that an earlier scan of the request lost. Lost
    /// once, a node stays out for the rest of the request, as a shard asked
    /// directly does. Empty for a node, and outside a query that pinned its
    /// read versions, since a relay needs one to stand for what it leaves
    /// out. A relay's own scan has none pinned: it hands on what its caller
    /// named, whichever child that lies below.
    pub(crate) fn left_out(&self, shard: usize) -> Vec<String> {
        match (&self.request_scope, &self.query_read_versions) {
            (Some(scope), Some(_)) => scope.state().left_out(shard),
            (Some(scope), None) => scope.state().told_left_out.clone(),
            _ => Vec::new(),
        }
    }

    /// The nodes below the relay `shard` that this request goes on without, for a
    /// first read, which takes the names without a version. As
    /// [`Self::scan_left_out`], but an older relay takes no name for a first read,
    /// and is sent none that it did not say in one.
    pub(crate) fn known_left_out(&self, shard: usize) -> Vec<String> {
        match self.tells_of_losses(shard) {
            true => self.scan_left_out(shard),
            false => self.left_out(shard),
        }
    }

    /// The nodes below the relay `shard` that this request goes on without, for a
    /// scan or a scoring round, which take the names without a version: those of
    /// [`Self::left_out`], and outside a pinned query also what the relay itself
    /// lost to an earlier call.
    pub(crate) fn scan_left_out(&self, shard: usize) -> Vec<String> {
        let mut out = self.left_out(shard);
        if let (Some(scope), None) = (&self.request_scope, &self.query_read_versions) {
            let state = scope.state();
            let lost = state.left_out(shard).into_iter();
            out.extend(lost.filter(|name| !state.told_left_out.contains(name)));
        }
        out
    }

    /// [`Self::scan_left_out`] of every shard.
    pub(crate) fn left_out_by_shard(&self) -> Vec<Vec<String>> {
        let shards = 0..self.node_addrs.len();
        shards.map(|shard| self.scan_left_out(shard)).collect()
    }

    /// Whether the relay `shard` told this request before of every node whose loss
    /// is among `issues`.
    pub(crate) fn lost_below(&self, shard: usize, issues: &[QueryIssue]) -> bool {
        let known = |target: &str| {
            self.request_scope.as_ref().is_some_and(|scope| {
                let told = &scope.state().relayed[shard];
                let mut told = told.iter().filter(|issue| is_shard_loss(issue));
                told.any(|issue| issue.target == target)
            })
        };
        let mut losses = issues.iter().filter(|issue| is_shard_loss(issue));
        losses.all(|issue| known(&issue.target))
    }

    /// How many shards below the relay `shard` its last answer lacked, or had in part.
    fn lacks_below(&self, shard: usize) -> u32 {
        let scope = self.request_scope.as_ref();
        let below = scope.and_then(|scope| scope.state().below[shard]);
        below.map_or(0, |it| it.shards_missing.saturating_add(it.shards_partial))
    }

    /// Refuse the scores of the relay `shard` when it left nodes out that the scan had:
    /// another copy of it answered that. The rows of those nodes would stand unscored in
    /// an answer that calls every shard complete. A loss it tells of now is let through,
    /// since the round then runs again.
    pub(in crate::coordinator) fn scored_every_node(
        &self,
        shard: usize,
        scored: &Bm25RescoreResponse,
    ) -> Result<(), Status> {
        let Some(coverage) = &scored.coverage else {
            return Ok(());
        };
        let missing = coverage.shards_missing;
        if missing <= self.lacks_below(shard) || !self.lost_below(shard, &scored.issues) {
            return Ok(());
        }
        let told =
            format!("shard {shard} left {missing} shards below it unscored, not all by the scan");
        let told = Status::unavailable(told);
        Err(lacks_a_child_status(told, coverage.shards_complete))
    }

    /// Whether a first read or a scoring round of `shard` may come back without a node
    /// below it. Not when the shard has a replica: that one may answer for all of
    /// them, in a second run when this reader is pinned to the primary. Nor when
    /// rows of the relay may be in the answer already: they may be of the node it
    /// loses now, and only the relay knows which.
    pub(crate) fn may_read_partly(&self, shard: usize) -> bool {
        self.may_list_partly(shard) && !self.gave_rows(shard)
    }

    /// As [`Self::may_read_partly`], for a listing or a hybrid round: the route that
    /// adds their rows to rows it has already begins again when this loses a node.
    pub(crate) fn may_list_partly(&self, shard: usize) -> bool {
        let allows = |scope: &Arc<RequestScope>| scope.allows_partial() && !scope.copied[shard];
        self.request_scope.as_ref().is_some_and(allows)
    }

    /// How many shards, and nodes below relays, this request was told are lost.
    pub(in crate::coordinator) fn losses(&self) -> usize {
        self.request_scope.as_ref().map_or(0, |scope| {
            let state = scope.state();
            state.all_issues().filter(is_shard_loss).count()
        })
    }

    /// Whether `shard` is a relay that said in this request what it lacks.
    pub(crate) fn tells_of_losses(&self, shard: usize) -> bool {
        let scope = self.request_scope.as_ref();
        scope.is_some_and(|scope| scope.state().says_what_it_lacks[shard])
    }

    /// Whether `shard` answered a scan or a scoring round of this run.
    fn gave_rows(&self, shard: usize) -> bool {
        let gave = |scope: &Arc<RequestScope>| {
            matches!(
                scope.state().shards[shard],
                Coverage::Complete | Coverage::Partial
            )
        };
        self.request_scope.as_ref().is_some_and(gave)
    }

    /// Take over what the relay `shard` says its first read or scoring round lacks. It has to be
    /// told before anything of the answer is kept for later requests. A node says
    /// nothing, and neither does an older relay, which answers for all.
    pub(crate) fn first_read_told(
        &self,
        shard: usize,
        coverage: Option<QueryCoverage>,
        issues: Vec<QueryIssue>,
    ) -> Result<(), Status> {
        if let (Some(_), Some(coverage)) = (&self.request_scope, &coverage) {
            self.keep_leaf_shards(shard, coverage.shards_planned, issues.is_empty());
        }
        self.round_told(shard, coverage, issues)
    }

    /// As [`Self::first_read_told`], for a round whose filter may rule out shards below
    /// the relay: what it says does not count those.
    pub(crate) fn round_told(
        &self,
        shard: usize,
        coverage: Option<QueryCoverage>,
        issues: Vec<QueryIssue>,
    ) -> Result<(), Status> {
        if let (Some(scope), Some(_)) = (&self.request_scope, &coverage) {
            scope.state().says_what_it_lacks[shard] = true;
        }
        // Without causes it is short of the nodes that this request named itself.
        let status = match issues[..] {
            [] if coverage.is_none_or(|it| it.shards_missing <= self.lacks_below(shard)) => {
                return Ok(());
            }
            [] => QueryStatus::Success,
            _ => QueryStatus::Warn,
        };
        self.shard_reported(shard, status as i32, coverage, issues)
    }

    /// This relay scan without the children at `targets`.
    pub(crate) fn leaving_out(self, targets: &[String]) -> Self {
        if let Some(scope) = &self.request_scope {
            scope.leave_out(targets);
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::health_ledger::HealthLedger;
    use crate::coordinator::request_policy::{RequestAsks, RequestPolicy};
    use crate::coordinator::FanoutLimits;

    fn scope() -> RequestScope {
        let limits = FanoutLimits::default();
        let policy = RequestPolicy::resolve(RequestAsks::default(), limits, true, None).unwrap();
        let shards = vec!["http://a".to_string(), "http://b".to_string()];
        RequestScope::new(policy, shards, Arc::new(HealthLedger::default()))
    }

    fn issue(reason: QueryIssueReason, target: &str, rows_retained: u64) -> QueryIssue {
        QueryIssue {
            reason: reason as i32,
            stage: QueryStage::Dense as i32,
            shard: Some(1),
            target: target.to_string(),
            detail: "gone".to_string(),
            rows_retained,
        }
    }

    fn report(scope: &RequestScope, issues: Vec<QueryIssue>) {
        let warn = QueryStatus::Warn as i32;
        scope.below(0, warn, None, issues).unwrap();
    }

    #[test]
    fn only_a_node_lost_without_kept_rows_is_left_out_and_each_is_named_once() {
        let scope = scope();
        let lost = QueryIssueReason::ShardUnavailable;
        report(
            &scope,
            vec![
                issue(lost, "http://gone", 0),
                issue(QueryIssueReason::ShardTimeout, "http://slow", 0),
                issue(QueryIssueReason::ReplicaFailover, "http://covered", 0),
                issue(lost, "http://kept", 3),
                issue(lost, "http://kept", 0),
                issue(lost, "", 0),
            ],
        );
        assert_eq!(scope.state().left_out(0), ["http://gone", "http://slow"]);
        assert!(scope.state().left_out(1).is_empty());

        // A second scan reports the node it was told to leave out, and one
        // more: only the new one is news.
        report(
            &scope,
            vec![issue(lost, "http://gone", 0), issue(lost, "http://next", 0)],
        );
        assert_eq!(
            scope.state().left_out(0),
            ["http://gone", "http://slow", "http://next"]
        );
        let outcome = scope.outcome();
        let gone = |issue: &&QueryIssue| issue.target == "http://gone";
        assert_eq!(outcome.issues.iter().filter(gone).count(), 1);
    }

    #[test]
    fn a_relay_counts_the_shards_its_caller_left_out_as_missing() {
        let scope = scope();
        scope.leave_out(&["http://b".to_string(), "http://below-a".to_string()]);
        assert!(!scope.is_lost(0));
        assert!(scope.is_lost(1));
        let outcome = scope.outcome();
        assert_eq!(outcome.issues.len(), 1, "{:?}", outcome.issues);
        assert_eq!(outcome.issues[0].target, "http://b");
        assert_eq!(outcome.coverage.shards_missing, 1);
    }
    fn short_of_b() -> (QueryCoverage, Vec<QueryIssue>) {
        let coverage = QueryCoverage {
            shards_planned: 2,
            shards_complete: 1,
            shards_missing: 1,
            ..Default::default()
        };
        let lost = issue(QueryIssueReason::ShardUnavailable, "http://b1", 0);
        (coverage, vec![lost])
    }

    fn above_a_relay(leaves: u32) -> CoordinatorServiceImpl {
        let above = CoordinatorServiceImpl::new(vec!["http://relay".into()]);
        above.health.leaves_reported("http://relay", leaves);
        above
    }

    /// The relay may have started again since, and count the node it lost as one
    /// shard where it is a relay over more.
    #[test]
    fn an_answer_without_a_node_never_lowers_the_shards_known_below_a_relay() {
        for (known, kept) in [(1, 2), (2, 2), (5, 5)] {
            let above = above_a_relay(known);
            let (coverage, issues) = short_of_b();
            let request = above.relaying(true, None);
            request.first_read_told(0, Some(coverage), issues).unwrap();
            assert_eq!(above.leaf_shards_below(), kept);
            let whole = QueryCoverage {
                shards_planned: 2,
                shards_complete: 2,
                ..Default::default()
            };
            request.first_read_told(0, Some(whole), Vec::new()).unwrap();
            assert_eq!(above.leaf_shards_below(), 2);
        }
    }

    /// Some of its rows may be of the node it loses now.
    #[test]
    fn a_relay_whose_rows_are_in_the_answer_reads_for_all_of_its_nodes() {
        let request = above_a_relay(2).relaying(true, None);
        assert!(request.may_read_partly(0));
        request.children_answered(None);
        assert!(!request.may_read_partly(0));
        assert!(request.may_list_partly(0), "a listing begins again");
        request.forget_dropped_run();
        assert!(request.may_read_partly(0));
    }

    /// Without a pinned version the node is named to the calls that take a name
    /// without one, and an older relay, which takes none, is not sent any.
    #[test]
    fn a_node_lost_to_a_first_read_is_left_out_of_the_scans_that_follow() {
        let above = above_a_relay(2);
        let request = above.relaying(true, None);
        let (coverage, issues) = short_of_b();
        let warn = QueryStatus::Warn as i32;
        request
            .shard_reported(0, warn, Some(coverage), issues.clone())
            .unwrap();
        assert!(request.known_left_out(0).is_empty(), "only a scan said so");
        assert_eq!(request.scan_left_out(0), ["http://b1"]);
        request
            .first_read_told(0, Some(coverage), issues.clone())
            .unwrap();
        assert_eq!(request.known_left_out(0), ["http://b1"]);
        assert!(request.left_out(0).is_empty(), "a rescore needs a version");
        assert!(request.lost_below(0, &issues));
        let other = issue(QueryIssueReason::ShardTimeout, "http://b2", 0);
        assert!(!request.lost_below(0, &[other]));
        // It is missing also when the relay is not asked for rows after that.
        let outcome = request.request_outcome().unwrap();
        assert_eq!(outcome.coverage.shards_missing, 1);
        assert_eq!(outcome.issues.len(), 1);
    }
    /// Rows of the node are in hand from another copy of the relay, and would go without
    /// a score.
    #[test]
    fn scores_without_a_node_that_the_scan_had_are_refused() {
        let request = above_a_relay(2).relaying(true, None);
        let (short, issues) = short_of_b();
        let without = |issues: &[QueryIssue]| Bm25RescoreResponse {
            coverage: Some(short),
            issues: issues.to_vec(),
            ..Default::default()
        };
        assert!(
            request.scored_every_node(0, &without(&issues)).is_ok(),
            "news"
        );
        let warn = QueryStatus::Warn as i32;
        let first_read = request.shard_reported(0, warn, Some(short), issues.clone());
        first_read.unwrap();
        assert!(
            request.scored_every_node(0, &without(&[])).is_ok(),
            "as short"
        );
        let whole = QueryCoverage {
            shards_planned: 2,
            shards_complete: 2,
            ..Default::default()
        };
        let success = QueryStatus::Success as i32;
        let scan = request.shard_reported(0, success, Some(whole), Vec::new());
        scan.unwrap();
        for issues in [&[][..], &issues] {
            let refused = request.scored_every_node(0, &without(issues)).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::Unavailable);
            assert_eq!(crate::query_status::shards_left(&refused), 1);
        }
    }
    /// A relay whose own relay was told of the node says how many are missing, and no
    /// more. The parent of both hears of it that way alone.
    #[test]
    fn a_node_left_out_further_down_is_missing_here_too() {
        let request = above_a_relay(2).relaying(false, None);
        let (short, _) = short_of_b();
        request.round_told(0, Some(short), Vec::new()).unwrap();
        request.children_answered(None);
        let outcome = request.request_outcome().unwrap();
        assert_eq!(outcome.coverage.shards_missing, 1);
        assert!(outcome.issues.is_empty());
    }
}
