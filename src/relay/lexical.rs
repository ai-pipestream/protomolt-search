//! Composed lexical routes: term statistics, BM25 pages, and the dictionaries.

use std::future::Future;
use std::time::Duration;

use tonic::{Request, Response, Status};

use crate::link::NodeLink;
use crate::metrics::Route;
use crate::pb::{
    Bm25PhraseQueryRequest, Bm25QueryRequest, Bm25QueryResponse, QueryStage, TermStatsRequest,
    TermStatsResponse,
};
use crate::stats_identity::StatsClaim;

use super::fanout::{claimed_requests, echo_known, fan_out, same_requests, shares_only};
use super::first_reads::{ask_children, tell_parent, Terms};
use super::merge_dictionary::{merge_prefix_expansions, merge_suggest_terms};
use super::merge_lexical::{
    merge_bm25_responses, merge_term_stats, refuse_as_of, refuse_unmerged_bm25,
};
use super::{grpc_timeout, RelayService};

impl RelayService {
    pub(super) async fn handle_term_stats(
        &self,
        request: Request<TermStatsRequest>,
    ) -> Result<Response<TermStatsResponse>, Status> {
        crate::metrics::timed(Route::TermStats, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            crate::visibility::validate_stats_request(&req)?;
            refuse_as_of("TermStats", req.as_of.as_ref())?;
            let opened = self.open_for_first_read(
                "TermStats",
                req.visibility.as_ref(),
                (req.expected_stats_epoch, &req.expected_stats_incarnation),
                &req.left_out,
            )?;
            let terms = Terms {
                allow_partial: req.allow_partial_results,
                caller_timeout_ms: req.caller_timeout_ms,
                timeout,
                left_out: &req.left_out,
            };
            let relaying = terms.applied_to(opened.frozen.clone());
            let requests = opened.requests(std::iter::repeat(()), |(), claim| TermStatsRequest {
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
                caller_timeout_ms: Some(relaying.fanout_timeout_ms()),
                ..req.clone()
            });
            let stage = match req.version_only {
                true => QueryStage::Admission,
                false => QueryStage::Lexical,
            };
            let answered = ask_children(
                &relaying,
                requests,
                "term stats",
                stage,
                |mut link, request| async move { link.term_stats(request).await },
            )
            .await?;
            // A child left out keeps its version, or its mark that it has none; the
            // others give their own.
            let mut epochs = opened.claims;
            for (child, share) in &answered {
                epochs[*child] = StatsClaim::required(share.stats_epoch, &share.stats_incarnation)?;
            }
            let mut merged = merge_term_stats(&req, &shares_only(answered))?;
            merged.stats_incarnation = self.stats_incarnation.bytes()?;
            self.still_current(&opened.pinned, "TermStats")?;
            merged.stats_epoch = self.allocate_token(&opened.pinned, opened.children, epochs)?;
            tell_parent(&relaying, &mut merged, req.allow_partial_results)?;
            Ok(Response::new(merged))
        })
        .await
    }

    pub(super) async fn handle_expand_term_prefix(
        &self,
        request: Request<crate::pb::ExpandTermPrefixRequest>,
    ) -> Result<Response<crate::pb::ExpandTermPrefixResponse>, Status> {
        crate::metrics::timed(Route::ExpandTermPrefix, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            refuse_as_of("ExpandTermPrefix", req.as_of.as_ref())?;
            let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
            let (pinned, frozen, children) = self.pin_children()?;
            let requests = same_requests(&req, children.len());
            let shares = shares_only(
                fan_out(
                    &frozen,
                    &children,
                    requests,
                    timeout,
                    "prefix expansion",
                    |mut link, request| async move { link.expand_term_prefix(request).await },
                )
                .await?,
            );
            let known = echo_known(&scope, &shares, |s| {
                (&s.visibility_fingerprint, &s.visibility_columns_known)
            })?;
            let mut merged = merge_prefix_expansions(req.cap, &shares);
            merged.visibility_fingerprint = scope.fingerprint().to_vec();
            merged.visibility_columns_known = known;
            self.still_current(&pinned, "ExpandTermPrefix")?;
            Ok(Response::new(merged))
        })
        .await
    }

    pub(super) async fn handle_suggest_terms(
        &self,
        request: Request<crate::pb::SuggestTermsRequest>,
    ) -> Result<Response<crate::pb::SuggestTermsResponse>, Status> {
        crate::metrics::timed(Route::SuggestTerms, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            let scope = crate::visibility::VisibilityScope::new(req.visibility.as_ref())?;
            let (pinned, frozen, children) = self.pin_children()?;
            let requests = same_requests(&req, children.len());
            let shares = shares_only(
                fan_out(
                    &frozen,
                    &children,
                    requests,
                    timeout,
                    "dictionary scan",
                    |mut link, request| async move { link.suggest_terms(request).await },
                )
                .await?,
            );
            let known = echo_known(&scope, &shares, |s| {
                (&s.visibility_fingerprint, &s.visibility_columns_known)
            })?;
            let mut merged = merge_suggest_terms(req.max_scan, &shares)?;
            merged.visibility_fingerprint = scope.fingerprint().to_vec();
            merged.visibility_columns_known = known;
            self.still_current(&pinned, "SuggestTerms")?;
            Ok(Response::new(merged))
        })
        .await
    }

    pub(super) async fn handle_bm25_query(
        &self,
        request: Request<Bm25QueryRequest>,
    ) -> Result<Response<Bm25QueryResponse>, Status> {
        crate::metrics::timed(Route::Bm25Query, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let req = request.into_inner();
            refuse_unmerged_bm25("Bm25Query", &req)?;
            let asked = ("Bm25Query", "bm25 query");
            let merged =
                self.score_children(asked, &req, timeout, |mut link, request| async move {
                    link.bm25_query(request).await
                });
            Ok(Response::new(merged.await?))
        })
        .await
    }

    pub(super) async fn handle_bm25_phrase_query(
        &self,
        request: Request<Bm25PhraseQueryRequest>,
    ) -> Result<Response<Bm25QueryResponse>, Status> {
        crate::metrics::timed(Route::Bm25PhraseQuery, request, |request| async move {
            let timeout = grpc_timeout(request.metadata());
            let mut phrase = request.into_inner();
            let query = phrase
                .query
                .take()
                .ok_or_else(|| Status::invalid_argument("Bm25PhraseQuery: query is absent"))?;
            refuse_unmerged_bm25("Bm25PhraseQuery", &query)?;
            let asked = ("Bm25PhraseQuery", "bm25 phrase query");
            let merged = self.score_children(asked, &query, timeout, |mut link, request| {
                let query = Some(request.into_inner());
                let request = Bm25PhraseQueryRequest {
                    query,
                    ..phrase.clone()
                };
                async move { link.bm25_phrase_query(request).await }
            });
            Ok(Response::new(merged.await?))
        })
        .await
    }

    /// Score `req` on every child by `call`, as one shard. `route` and `what` name
    /// the call to the parent and in a child's error.
    async fn score_children<Fut>(
        &self,
        (route, what): (&'static str, &'static str),
        req: &Bm25QueryRequest,
        timeout: Option<Duration>,
        call: impl Fn(NodeLink, Request<Bm25QueryRequest>) -> Fut,
    ) -> Result<Bm25QueryResponse, Status>
    where
        Fut: Future<Output = Result<Response<Bm25QueryResponse>, Status>> + Send + 'static,
    {
        let opened = self.open_for_first_read(
            route,
            None,
            (req.expected_stats_epoch, &req.expected_stats_incarnation),
            &req.left_out,
        )?;
        let relaying = Terms::of_scoring(req, timeout).applied_to(opened.frozen.clone());
        let requests = claimed_requests(req, &opened, |child, claim| {
            child.expected_stats_epoch = claim.epoch;
            child.expected_stats_incarnation = claim.incarnation();
            child.caller_timeout_ms = Some(relaying.fanout_timeout_ms());
        });
        let shares = ask_children(&relaying, requests, what, QueryStage::Lexical, call).await?;
        let mut merged = merge_bm25_responses(req, shares_only(shares))?;
        self.still_current(&opened.pinned, route)?;
        tell_parent(&relaying, &mut merged, req.allow_partial_results)?;
        Ok(merged)
    }
}
