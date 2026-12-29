use std::collections::{BTreeMap, HashMap, HashSet};

use tonic::{Request, Status};

use super::CoordinatorServiceImpl;
use crate::pb::{GetDocumentsRequest, GetDocumentsResponse};
use crate::turbo_bridge::rerank::RerankCandidate;

type RerankShardReply = (usize, HashSet<u64>, Result<GetDocumentsResponse, Status>);

impl CoordinatorServiceImpl {
    /// Fetch stored text, sentence spans, and lineage in shortlist order.
    /// A shortlisted document no shard returns text for (never stored,
    /// deleted, or empty) is left out: it has no passage to rerank.
    pub async fn fetch_rerank_candidates(
        &self,
        hit_scores: &[(u64, f64)],
    ) -> Result<Vec<RerankCandidate>, Status> {
        self.fetch_rerank_candidates_with_deadline(hit_scores, 0)
            .await
    }

    /// Bound fallback document reads by the same absolute deadline as reranking.
    /// Dropping this future aborts every in-flight shard RPC via its `JoinSet`.
    pub async fn fetch_rerank_candidates_with_deadline(
        &self,
        hit_scores: &[(u64, f64)],
        finish_deadline_us: u64,
    ) -> Result<Vec<RerankCandidate>, Status> {
        let empty_owners = HashMap::new();
        self.fetch_rerank_candidates_routed(hit_scores, &empty_owners, finish_deadline_us)
            .await
    }

    /// Fetch shortlist candidates bounded by `finish_deadline_us`, routing each
    /// candidate to its known owning shard in `shard_owners` and broadcasting
    /// only candidates whose shard owner is unknown.
    pub async fn fetch_rerank_candidates_routed(
        &self,
        hit_scores: &[(u64, f64)],
        shard_owners: &HashMap<u64, usize>,
        finish_deadline_us: u64,
    ) -> Result<Vec<RerankCandidate>, Status> {
        let remaining = crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us)?;
        let coordinator = match self.query_read_versions {
            Some(_) => self.clone(),
            None => self.request_snapshot().unwrap_or_else(|| self.clone()),
        };
        let fetch =
            coordinator.fetch_rerank_candidates_inner(hit_scores, shard_owners, finish_deadline_us);
        let result = match remaining {
            Some(remaining) => tokio::time::timeout(remaining, fetch).await.map_err(|_| {
                Status::deadline_exceeded("rerank candidate fetch deadline expired")
            })?,
            None => fetch.await,
        };
        // Tonic's transport timeout can finish just before the enclosing
        // timer and surface as Cancelled. Report an exhausted request budget
        // consistently, while preserving cancellation before the deadline.
        if matches!(&result, Err(status) if status.code() == tonic::Code::Cancelled)
            && crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us).is_err()
        {
            return Err(Status::deadline_exceeded(
                "rerank candidate fetch deadline expired",
            ));
        }
        result
    }

    async fn fetch_rerank_candidates_inner(
        &self,
        hit_scores: &[(u64, f64)],
        shard_owners: &HashMap<u64, usize>,
        finish_deadline_us: u64,
    ) -> Result<Vec<RerankCandidate>, Status> {
        if let Some(fields) = &self.field_permissions {
            fields.rerank_candidates()?;
        }
        if hit_scores.is_empty() {
            return Ok(Vec::new());
        }
        let scope = crate::visibility::VisibilityScope::new(self.document_visibility.as_ref())?;
        let mut visibility_known = vec![false; scope.column_count()];
        let mut tasks = self.spawn_rerank_fetches(hit_scores, shard_owners, finish_deadline_us)?;

        let mut shard_replies = BTreeMap::new();
        while let Some(joined) = tasks.join_next().await {
            let (shard, requested, response) = joined.map_err(|err| {
                Status::internal(format!("rerank candidate fetch task failed: {err}"))
            })?;
            shard_replies.insert(shard, (requested, response?));
        }

        let mut seen_docs = HashSet::new();
        let mut responses = BTreeMap::new();
        for (shard, (requested, response)) in shard_replies {
            self.check_read_view(shard, &scope, &response, &mut visibility_known)?;
            for doc in &response.documents {
                if !requested.contains(&doc.doc_id) || !seen_docs.insert(doc.doc_id) {
                    return Err(Status::failed_precondition(
                        "rerank candidate fetch returned an unrequested or duplicate document",
                    ));
                }
            }
            responses.insert(shard, response.documents);
        }
        self.check_visibility_columns(&visibility_known)?;
        Ok(assemble_rerank_candidates(hit_scores, responses))
    }

    fn spawn_rerank_fetches(
        &self,
        hit_scores: &[(u64, f64)],
        shard_owners: &HashMap<u64, usize>,
        finish_deadline_us: u64,
    ) -> Result<tokio::task::JoinSet<RerankShardReply>, Status> {
        let per_shard = rerank_fetch_plan(hit_scores, shard_owners, self.node_addrs.len());
        let mut tasks = tokio::task::JoinSet::new();
        for (shard, doc_ids) in per_shard.into_iter().enumerate() {
            if self.shard_lost(shard) {
                continue;
            }
            if doc_ids.is_empty() && self.document_visibility.is_none() {
                continue;
            }
            let claim = self
                .query_read_versions
                .as_ref()
                .and_then(|claims| claims.get(shard).copied())
                .unwrap_or_default();
            let requested: HashSet<u64> = doc_ids.iter().copied().collect();
            let mut client = self.node_client(&self.node_addrs[shard])?;
            let mut request = Request::new(GetDocumentsRequest {
                doc_ids,
                visibility: self.document_visibility.clone(),
                expected_stats_epoch: claim.epoch,
                expected_stats_incarnation: claim.incarnation(),
                as_of: self.pinned_rows(shard),
            });
            if let Some(remaining) =
                crate::turbo_bridge::remaining_deadline_duration(finish_deadline_us)?
            {
                request.set_timeout(remaining);
            }
            let mark = self.shard_mark(shard);
            tasks.spawn(async move {
                let fetched = client
                    .get_documents(request)
                    .await
                    .map(tonic::Response::into_inner);
                (shard, requested, mark.noted(fetched))
            });
        }
        Ok(tasks)
    }
}

/// The ids each shard is asked for: an id goes to its known owner, or to
/// every shard when its owner is unknown; each shard sees an id once.
fn rerank_fetch_plan(
    hit_scores: &[(u64, f64)],
    shard_owners: &HashMap<u64, usize>,
    shard_count: usize,
) -> Vec<Vec<u64>> {
    let mut per_shard: Vec<Vec<u64>> = vec![Vec::new(); shard_count];
    let mut seen_per_shard: Vec<HashSet<u64>> = vec![HashSet::new(); shard_count];
    for &(doc_id, _) in hit_scores {
        if let Some(&owner) = shard_owners
            .get(&doc_id)
            .filter(|&&shard| shard < shard_count)
        {
            if seen_per_shard[owner].insert(doc_id) {
                per_shard[owner].push(doc_id);
            }
        } else {
            for shard in 0..shard_count {
                if seen_per_shard[shard].insert(doc_id) {
                    per_shard[shard].push(doc_id);
                }
            }
        }
    }
    per_shard
}

/// One candidate per shortlist entry that has stored text, in shortlist
/// order. An entry no shard returned text for is left out; it is never
/// given an empty text.
fn assemble_rerank_candidates(
    hit_scores: &[(u64, f64)],
    responses: BTreeMap<usize, Vec<crate::pb::StoredDocument>>,
) -> Vec<RerankCandidate> {
    let mut docs_by_id = HashMap::with_capacity(hit_scores.len());
    for (_shard, documents) in responses {
        for doc in documents {
            docs_by_id.insert(doc.doc_id, doc);
        }
    }
    hit_scores
        .iter()
        .filter_map(|&(doc_id, prior_score)| {
            let doc = docs_by_id.get(&doc_id).filter(|doc| !doc.text.is_empty())?;
            Some(RerankCandidate {
                doc_id,
                prior_score,
                text: doc.text.clone(),
                sentence_spans: doc
                    .sentence_spans
                    .iter()
                    .map(|span| (span.start, span.end))
                    .collect(),
                lineage_span_start: doc.lineage.as_ref().map_or(0, |l| l.span_start),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::StoredDocument;

    fn stored(doc_id: u64, text: &str) -> StoredDocument {
        StoredDocument {
            doc_id,
            text: text.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_row_without_stored_text_is_left_out_and_never_an_empty_passage() {
        let responses = BTreeMap::from([
            (0, vec![stored(10, "ten"), stored(11, "")]),
            (1, vec![stored(20, "twenty")]),
        ]);
        // 11 is stored with empty text; 12 is stored nowhere.
        let shortlist = [(20, 3.0), (11, 2.0), (12, 1.5), (10, 1.0)];
        let built = assemble_rerank_candidates(&shortlist, responses);
        let texts: Vec<_> = built
            .iter()
            .map(|c| (c.doc_id, c.prior_score, &c.text[..]))
            .collect();
        assert_eq!(texts, [(20, 3.0, "twenty"), (10, 1.0, "ten")]);
    }

    async fn add_text(node: &std::sync::Arc<crate::node::NodeServiceImpl>, text: &str) {
        crate::link::NodeLink::local(node.clone())
            .add_documents(tokio_stream::iter([crate::pb::AddDocumentsRequest {
                text: text.into(),
                analysis: Some(crate::analyzer::body_spec()),
                ..Default::default()
            }]))
            .await
            .unwrap();
    }

    /// The rerank fetch reads the rows Stage 1 pinned, whatever is written
    /// after it. Pinned without them, a shard that moved is refused, not read
    /// at its newer state.
    #[tokio::test]
    async fn a_rerank_fetch_reads_the_pinned_view_after_the_shard_moved() {
        let node = std::sync::Arc::new(crate::node::NodeServiceImpl::new(
            None,
            crate::node::NodeConfig {
                analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
                ..Default::default()
            },
        ));
        add_text(&node, "first passage").await;
        let mut reader = CoordinatorServiceImpl::with_local_nodes(vec![node.clone()]);
        let versions = reader.read_query_versions(true).await.unwrap();
        let named: Vec<_> = versions.into_iter().map(|(_, claim)| claim).collect();
        assert!(named[0].as_of().is_some());
        reader.query_read_versions = Some(std::sync::Arc::new(named.clone()));

        add_text(&node, "second passage").await;
        let gone = crate::pb::DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        };
        let mut link = crate::link::NodeLink::local(node.clone());
        link.delete_documents(gone).await.unwrap();
        let asked = [(0, 1.0), (1, 0.5)];
        let fetched = reader.fetch_rerank_candidates(&asked).await.unwrap();
        let texts: Vec<_> = fetched.iter().map(|c| (c.doc_id, &c.text[..])).collect();
        assert_eq!(texts, [(0, "first passage")]);

        let claim =
            crate::coordinator::StatsClaim::required(named[0].epoch, &named[0].incarnation());
        reader.query_read_versions = Some(std::sync::Arc::new(vec![claim.unwrap()]));
        let refused = reader.fetch_rerank_candidates(&asked).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        // The shard refuses the pinned claim the fetch sends.
        assert!(
            refused
                .message()
                .contains("stale stats epoch: request epoch 2"),
            "{refused}"
        );
    }

    /// A wire peer that answers every GetDocuments with one scripted reply.
    #[derive(Clone)]
    struct DocumentsPeer(crate::pb::GetDocumentsResponse);
    impl tonic::server::NamedService for DocumentsPeer {
        const NAME: &'static str = "ai.protomolt.search.v1.NodeService";
    }
    impl<B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for DocumentsPeer
    where
        B: http_body::Body + Send + 'static,
        B::Error: Into<tonic::codegen::StdError> + Send + 'static,
    {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
        >;
        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
            struct Unary(crate::pb::GetDocumentsResponse);
            impl tonic::server::UnaryService<GetDocumentsRequest> for Unary {
                type Response = GetDocumentsResponse;
                type Future = std::future::Ready<Result<tonic::Response<Self::Response>, Status>>;
                fn call(&mut self, _: tonic::Request<GetDocumentsRequest>) -> Self::Future {
                    std::future::ready(Ok(tonic::Response::new(self.0.clone())))
                }
            }
            let reply = self.0.clone();
            Box::pin(async move {
                Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                    .unary(Unary(reply), request)
                    .await)
            })
        }
    }

    /// A coordinator over one peer answering `reply`, pinned to epoch 4.
    async fn pinned_over(
        reply: GetDocumentsResponse,
    ) -> (CoordinatorServiceImpl, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(DocumentsPeer(reply))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        let mut reader = CoordinatorServiceImpl::new(vec![address]);
        reader.query_read_versions = Some(std::sync::Arc::new(vec![
            crate::coordinator::StatsClaim::required(4, &[1; 32]).unwrap(),
        ]));
        (reader, server)
    }

    fn reply(epoch: u64, docs: &[u64]) -> GetDocumentsResponse {
        GetDocumentsResponse {
            documents: docs.iter().map(|&id| stored(id, "text")).collect(),
            stats_epoch: epoch,
            stats_incarnation: vec![1; 32],
            ..Default::default()
        }
    }

    /// The fetch checks what each shard answered: the read view it echoes
    /// must be the pinned one, and only requested documents, once each.
    #[tokio::test]
    async fn a_reply_off_the_pinned_view_or_with_documents_not_asked_for_is_refused() {
        let (reader, server) = pinned_over(reply(4, &[7])).await;
        let fetched = reader.fetch_rerank_candidates(&[(7, 1.0)]).await.unwrap();
        assert_eq!(fetched.len(), 1);
        server.abort();
        let cases = [
            (reply(5, &[7]), "query data changed"),
            (reply(4, &[7, 8]), "unrequested or duplicate"),
            (reply(4, &[7, 7]), "unrequested or duplicate"),
        ];
        for (answer, needle) in cases {
            let (reader, server) = pinned_over(answer).await;
            let refused = reader
                .fetch_rerank_candidates(&[(7, 1.0)])
                .await
                .unwrap_err();
            assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
            assert!(refused.message().contains(needle), "{needle}: {refused}");
            server.abort();
        }
    }

    /// Two shards that both answer for one document (overlapping slot
    /// ranges) give the fetch a duplicate, which it refuses rather than
    /// picking one copy.
    #[tokio::test]
    async fn a_document_two_shards_return_is_refused() {
        let mut nodes = Vec::new();
        for text in ["one copy", "another copy"] {
            let node = std::sync::Arc::new(crate::node::NodeServiceImpl::new(
                None,
                crate::node::NodeConfig {
                    analysis_addr: Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
                    ..Default::default()
                },
            ));
            add_text(&node, text).await;
            nodes.push(node);
        }
        let reader = CoordinatorServiceImpl::with_local_nodes(nodes);
        let refused = reader
            .fetch_rerank_candidates(&[(0, 1.0)])
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(
            refused.message().contains("unrequested or duplicate"),
            "{refused}"
        );
    }
}
