//! Query revisions, progress delivery, and stream completion.

mod ahead;
mod last_look;
mod one_version;
mod read_versions;
mod remembered;
mod revision;

use super::*;
pub(in crate::coordinator) use last_look::LastLooks;
use revision::combined_scoring_fingerprint;
#[cfg(test)]
pub(super) use revision::query_stream_content_fingerprint;
pub(super) use revision::query_stream_revision;

/// Shared revision state and response sink for one query-stream attempt.
pub(super) struct QueryStreamOutput<'a> {
    pub(super) tx: &'a mpsc::Sender<Result<crate::pb::QueryStreamResponse, Status>>,
    pub(super) revision: &'a mut u64,
    pub(super) scoring_fingerprints: &'a mut Vec<String>,
    pub(super) request_fingerprint: &'a str,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct QueryProgress {
    pub(super) phase: crate::pb::QueryStreamPhase,
    pub(super) hits: Vec<(u64, f32)>,
    pub(super) scoring_fingerprint: String,
}

pub(super) struct QueryProgressPublisher {
    pub(super) sender: watch::Sender<Option<QueryProgress>>,
    // Set before selection, and again when the search starts over. This reader
    // has no progress publisher, so the retained read context cannot form a
    // cycle through the watch channel.
    reader: std::sync::Mutex<Option<Arc<CoordinatorServiceImpl>>>,
}

impl QueryProgressPublisher {
    /// Whether rows were handed on that a client may have been shown.
    pub(super) fn has_shown(&self) -> bool {
        self.sender.borrow().is_some()
    }

    fn reads_with(&self, reader: CoordinatorServiceImpl) {
        *self.reader.lock().expect("progress reader poisoned") = Some(Arc::new(reader));
    }

    fn reader(&self) -> Option<Arc<CoordinatorServiceImpl>> {
        self.reader
            .lock()
            .expect("progress reader poisoned")
            .clone()
    }
}

impl CoordinatorServiceImpl {
    pub(super) fn with_query_progress(
        mut self,
        progress: watch::Sender<Option<QueryProgress>>,
    ) -> Self {
        self.query_progress = Some(Arc::new(QueryProgressPublisher {
            sender: progress,
            reader: std::sync::Mutex::default(),
        }));
        self
    }

    pub(super) fn publish_progress(
        &self,
        phase: crate::pb::QueryStreamPhase,
        mut hits: Vec<(u64, f32)>,
        scoring_fingerprint: impl Into<String>,
    ) {
        let Some(progress) = self.query_progress.as_ref() else {
            return;
        };
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let next = QueryProgress {
            phase,
            hits,
            scoring_fingerprint: scoring_fingerprint.into(),
        };
        progress.sender.send_if_modified(|current| {
            if current.as_ref() == Some(&next) {
                false
            } else {
                *current = Some(next);
                true
            }
        });
    }

    /// Run one `Query` inside its request scope.
    pub(super) async fn execute_query(
        &self,
        request: crate::pb::QueryRequest,
        access: Option<&crate::pb::AccessDecision>,
        grpc_budget: Option<Duration>,
    ) -> Result<crate::pb::QueryResponse, Status> {
        let asks = request_policy::RequestAsks::from(&request);
        self.serve_search(asks, grpc_budget, |scoped| {
            let request = request.clone();
            async move { scoped.query_in_scope(request, access).await }
        })
        .await
    }

    /// Capture before selection and validate after every phase. Every shard's
    /// unchanged interval includes the interval between the two fan-outs;
    /// mutations or lifetime replacement invalidate the response, never retry
    /// just its value fetch against a newer version.
    async fn query_in_scope(
        &self,
        mut request: crate::pb::QueryRequest,
        access: Option<&crate::pb::AccessDecision>,
    ) -> Result<crate::pb::QueryResponse, Status> {
        let disclosure = self
            .field_permissions
            .as_ref()
            .map(|fields| fields.query_with_rerank(&request, self.rerank_spec()))
            .transpose()?;
        let started = std::time::Instant::now();
        let resumed = !request.cursor.is_empty();
        let mut cursor = self.bind_query_cursor(&mut request, access)?;
        crate::query::require_dense_targets(&request)?;
        let dense = crate::query::plans_a_dense_leaf(&request);
        let filter = request.selection.as_ref();
        let filter = filter.and_then(crate::query::required_filter);
        let reader = self
            .ruling_out_by(filter.as_ref())
            .listing(crate::query::prefixes_of(&request));
        let moment = cursor.moment();
        let run = |scoped: Self, reads: Vec<(String, StatsClaim)>| {
            let request = request.clone();
            async move { scoped.query_at(&reads, request, moment).await }
        };
        let (mut scoped, reads, answered) = reader.pin_or_run_ahead(dense, resumed, run).await?;
        // Every call a query makes reads the rows of the version it names, so
        // its answer is of one state where every shard named one.
        scoped.reads_at_pin = scoped.names_pinned_rows();
        // A shard the request went on without holds no version to bind; the
        // answer is then not a complete one and mints no cursor.
        if !self.any_shard_lost() {
            cursor.bind_read_versions(
                scoped
                    .query_read_versions
                    .as_ref()
                    .expect("pinned read versions"),
            )?;
        }
        let mut response = match answered {
            Some(answer) => answer?,
            None => run(scoped.clone(), reads).await?,
        };
        #[cfg(feature = "net")]
        self.recheck_pinned_backend_rows().await?;
        response.set_outcome(self.disclosed_outcome()?);
        if let Some(disclosure) = disclosure {
            disclosure.apply(&mut response);
        }
        if self.document_visibility.is_some() {
            crate::query_disclosure::redact_execution(&mut response);
        }
        continue_only_a_complete_answer(resumed, &mut response)?;
        cursor.finish(&mut response)?;
        response.served_topology_generation = scoped.topology_generation;
        if let Some(profile) = response.profile.as_mut() {
            profile.total_ms = started.elapsed().as_secs_f32() * 1000.0;
        }
        Ok(response)
    }

    /// The answer to `request` of this reader, pinned with `reads`.
    async fn query_at(
        &self,
        reads: &[(String, StatsClaim)],
        request: crate::pb::QueryRequest,
        moment: Option<crate::turbo_bridge::query_reader::QueryMoment>,
    ) -> Result<crate::pb::QueryResponse, Status> {
        if let Some(publisher) = &self.query_progress {
            let mut reader = self.clone();
            reader.query_progress = None;
            publisher.reads_with(reader);
        }
        let search = |reader: Self| {
            let request = request.clone();
            async move { crate::query::execute(&reader, request, moment).await }
        };
        let result = self.knowing_every_column(search).await;
        self.certify_reads(result, reads).await
    }

    /// Name the rows of `result` and refuse it when the data it was read
    /// from moved. The identities are read at the pinned versions, so a row
    /// that moved after the validation asked its shard is refused by that
    /// read, and the two go out together.
    pub(super) async fn certify_reads(
        &self,
        result: Result<crate::pb::QueryResponse, Status>,
        reads: &[(String, StatsClaim)],
    ) -> Result<crate::pb::QueryResponse, Status> {
        let discloses = self
            .field_permissions
            .as_ref()
            .is_none_or(|fields| fields.can_disclose_identity());
        let mut response = match result {
            Ok(response) if discloses => response,
            other => {
                self.validate_read_versions(reads).await?;
                return other;
            }
        };
        let (named, valid) = tokio::join!(
            self.fill_query_identities(&mut response),
            self.validate_read_versions(reads),
        );
        valid?;
        named.map(|()| response)
    }

    pub(super) async fn fill_query_identities(
        &self,
        response: &mut crate::pb::QueryResponse,
    ) -> Result<(), Status> {
        let mut ids: Vec<_> = response
            .hits
            .iter()
            .chain(response.groups.iter().flat_map(|group| &group.hits))
            .map(|hit| hit.doc_id)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let identities = self.selected_identities(&mut ids).await?;
        for hit in response
            .hits
            .iter_mut()
            .chain(response.groups.iter_mut().flat_map(|group| &mut group.hits))
        {
            let identity = identities
                .get(&hit.doc_id)
                .expect("complete candidate identity set");
            if hit.identity.is_some() && &hit.identity != identity {
                return Err(Status::failed_precondition(
                    "query identity differs from the selection identity",
                ));
            }
            hit.identity = identity.clone();
        }
        Ok(())
    }

    /// The identity of every selected row: read from its shard at the
    /// admitted version, or, for a row kept from a shard the request went
    /// on without, the identity the row arrived with.
    async fn selected_identities(
        &self,
        ids: &mut Vec<u64>,
    ) -> Result<HashMap<u64, Option<crate::pb::DocumentIdentity>>, Status> {
        let mut identities = self.kept_identities(ids)?;
        if ids.is_empty() {
            return Ok(identities);
        }
        let claims = self.admitted_read_claims()?;
        let read = self.resolve_candidate_identities_at(ids, &claims).await?;
        if read.len() != ids.len() || ids.iter().any(|id| !read.contains_key(id)) {
            return Err(Status::failed_precondition(
                "query identity fetch omitted a selected row",
            ));
        }
        identities.extend(read);
        Ok(identities)
    }

    /// The next revision of a query stream, or None for one that cannot be
    /// shown. A revision is provisional: one that needs a shard the request
    /// goes on without is skipped, and the final answer says which rows
    /// were kept.
    pub(super) async fn resolve_query_progress(
        &self,
        progress: QueryProgress,
        revision: u64,
    ) -> Result<Option<crate::pb::QueryStreamRevision>, Status> {
        let reader = self
            .query_progress
            .as_ref()
            .and_then(|publisher| publisher.reader())
            .ok_or_else(|| {
                Status::failed_precondition("query progress has no admitted read context")
            })?;
        if reader.any_shard_lost() {
            return Ok(None);
        }
        match reader.progress_revision(progress, revision).await {
            Ok(revision) => Ok(Some(revision)),
            Err(error) if !reader.answer_is_whole() || reader.fanout_terms().may_lose(&error) => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// One revision, read at the versions this request admitted.
    async fn progress_revision(
        &self,
        progress: QueryProgress,
        revision: u64,
    ) -> Result<crate::pb::QueryStreamRevision, Status> {
        let reader = self;
        let claims = reader.admitted_read_claims()?;
        let disclose = reader
            .field_permissions
            .as_ref()
            .is_none_or(|fields| fields.can_disclose_identity());
        let mut ids: Vec<_> = progress.hits.iter().map(|hit| hit.0).collect();
        let identities = if disclose {
            reader.selected_identities(&mut ids).await
        } else {
            Ok(HashMap::new())
        };
        let reads: Vec<_> = reader.node_addrs.iter().cloned().zip(claims).collect();
        reader.validate_read_versions(&reads).await?;
        let identities = identities?;
        let hits = progress
            .hits
            .into_iter()
            .map(|(id, score)| (id, score, identities.get(&id).cloned().flatten()))
            .collect();
        Ok(query_stream_revision(
            revision,
            progress.phase,
            hits,
            progress.scoring_fingerprint,
            if disclose {
                crate::pb::QueryStreamIdentityState::Resolved
            } else {
                crate::pb::QueryStreamIdentityState::Withheld
            },
        ))
    }

    pub(super) async fn query_stream_attempt(
        &self,
        query: crate::pb::QueryRequest,
        access: Option<crate::pb::AccessDecision>,
        grpc_budget: Option<Duration>,
        mut progress_rx: watch::Receiver<Option<QueryProgress>>,
        output: QueryStreamOutput<'_>,
    ) -> Result<crate::pb::QueryResponse, Status> {
        let QueryStreamOutput {
            tx,
            revision,
            scoring_fingerprints,
            request_fingerprint,
        } = output;
        let runner = self.clone();
        let mut execution = tokio::task::JoinSet::new();
        execution.spawn(async move {
            runner
                .execute_query(query, access.as_ref(), grpc_budget)
                .await
        });
        let mut last_content_fingerprint: Option<String> = None;
        let mut progress_open = true;
        loop {
            tokio::select! {
                changed = progress_rx.changed(), if progress_open => {
                    if changed.is_err() { progress_open = false; continue; }
                    let Some(progress) = progress_rx.borrow_and_update().clone() else { continue; };
                    if !progress.scoring_fingerprint.is_empty() && !scoring_fingerprints.contains(&progress.scoring_fingerprint) {
                        scoring_fingerprints.push(progress.scoring_fingerprint.clone());
                    }
                    let Some(snapshot) = self.resolve_query_progress(progress, *revision + 1).await? else { continue; };
                    if last_content_fingerprint.as_ref() == Some(&snapshot.content_fingerprint) { continue; }
                    let fingerprint = snapshot.content_fingerprint.clone();
                    let event = crate::pb::QueryStreamResponse {
                        payload: Some(crate::pb::query_stream_response::Payload::Revision(snapshot)),
                    };
                    match tx.try_send(Ok(event)) {
                        Ok(()) => { *revision += 1; last_content_fingerprint = Some(fingerprint); }
                        Err(mpsc::error::TrySendError::Full(_)) => {},
                        Err(mpsc::error::TrySendError::Closed(_)) => return Err(Status::cancelled("query stream closed")),
                    }
                }
                joined = execution.join_next() => {
                    let mut response = joined.ok_or_else(|| Status::internal("query execution task disappeared"))?
                        .map_err(|_| Status::internal("query execution task failed"))??;
                    // Preserve the last collector order even when execution and
                    // progress become ready together. Identity reads still use
                    // the original admitted context, never a fresh generation.
                    let pending = progress_rx.borrow().clone();
                    if let Some(progress) = pending {
                        if !progress.scoring_fingerprint.is_empty() && !scoring_fingerprints.contains(&progress.scoring_fingerprint) {
                            scoring_fingerprints.push(progress.scoring_fingerprint.clone());
                        }
                        let snapshot = self.resolve_query_progress(progress, *revision + 1).await?;
                        if let Some(snapshot) = snapshot.filter(|s| last_content_fingerprint.as_ref() != Some(&s.content_fingerprint)) {
                            tx.send(Ok(crate::pb::QueryStreamResponse {
                                payload: Some(crate::pb::query_stream_response::Payload::Revision(snapshot)),
                            })).await.map_err(|_| Status::cancelled("query stream closed"))?;
                            *revision += 1;
                        }
                    }
                    response.served_topology_generation = self.topology_generation;
                    scoring_fingerprints.sort(); scoring_fingerprints.dedup();
                    let final_scoring = combined_scoring_fingerprint(scoring_fingerprints, request_fingerprint);
                    let final_hits = response.hits.iter().map(|hit| (hit.doc_id, hit.score, hit.identity.clone())).collect();
                    let state = if self.field_permissions.as_ref().is_some_and(|fields| !fields.can_disclose_identity()) {
                        crate::pb::QueryStreamIdentityState::Withheld
                    } else { crate::pb::QueryStreamIdentityState::Resolved };
                    let snapshot = query_stream_revision(*revision + 1, crate::pb::QueryStreamPhase::Final,
                        final_hits, final_scoring, state);
                    tx.send(Ok(crate::pb::QueryStreamResponse {
                        payload: Some(crate::pb::query_stream_response::Payload::Revision(snapshot)),
                    })).await.map_err(|_| Status::cancelled("query stream closed"))?;
                    *revision += 1;
                    return Ok(response);
                }
            }
        }
    }

    pub(super) fn bind_query_cursor(
        &self,
        request: &mut crate::pb::QueryRequest,
        access: Option<&crate::pb::AccessDecision>,
    ) -> Result<crate::query_cursor::CursorBinding, Status> {
        self.admit(&request.collection)?;
        let routes = self
            .current_topology_routes()
            .into_iter()
            .map(|route| crate::pb::QueryCursorRoute {
                address: route.addr,
                replica: route.replica,
                hash_start: route.hash_range.map(|range| range.0),
                hash_end: route.hash_range.map(|range| range.1),
                placement: route.placement,
            })
            .collect();
        crate::query_cursor::CursorBinding::prepare(
            self.cursor_signer.clone(),
            request,
            crate::pb::QueryCursorContext {
                query_sha256: Vec::new(),
                collection: self.collection.clone(),
                access: access.cloned(),
                topology_generation: self.topology_generation,
                routes,
            },
            self.query_moment(),
        )
    }
}

/// A cursor continues a complete answer only. A page that is not one is
/// refused when it was asked for with a cursor, and carries no cursor to
/// the page after it. One of which a replica gave a part before its primary did is
/// complete: the cursor names the versions of the copies that were read, and the
/// next page is refused when it reads others.
fn continue_only_a_complete_answer(
    resumed: bool,
    response: &mut crate::pb::QueryResponse,
) -> Result<(), Status> {
    use crate::pb::{QueryIssueReason::ReplicaAnswered, QueryStatus};
    let issues = &response.issues;
    let is_complete = match response.status() {
        QueryStatus::Success => true,
        QueryStatus::Warn => {
            !issues.is_empty() && issues.iter().all(|it| it.reason() == ReplicaAnswered)
        }
        _ => false,
    };
    if is_complete {
        return Ok(());
    }
    if resumed {
        return Err(Status::failed_precondition(
            "a cursor continues only a complete answer, and this page is not one; restart from \
             the first page",
        ));
    }
    response.next_cursor.clear();
    Ok(())
}
