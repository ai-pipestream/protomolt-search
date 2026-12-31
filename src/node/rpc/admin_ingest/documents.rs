//! Document write RPCs: plain and mapped ingest, deletion, and replacement.

use crate::node::*;
use crate::replication_wire::VECTORS_FOLLOW_METADATA;
use crate::wal::CallRows;
use crate::write_outcome::nothing_stored;

/// What a call has added.
pub(in crate::node) struct Ingested {
    added: u64,
    /// The id that its first row got.
    first_id: u64,
    /// The first row as it is named now. A compaction can have numbered it anew.
    first_row: Option<crate::pb::RowRef>,
    /// The documents of the shard.
    total: u64,
    wal_generation: u64,
}

/// Go past the first `stored` rows of `source`, which an earlier try has stored. The first
/// one says which documents of its writer wait (`open_from`).
async fn pass_stored(
    source: &mut IngestSource<'_>,
    stored: u64,
) -> Result<Option<crate::pb::RowRef>, Status> {
    let mut open_from = None;
    for row in 0..stored {
        let passed = source.next().await?;
        let mut passed = passed.ok_or_else(super::another_stream)?;
        if row == 0 {
            open_from = passed.req.open_from.take();
        }
    }
    Ok(open_from)
}

impl NodeServiceImpl {
    /// WAL replay requires ADMIN, except on a verified cluster-member channel.
    pub(in crate::node) fn authorize_wal_replay<T>(
        &self,
        request: &Request<T>,
        replay: bool,
    ) -> Result<Option<crate::authorization::AccessPermit>, Status> {
        if !replay {
            return Ok(None);
        }
        let Some(principals) = &self.principals else {
            return Ok(None);
        };
        let metadata = request.metadata();
        if !metadata.contains_key("authorization")
            && crate::control_plane::cluster_membership(request, true)
        {
            return Ok(None);
        }
        let principal = principals.authenticate(metadata)?;
        principals
            .authorize(
                &principal,
                &self.config.collection,
                crate::pb::AccessAction::Admin,
            )
            .map(Some)
    }

    /// Refuse a WAL replay stream that does not start at the row this shard
    /// gives its next document: the one behind every row it holds, also
    /// behind one that is a vector alone. The caller holds the single-writer
    /// ingest slot, so that row cannot move before the stream's first one
    /// applies.
    pub(in crate::node) fn require_document_tip(&self, claimed: u64) -> Result<(), Status> {
        let guard = read_shard(&self.state);
        let documents = guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        let vectors = guard.index.as_ref().map_or(0, VectorIndex::len);
        let tip = self.config.slot_offset + u64::from(documents).max(vectors as u64);
        if claimed != tip {
            return Err(Status::failed_precondition(format!(
                "WAL replay starts at document {claimed}, but this shard's next document is {tip}"
            )));
        }
        Ok(())
    }

    async fn open_analysis_stream_or_refuse(
        &self,
        addr: &str,
        doc: &AddDocumentsRequest,
    ) -> Result<crate::analyzer::AnalyzeStream, Status> {
        // Refuse sidecars lacking AnalyzeStream explicitly rather than
        // falling back to unary per-document RPCs.
        match crate::analyzer::AnalyzeStream::open_with_vocab(
            addr,
            doc.analysis.as_ref(),
            self.vocab.clone(),
            self.doc_session_layers(doc),
        )
        .await
        {
            Ok(session) => Ok(session),
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                Err(Status::failed_precondition(format!(
                    "analysis server at {addr} does not implement AnalyzeStream; \
                     rebuild turbo-kserve from main. Refusing to ingest on the removed \
                     unary path."
                )))
            }
            Err(status) => Err(status),
        }
    }

    pub(in crate::node) async fn run_ingest_source<'a>(
        &self,
        addr: &str,
        source: &mut IngestSource<'a>,
        stored: CallRows,
    ) -> Result<Ingested, Status> {
        let open_from = pass_stored(source, stored.documents).await?;
        let mut added = 0u64;
        let mut first_id = 0u64;
        // One analysis stream covers the whole call; documents apply in
        // arrival order so ids and WAL order stay deterministic.
        if let Some(mut first) = source.next().await.map_err(nothing_stored)? {
            let own = first.req.open_from.take().or(open_from);
            // Of the documents that a primary sealed alone, each follows one that waits.
            let follows_a_log = matches!(self.stream_brings, Brings::Replay(_));
            if source.brings_new_rows() && !follows_a_log {
                self.check_documents_go_on(own.as_ref(), stored)
                    .await
                    .map_err(nothing_stored)?;
            }
            let session = self
                .open_analysis_stream_or_refuse(addr, &first.req)
                .await
                .map_err(nothing_stored)?;
            self.ingest_streamed(session, first, source, addr, &mut added, &mut first_id)
                .await?;
        }
        let guard = read_shard(&self.state);
        let total = guard.bm25.as_ref().map_or(0, |b| b.doc_count());
        let wal_generation = guard.wal.as_ref().map_or(0, WalWriter::generation);
        Ok(Ingested {
            added,
            first_id,
            first_row: self.first_of_the_call(&guard, stored, added)?,
            total,
            wal_generation,
        })
    }

    pub(in crate::node::rpc) async fn handle_add_documents(
        &self,
        request: Request<Streaming<AddDocumentsRequest>>,
    ) -> Result<Response<AddDocumentsResponse>, Status> {
        crate::metrics::timed(Route::AddDocuments, request, |request| async move {
            let replay = replay_first_id(request.metadata())?;
            let replay_permit = self.authorize_wal_replay(&request, replay.is_some())?;
            let ingest = self.claim_ingest()?;
            let stored = ingest.stored;
            let addr = self.config.analysis_addr.clone().ok_or_else(|| {
                Status::unavailable("no analysis backend configured for this shard (analysis_addr)")
            })?;
            let keys = StreamKeys::from_metadata(request.metadata())?;
            if let Some(claimed) = replay {
                self.require_document_tip(claimed)?;
                if request.metadata().contains_key(VECTORS_FOLLOW_METADATA) {
                    self.note_vectors_follow();
                }
            }
            let mut inbound = request.into_inner();
            let mut source = IngestSource::Plain {
                stream: &mut inbound,
                keys,
                logged: replay.is_some(),
                replay_permit: replay_permit.clone().map(Box::new),
            };
            let Ingested {
                added,
                first_id,
                first_row,
                total,
                wal_generation,
            } = self.run_ingest_source(&addr, &mut source, stored).await?;
            crate::metrics::add_ingested(added, 0);
            self.seal_if_due().await?;
            if let Some(permit) = &replay_permit {
                permit.check()?;
            }
            Ok(Response::new(AddDocumentsResponse {
                document_contract_version: crate::document_contract::VERSION,
                added,
                total,
                first_id,
                wal_generation,
                already_stored: stored.documents,
                first_row,
            }))
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_delete_documents(
        &self,
        request: Request<DeleteDocumentsRequest>,
    ) -> Result<Response<DeleteDocumentsResponse>, Status> {
        crate::metrics::timed(Route::DeleteDocuments, request, |request| async move {
            let brings = self.brought_by(&request, Brings::Other);
            let req = request.into_inner();
            let _mutation = self.mutation_gate.read().await;
            let mut guard = self.write_unfenced(brings)?;
            let generation = req.expected_wal_generation;
            let deleted = self.delete_documents_locked(&mut guard, &req.doc_ids, generation)?;
            drop(guard);
            if !matches!(brings, Brings::Replay(_)) {
                self.close_deleted_rows_between_streams()?;
            }
            self.confirmed(brings, Response::new(deleted))
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_commit_replacements(
        &self,
        request: Request<CommitReplacementsRequest>,
    ) -> Result<Response<CommitReplacementsResponse>, Status> {
        crate::metrics::timed(Route::CommitReplacements, request, |request| async move {
            let brings = self.brought_by(&request, Brings::Other);
            let req = request.into_inner();
            let _mutation = self.mutation_gate.read().await;
            let mut guard = self.write_unfenced(brings)?;
            let committed = self.commit_replacements_locked(
                &mut guard,
                &req.replacements,
                req.expected_wal_generation,
            )?;
            self.confirmed(brings, Response::new(committed))
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_ingest_mapped(
        &self,
        request: Request<Streaming<IngestMappedRequest>>,
    ) -> Result<Response<IngestMappedResponse>, Status> {
        crate::metrics::timed(Route::IngestMapped, request, |request| async move {
            let ingest = self.claim_ingest().map_err(nothing_stored)?;
            let stored = ingest.stored;
            let addr = self.config.analysis_addr.clone().ok_or_else(|| {
                nothing_stored(Status::unavailable(
                    "no analysis backend configured for this shard (analysis_addr)",
                ))
            })?;
            let mut inbound = request.into_inner();
            // Protocol: the first message must be the bind, and the bind
            // must stand — fingerprint agreement, declared columns, a body
            // — before a single document streams.
            let bind = match inbound.message().await? {
                Some(IngestMappedRequest {
                    payload: Some(crate::pb::ingest_mapped_request::Payload::Bind(bind)),
                }) => bind,
                _ => {
                    return Err(Status::invalid_argument(
                        "first IngestMappedRequest must be a MappedBind",
                    ))
                }
            };
            self.admit_collection(&bind.collection)
                .map_err(nothing_stored)?;
            let (extractor, analysis) = {
                let _mutation = self.mutation_gate.read().await;
                self.bind_mapped(&bind).map_err(nothing_stored)?
            };
            let fingerprint = extractor.plan().fingerprint.clone();
            let mut source = IngestSource::Mapped(Box::new(MappedSource {
                stream: &mut inbound,
                extractor,
                analysis: analysis.body,
                field_analysis: analysis.fields,
                materialize: bind.materialize.clone(),
                position: 0,
                parents: 0,
                rows: std::collections::VecDeque::new(),
                queued: self.config.write_memory.receive(0),
                original_source: crate::pb::ProtobufSource {
                    descriptor_set: bind.descriptor_set.clone(),
                    message_type: bind.message_type.clone(),
                    payload: Vec::new(),
                },
            }));
            let Ingested {
                added,
                first_id,
                total,
                wal_generation,
                ..
            } = self.run_ingest_source(&addr, &mut source, stored).await?;
            // Each mapped row carries exactly one vector.
            crate::metrics::add_ingested(added, added);
            let parents = match &source {
                IngestSource::Mapped(mapped) => mapped.parents,
                _ => {
                    unreachable!("this handler built a mapped source")
                }
            };
            Ok(Response::new(IngestMappedResponse {
                added,
                total,
                first_id,
                fingerprint,
                parents,
                wal_generation,
                already_stored: stored.documents,
            }))
        })
        .await
    }
}
