//! Compaction, health, vector backend, and vector write RPCs.

mod documents;
mod snapshot;
mod wal_feed;

#[cfg(feature = "net")]
pub(crate) use snapshot::StagedImage;

use crate::node::write_memory::InFlight;
use crate::node::*;
use crate::pb::RowRef;

/// Whether the exact-vector sidecar covers every row the shard serves.
fn exact_vectors_available(guard: &ShardState) -> bool {
    guard.exact_vectors.as_ref().is_some_and(|exact| {
        if let Some(index) = guard.index.as_ref() {
            exact.len() == index.len() && exact.dim() == index.dim_opt()
        } else if let Some(store) = guard.bm25.as_ref() {
            exact.len() == store.next_doc_id() as usize
        } else {
            true
        }
    })
}

fn another_stream() -> Status {
    Status::invalid_argument(
        "this is not the stream that its writer sent before: the rows that the shard has of \
         that one do not end where a row or a batch of this one does",
    )
}

impl NodeServiceImpl {
    /// How many of the `stored` vectors of an earlier try are behind `batch`, which is one of
    /// them. A batch is stored as a whole.
    fn after_stored_batch(&self, stored: u64, batch: &AddVectorsRequest) -> Result<u64, Status> {
        let dim = match batch.dim {
            0 => read_shard(&self.state)
                .index
                .as_ref()
                .and_then(VectorIndex::dim_opt),
            dim => Some(dim as usize),
        };
        let rows = dim.map_or(0, |dim| batch.vectors.len() / dim) as u64;
        stored.checked_sub(rows).ok_or_else(another_stream)
    }

    /// Store `batch` of a stream once there is room for it, as its first one or not. Returns
    /// how many rows it has added and the id of the first.
    async fn store_streamed_batch(
        &self,
        batch: AddVectorsRequest,
        key: Option<Vec<u8>>,
        begins: bool,
    ) -> Result<(u64, u64), Status> {
        let service = self.clone();
        let _in_flight = self.vector_room(&batch).await?;
        let mutation = self.mutation_gate.clone().read_owned().await;
        tokio::task::spawn_blocking(move || {
            let _mutation = mutation;
            let applied = service.apply_streamed_batch(batch, key, begins)?;
            let memory = &service.config.write_memory;
            memory.vectors_landed(&service.sealer);
            Ok(applied)
        })
        .await
        .map_err(|e| Status::internal(format!("add task failed: {e}")))?
    }

    /// Wait for room for `batch` and count it until the returned value
    /// drops. Vectors for documents the tail already holds always get in:
    /// until they arrive those documents cannot be written out.
    async fn vector_room(&self, batch: &AddVectorsRequest) -> Result<InFlight, Status> {
        let awaited = {
            let guard = read_shard(&self.state);
            let vectors = guard.index.as_ref().map_or(0, |i| i.len() as u64);
            guard
                .bm25
                .as_ref()
                .is_some_and(|shard| u64::from(shard.next_doc_id()) > vectors)
        };
        if !awaited {
            self.write_room().await?;
        }
        Ok(self
            .config
            .write_memory
            .receive(prost::Message::encoded_len(batch) as u64))
    }

    pub(super) async fn handle_compact_shard(
        &self,
        request: Request<crate::pb::CompactShardRequest>,
    ) -> Result<Response<crate::pb::CompactShardResponse>, Status> {
        crate::metrics::timed(Route::CompactShard, request, |request| async move {
            let req = request.into_inner();
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.compact_shard(&req))
                .await
                .map_err(|e| Status::internal(format!("compaction task failed: {e}")))?
                .map(Response::new)
        })
        .await
    }

    pub(super) async fn handle_health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        let guard = read_shard(&self.state);
        let (num_vectors, document_slots) = guard.vector_and_document_slots();
        let (dim, bit_width, vector_backend, scoring_fingerprint, quality_contract) =
            self.vector_shape(&guard);
        let bm25_docs = guard.bm25.as_ref().map_or(0, Bm25Shard::doc_count);
        let exact_vector_rows = guard.exact_vectors.as_ref().map_or(0, |s| s.len() as u64);
        let exact_vectors_available = exact_vectors_available(&guard);
        let exact_vectors_mmap = guard
            .exact_vectors
            .as_ref()
            .is_some_and(ExactVectorStore::is_mapped);
        let physical_docs = guard.rows_with_the_log();
        let deleted_docs = guard.deleted_with_the_log();
        let wal = guard.wal.as_ref();
        let vector_embedding = guard.stated_embedding()?;
        let bound = guard.stored_vector_binding()?;
        let bound_vector_field = bound.map(|bound| bound.field).unwrap_or_default();
        let sealed_rows = super::backend_rows::sealed_rows(&guard, self.config.slot_offset)?;
        // While rows are on their way back from the log, a part that seems to
        // be missing can be the next one to come back.
        let open_rows = match guard.rows_in_the_log() {
            Some(_) => None,
            None => guard.open_rows(self.config.slot_offset),
        };
        let waits_for_vector = match guard.rows_in_the_log() {
            Some(_) => None,
            None => guard.waits_for_vector(self.config.slot_offset)?,
        };
        let waits_since = waits_for_vector.as_ref().and_then(|_| guard.waits_since());
        Ok(Response::new(HealthResponse {
            waits_for_vector,
            waits_since_unix_ms: waits_since,
            sealed_rows,
            vector_embedding,
            multi_res_vector_version: 1,
            document_contract_version: crate::document_contract::VERSION,
            collection: self.config.collection.clone(),
            num_vectors,
            dim,
            bits_per_dimension: bit_width,
            slot_offset: self.config.slot_offset,
            slot_limit: self.config.slot_limit,
            bm25_docs,
            bm25_building: false,
            ingest_active: self.ingest_busy.load(std::sync::atomic::Ordering::Acquire),
            vector_backend,
            scoring_fingerprint,
            quality_contract,
            exact_vectors_available,
            exact_vector_rows,
            exact_vectors_mmap,
            live_docs: physical_docs - deleted_docs,
            deleted_docs,
            live_revision: guard.live_docs.revision(),
            log_trouble: wal.and_then(WalWriter::cannot_log).map(Into::into),
            bound_vector_field,
            holds_vectors: !guard.holds_no_vectors(),
            wal_generation: wal.map_or(0, |wal| wal.generation()),
            wal_high_watermark: wal.map_or(0, |wal| wal.high_watermark()),
            wal_clocked: wal.is_some(),
            wal_log_id: wal.map_or_else(String::new, |wal| wal.log_id().to_string()),
            wal_made_from: wal.and_then(|wal| wal.made_from()).map(Into::into),
            wal_earlier_logs: wal.map_or_else(Vec::new, earlier_logs),
            wal_took_in: wal.map_or_else(Vec::new, |wal| {
                wal.took_in().into_iter().map(Into::into).collect()
            }),
            wal_first_log_id: wal.map_or_else(String::new, |wal| wal.first_log_id().to_string()),
            wal_quiet_since: wal.and_then(WalWriter::quiet_since),
            document_slots,
            shard: Some(self.shard_identity()),
            open_rows,
            plan_refused: self.plan_refused().unwrap_or_default(),
            follow_turn: self.follow_turn().unwrap_or(0),
        }))
    }

    /// The vector shape health states: dimension, bits per dimension, backend
    /// kind, scoring fingerprint and quality contract, or the configured
    /// backend and bit width while the shard has no index.
    fn vector_shape(&self, guard: &ShardState) -> (u32, u32, String, String, String) {
        match guard.index.as_ref() {
            Some(index) => {
                let descriptor = index.descriptor();
                (
                    index.dim_opt().unwrap_or(0) as u32,
                    index.bits_per_dimension().unwrap_or(self.config.bit_width) as u32,
                    descriptor.backend_kind,
                    descriptor.scoring_fingerprint,
                    format!("{:?}", descriptor.quality_contract).to_ascii_lowercase(),
                )
            }
            None => (
                0,
                self.config.bit_width as u32,
                self.config.vector_backend.clone(),
                String::new(),
                String::new(),
            ),
        }
    }

    pub(super) async fn handle_get_vector_backend(
        &self,
        _request: Request<GetVectorBackendRequest>,
    ) -> Result<Response<GetVectorBackendResponse>, Status> {
        let guard = read_shard(&self.state);
        let deleted_docs = guard.deleted_with_the_log();
        let (wal_generation, wal_high_watermark) = guard
            .wal
            .as_ref()
            .map_or((0, 0), |wal| (wal.generation(), wal.high_watermark()));
        let stats_epoch = guard.stats_epoch;
        let stats_incarnation = guard.stats_incarnation.bytes()?;
        let vector_embedding = guard.stated_embedding()?;
        let Some(index) = guard.index.as_ref() else {
            return Ok(Response::new(GetVectorBackendResponse {
                descriptor: None,
                config: None,
                num_vectors: 0,
                host: Some(crate::dense_policy::local_host_profile()),
                deleted_docs,
                wal_generation,
                wal_high_watermark,
                stats_epoch,
                read_epoch: stats_epoch,
                read_incarnation: stats_incarnation.clone(),
                stats_incarnation,
                leaf_shards: 1,
                vector_embedding,
                shard: Some(self.shard_identity()),
                coverage: None,
                issues: Vec::new(),
            }));
        };
        let config = index
            .backend_config()
            .map_err(|e| Status::internal(format!("read vector backend config: {e}")))?;
        Ok(Response::new(GetVectorBackendResponse {
            descriptor: Some(wire_backend_descriptor(index)),
            config: Some(wire_backend_config(&config)),
            num_vectors: guard.vector_and_document_slots().0,
            host: Some(crate::dense_policy::local_host_profile()),
            deleted_docs,
            wal_generation,
            wal_high_watermark,
            stats_epoch,
            read_epoch: stats_epoch,
            read_incarnation: stats_incarnation.clone(),
            stats_incarnation,
            leaf_shards: 1,
            vector_embedding,
            shard: Some(self.shard_identity()),
            coverage: None,
            issues: Vec::new(),
        }))
    }

    pub(super) async fn handle_configure_vector_backend(
        &self,
        request: Request<ConfigureVectorBackendRequest>,
    ) -> Result<Response<ConfigureVectorBackendResponse>, Status> {
        let service = self.clone();
        let mutation = self.mutation_gate.clone().read_owned().await;
        let already_configured = tokio::task::spawn_blocking(move || {
            let _mutation = mutation;
            service.apply_backend_config(request.into_inner())
        })
        .await
        .map_err(|e| Status::internal(format!("calibration task failed: {e}")))??;
        Ok(Response::new(ConfigureVectorBackendResponse {
            already_configured,
        }))
    }

    pub(super) async fn handle_add_vectors(
        &self,
        request: Request<Streaming<AddVectorsRequest>>,
    ) -> Result<Response<AddVectorsResponse>, Status> {
        crate::metrics::timed(Route::AddVectors, request, |request| async move {
            let ingest = self.claim_ingest()?;
            let already_stored = ingest.stored.vectors;
            let mut stored = already_stored;
            let mut behind_stored = None;
            let mut keys = StreamKeys::from_metadata(request.metadata())?;
            let mut inbound = request.into_inner();
            let mut added = 0u64;
            let mut first_id = 0u64;
            let follows_a_log = matches!(self.stream_brings, Brings::Replay(_));
            let written: Result<(), Status> = async {
                while let Some(mut batch) = inbound.message().await? {
                    let key = keys.next_row("vector")?;
                    if stored > 0 {
                        // The rest of the vectors belongs as far behind the row that the first
                        // one names.
                        let named = batch.first_row.take().map(|row| RowRef {
                            id: row.id + already_stored,
                            ..row
                        });
                        behind_stored = behind_stored.or(named);
                        stored = self.after_stored_batch(stored, &batch)?;
                        continue;
                    }
                    if !batch.vectors.is_empty() {
                        read_shard(&self.state).check_write_model(&batch.embedding_model)?;
                    }
                    batch.embedding_model.clear();
                    // Nobody else adds rows while this stream has the shard, so its
                    // first vector says where all of them belong.
                    let begins = added == 0 && !batch.vectors.is_empty() && !follows_a_log;
                    if begins && already_stored > 0 {
                        batch.first_row = behind_stored.take();
                    }
                    let (batch_added, batch_first_id) =
                        self.store_streamed_batch(batch, key, begins).await?;
                    if added == 0 && batch_added > 0 {
                        first_id = batch_first_id;
                    }
                    added += batch_added;
                    self.seal_if_due().await?;
                }
                Ok(())
            }
            .await;
            written.map_err(|error| match follows_a_log {
                true => error,
                false => stored_a_part(error, already_stored, added, first_id),
            })?;
            keys.finish("vector")?;
            if stored > 0 {
                return Err(another_stream());
            }
            let (total, wal_generation) = {
                let guard = read_shard(&self.state);
                (
                    guard.index.as_ref().map_or(0, |i| i.len() as u64),
                    guard.wal.as_ref().map_or(0, WalWriter::generation),
                )
            };
            crate::metrics::add_ingested(0, added);
            Ok(Response::new(AddVectorsResponse {
                added,
                total,
                first_id,
                wal_generation,
                already_stored,
            }))
        })
        .await
    }

    pub(super) async fn handle_flush(
        &self,
        request: Request<FlushRequest>,
    ) -> Result<Response<FlushResponse>, Status> {
        // A catch-up flushes before it moves its cursor: one of a turn that
        // has ended learns so here.
        let brings = self.brought_by(&request, Brings::Other);
        self.check_replay_turn(brings)?;
        // A log has documents alone where its primary sealed them so.
        let mode = match matches!(brings, Brings::Replay(_)) {
            true => TailSeal::Any,
            false => TailSeal::Whole,
        };
        let service = self.clone();
        let mutation = self.mutation_gate.clone().read_owned().await;
        let resp = tokio::task::spawn_blocking(move || {
            let _mutation = mutation;
            if mode == TailSeal::Whole {
                service.close_deleted_rows_between_streams()?;
            }
            service.flush_index_with(mode)
        })
        .await
        .map_err(|e| Status::internal(format!("flush task failed: {e}")))??;
        #[cfg(feature = "net")]
        if let Some(endpoint) = self.config.vocab_kserve_endpoint.as_deref() {
            let export_batch = {
                let guard = read_shard(&self.state);
                let bm25_view = guard.bm25.as_ref().map(|s| s.field_view(0));
                let shard_docs = guard.bm25.as_ref().map_or(0, |s| s.doc_count());
                self.vocab.as_ref().and_then(|vocab| {
                    let stats = vocab.live_stats();
                    let terms_ch = stats
                        .into_iter()
                        .find(|c| c.channel == crate::pb::storage::VocabChannel::Terms as i32)?;
                    let doc_count = shard_docs.max(terms_ch.documents);
                    if doc_count == 0 || terms_ch.heavy_hitters.is_empty() {
                        return None;
                    }
                    let freqs: Vec<(String, u64)> = terms_ch
                        .heavy_hitters
                        .into_iter()
                        .filter_map(|hh| {
                            let df = bm25_view
                                .as_ref()
                                .map(|v| u64::from(v.df(&hh.term)))
                                .unwrap_or(hh.count)
                                .min(doc_count);
                            (df > 0).then_some((hh.term, df))
                        })
                        .collect();
                    (!freqs.is_empty()).then_some((doc_count, freqs))
                })
            };
            if let Some((doc_count, freqs)) = export_batch {
                let remote = crate::analyzer::remote_client_for(endpoint, &Default::default())?;
                crate::vocab::export_corpus_statistics_to_kserve(
                    &remote,
                    crate::analyzer::CORPUS_LANGUAGE,
                    "shard-vocab",
                    doc_count,
                    &freqs,
                    0,
                )
                .await?;
            }
        }
        Ok(Response::new(resp))
    }
}

/// The identities the log `wal` wrote under before its restarts, as health
/// and the WAL feed state them.
pub(super) fn earlier_logs(wal: &crate::wal::WalWriter) -> Vec<crate::pb::LogEnd> {
    (wal.earlier().iter())
        .map(|it| crate::pb::LogEnd {
            log_id: it.log_id.clone(),
            end_clock: it.end_clock,
        })
        .collect()
}
