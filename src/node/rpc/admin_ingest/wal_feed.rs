//! WAL catch-up feed and replicated mapping-binding RPCs.

use crate::node::*;

/// Shard health as of one durable WAL prefix, reported on the feed's last frame.
struct PrefixHealth {
    num_vectors: u64,
    document_slots: u64,
    live_docs: u64,
    deleted_docs: u64,
    scoring_fingerprint: String,
}

impl PrefixHealth {
    /// The rows the catalog seals. What was deleted after the flush marker
    /// in force is live in the prefix that ends there; that includes every
    /// delete of a row that is not sealed.
    fn of_sealed_rows(guard: &ShardState, slot_offset: u64) -> Self {
        let rows = sealed_rows(guard);
        let durable = durable_live_docs(guard, slot_offset);
        let live_docs = durable.as_ref().unwrap_or(&guard.live_docs);
        let deleted_docs = live_docs.deleted_count().min(rows);
        let index = guard.index.as_ref();
        Self {
            num_vectors: index.map_or(0, |_| rows),
            document_slots: guard.bm25.as_ref().map_or(0, |_| rows),
            live_docs: rows - deleted_docs,
            deleted_docs,
            scoring_fingerprint: index
                .map_or_else(String::new, |index| index.descriptor().scoring_fingerprint),
        }
    }
}

/// Refuse a reader whose position is not one this log can go on from.
fn check_wal_position(wal: &WalWriter, req: &ReadWalRequest) -> Result<(), Status> {
    let ReadWalRequest {
        generation,
        after_clock,
    } = *req;
    if generation != wal.generation() {
        return Err(Status::failed_precondition(format!(
            "WAL generation mismatch: requested {generation}, live {}",
            wal.generation()
        )));
    }
    if after_clock > wal.high_watermark() {
        return Err(Status::invalid_argument(format!(
            "after_clock {after_clock} is beyond WAL high watermark {}",
            wal.high_watermark()
        )));
    }
    if after_clock > wal.durable_clock() {
        return Err(Status::failed_precondition(format!(
            "after_clock {after_clock} is past clock {}, up to which this shard has sealed its \
             rows; a document waits for its vector there, so retry once it has come or after a \
             Flush",
            wal.durable_clock()
        )));
    }
    Ok(())
}

/// The records after a requested clock plus the watermark they were read under.
struct WalPrefix {
    generation: u64,
    high_watermark: u64,
    records: Vec<crate::pb::wal::WalRecord>,
    health: PrefixHealth,
}

fn spawn_wal_feed(
    prefix: WalPrefix,
    slot_offset: u64,
) -> ReceiverStream<Result<ReadWalResponse, Status>> {
    let WalPrefix {
        generation,
        high_watermark,
        records,
        health,
    } = prefix;
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        for record in records {
            if tx
                .send(Ok(ReadWalResponse {
                    generation,
                    high_watermark,
                    record: prost::Message::encode_to_vec(&record),
                    completed: false,
                    ..Default::default()
                }))
                .await
                .is_err()
            {
                return;
            }
        }
        let _ = tx
            .send(Ok(ReadWalResponse {
                generation,
                high_watermark,
                record: Vec::new(),
                completed: true,
                num_vectors: health.num_vectors,
                document_slots: health.document_slots,
                live_docs: health.live_docs,
                deleted_docs: health.deleted_docs,
                scoring_fingerprint: health.scoring_fingerprint,
                slot_offset,
            }))
            .await;
    });
    ReceiverStream::new(rx)
}

impl NodeServiceImpl {
    /// Read the WAL records after `req.after_clock` up to the flush marker
    /// in force, and the health of the rows they describe, under one read
    /// lock. A crash now would cut the log back to that marker, so a reader
    /// never gets a record that its shard can lose.
    fn read_wal_prefix(&self, req: &ReadWalRequest) -> Result<WalPrefix, Status> {
        let guard = read_shard(&self.state);
        let wal = guard.wal.as_ref().ok_or_else(|| {
            Status::failed_precondition("this shard has no WAL; live catch-up is unavailable")
        })?;
        // The next open would roll a pending cutover back and remove the
        // generation these records live in, or roll a stranded marker's
        // cutover back and cut off the records past its manifest.
        if guard.pending_compaction.is_some() {
            return Err(Status::failed_precondition(
                "a compaction cutover is pending its closing flush on this shard; call Flush \
                 before reading the WAL",
            ));
        }
        self.check_no_stranded_marker(&guard)?;
        check_wal_position(wal, req)?;
        let records = wal::ClockedTail::start(wal.dir(), req.after_clock)
            .read_through(wal.durable_clock())
            .map_err(|error| Status::failed_precondition(format!("read WAL: {error}")))?;
        Ok(WalPrefix {
            generation: wal.generation(),
            high_watermark: wal.durable_clock(),
            records,
            health: PrefixHealth::of_sealed_rows(&guard, self.config.slot_offset),
        })
    }

    /// The durable prefix after a flush of the whole rows behind it.
    async fn durable_wal_prefix(&self, req: &ReadWalRequest) -> Result<WalPrefix, Status> {
        let needs_flush = self
            .state
            .read()
            .expect("shard state lock poisoned")
            .wal
            .as_ref()
            .is_some_and(|wal| wal.is_dirty() || wal.durable_clock() < wal.high_watermark());
        if needs_flush {
            let service = self.clone();
            tokio::task::spawn_blocking(move || service.flush_whole_rows())
                .await
                .map_err(|error| Status::internal(format!("WAL flush task failed: {error}")))??;
        }
        self.read_wal_prefix(req)
    }

    pub(in crate::node::rpc) async fn handle_read_wal(
        &self,
        request: Request<ReadWalRequest>,
    ) -> Result<Response<<Self as NodeService>::ReadWalStream>, Status> {
        crate::metrics::timed_stream(Route::ReadWal, request, |request| async move {
            let req = request.into_inner();
            let prefix = self.durable_wal_prefix(&req).await?;
            Ok(Response::new(spawn_wal_feed(
                prefix,
                self.config.slot_offset,
            )))
        })
        .await
    }

    pub(in crate::node::rpc) async fn handle_apply_wal_binding(
        &self,
        request: Request<crate::pb::ApplyWalBindingRequest>,
    ) -> Result<Response<crate::pb::ApplyWalBindingResponse>, Status> {
        let req = request.into_inner();
        self.admit_collection(&req.collection)?;
        if req.plan_fingerprint.is_empty() || req.body_path.is_empty() {
            return Err(Status::invalid_argument(
                "WAL binding requires plan_fingerprint and body_path",
            ));
        }
        let incoming = crate::postings::StoredBinding {
            plan_fingerprint: req.plan_fingerprint,
            body_path: req.body_path,
            materialize_sha: req.materialize_sha,
            analysis_sha: req.analysis_sha,
            analysis_contract: req.analysis_contract,
            vector_binding: req.vector_binding,
            index_contract: req.index_contract,
        };
        let _mutation = self.mutation_gate.read().await;
        let mut guard = write_shard(&self.state);
        let analysis_sha = incoming.analysis_sha.clone();
        let vector_binding = incoming.vector_binding.clone();
        let index_contract = incoming.index_contract.clone();
        if let Some(vector) =
            crate::mapped_vector::decode(&vector_binding, &incoming.plan_fingerprint)?
        {
            self.validate_vector_column_name(&vector.field, guard.bm25.as_ref())?;
            self.check_store_dimension(&guard, &vector)?;
        }
        let already_bound = Self::apply_binding_locked(&mut guard, incoming)?;
        Ok(Response::new(crate::pb::ApplyWalBindingResponse {
            already_bound,
            analysis_sha,
            vector_binding,
            index_contract,
        }))
    }
}
