//! WAL catch-up feed and replicated mapping-binding RPCs.

use crate::node::*;

/// Shard health as of one durable WAL prefix, reported on the feed's last frame.
struct PrefixHealth {
    rows: SealedRows,
    scoring_fingerprint: String,
}

impl PrefixHealth {
    fn of_sealed_rows(guard: &ShardState, slot_offset: u64) -> Self {
        let index = guard.index.as_ref();
        Self {
            rows: SealedRows::of(guard, slot_offset),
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
        ref log_id,
    } = *req;
    if generation != wal.generation() {
        return Err(Status::failed_precondition(format!(
            "WAL generation mismatch: requested {generation}, live {}",
            wal.generation()
        )));
    }
    if !wal.manifest().holds_position(log_id, after_clock) {
        return Err(Status::failed_precondition(format!(
            "WAL log mismatch: the reader is at clock {after_clock} of log {log_id:?}, this \
             shard's live log is {:?} and numbers other records there; the reader needs a new \
             base snapshot",
            wal.log_id()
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
pub(crate) struct WalPrefix {
    generation: u64,
    log_id: String,
    earlier: Vec<crate::pb::LogEnd>,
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
        log_id,
        earlier,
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
                num_vectors: health.rows.vectors,
                document_slots: health.rows.documents,
                live_docs: health.rows.live,
                deleted_docs: health.rows.deleted,
                scoring_fingerprint: health.scoring_fingerprint,
                slot_offset,
                log_id,
                earlier,
            }))
            .await;
    });
    ReceiverStream::new(rx)
}

impl NodeServiceImpl {
    /// Make the newest log generation on disk the one the next open
    /// serves, before a split reads the log there. A cutover pending its
    /// closing flush has a newer generation on disk that a restart rolls
    /// back, so its closing flush runs now (an idle shard has no writer to
    /// run it), and a stranded marker is refused as a WAL read refuses it.
    /// Returns the directory of the generation the log is in, read under
    /// the same lock: the split reads that one, not the newest on disk, so
    /// a compaction that cuts over after this step is not followed. A later
    /// compaction makes a new generation number, and the split's cursor on
    /// this one is then refused, never answered from another log.
    ///
    /// Built only with the node agent, whose split calls it, and in tests.
    #[cfg(any(feature = "net", test))]
    pub(crate) fn settle_log_for_copy(&self) -> Result<std::path::PathBuf, Status> {
        // A cutover that began before the caller's fence ends first.
        let pending = (self.write_beside_no_cutover().pending_compaction).is_some();
        if pending {
            self.flush_closing_cutover()?;
        }
        let guard = read_shard(&self.state);
        if guard.pending_compaction.is_some() {
            return Err(Status::failed_precondition(
                "a compaction cutover is still pending its closing flush on this shard",
            ));
        }
        self.check_no_stranded_marker(&guard)?;
        let wal = guard.wal.as_ref().ok_or_else(|| {
            Status::failed_precondition("this shard has no WAL; a split reads the log")
        })?;
        Ok(wal.dir().to_path_buf())
    }

    /// Read the WAL records after `req.after_clock` up to the flush marker
    /// in force, and the health of the rows they describe, under one read
    /// lock. A crash now would cut the log back to that marker, so a reader
    /// never gets a record that its shard can lose.
    pub(crate) fn read_wal_prefix(&self, req: &ReadWalRequest) -> Result<WalPrefix, Status> {
        let guard = read_shard(&self.state);
        let wal = guard.wal.as_ref().ok_or_else(|| {
            Status::failed_precondition("this shard has no WAL; live catch-up is unavailable")
        })?;
        // The next open would roll a pending cutover back and remove the
        // generation these records live in, or roll a stranded marker's
        // cutover back and cut off the records past its manifest.
        if guard.pending_compaction.is_some() || guard.cutover_under_way {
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
            log_id: wal.log_id().to_string(),
            earlier: super::earlier_logs(wal),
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

    /// The `ReadWal` call: stream the durable prefix after the caller's clock,
    /// then a completion frame with the health of its rows.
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
        let brings = self.brought_by(&request, Brings::Other);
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
        let mut guard = self.write_unfenced(brings)?;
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
        let applied = crate::pb::ApplyWalBindingResponse {
            already_bound,
            analysis_sha,
            vector_binding,
            index_contract,
        };
        self.confirmed(brings, Response::new(applied))
    }
}
