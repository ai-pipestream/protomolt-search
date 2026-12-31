//! Dense vector batch apply: validation, provider commit, and WAL logging.

use crate::multi_res::RetainedVector;
use crate::node::*;

/// The dimensions one batch was validated against.
#[derive(Clone, Copy)]
struct BatchShape {
    raw_dim: usize,
    known_dim: Option<usize>,
    /// The provider slot the batch's first vector lands at.
    start_slot: usize,
}

/// One validated batch in the shape the provider stores.
struct PreparedBatch {
    vectors: Vec<f32>,
    dim: usize,
    multi_rows: Vec<(u32, RetainedVector)>,
}

/// Store the batch in the shard, all of it or nothing. The exact store goes first, since it
/// can go back and the provider can't.
fn commit_vectors(guard: &mut ShardState, prepared: PreparedBatch) -> Result<(), Status> {
    let PreparedBatch {
        vectors,
        dim,
        multi_rows,
    } = prepared;
    let exact = guard.exact_vectors.as_mut().expect("validated above");
    let end = exact.end();
    exact
        .append(&vectors, dim)
        .map_err(|error| refuse_unstored("keep the exact vectors", &error))?;
    let index = guard.index.as_mut();
    let added = index
        .expect("constructed or present above")
        .add(&vectors, dim);
    if let Err(error) = added {
        let exact = guard.exact_vectors.as_mut();
        exact.expect("validated above").go_back(end);
        return Err(Status::invalid_argument(error.to_string()));
    }
    for (slot, row) in multi_rows {
        guard.multi_res_vectors.insert(slot, row);
    }
    Ok(())
}

/// One record PER VECTOR: contiguous ids hash to different buckets, and a
/// bucket file must never hold vectors that belong to another bucket.
fn vector_records<'a>(
    prepared: &'a PreparedBatch,
    first_id: u64,
    logged_multi_rows: &'a [Vec<u8>],
    spans: &'a [crate::pb::OffsetSpan],
    stable_routing_key: Option<&'a Vec<u8>>,
) -> impl Iterator<Item = wal_record::Op> + 'a {
    let dim = prepared.dim;
    let vectors = prepared.vectors.chunks_exact(dim).enumerate();
    vectors.map(move |(i, vector)| {
        wal_record::Op::AddVectors(LoggedAddVectors {
            first_id: first_id + i as u64,
            batch: Some(AddVectorsRequest {
                materialized_rows: logged_multi_rows.get(i).cloned().into_iter().collect(),
                vectors: vector.to_vec(),
                dim: dim as u32,
                source_spans: spans.get(i).cloned().into_iter().collect(),
                embedding_model: String::new(),
                first_row: None,
            }),
            stable_routing_keys: stable_routing_key.cloned().into_iter().collect(),
        })
    })
}

/// Refuse vectors for a shard that sealed documents without theirs, or whose
/// flush has taken them to seal. The index counts every catalog row, those
/// included, so a vector that comes after such a seal has no segment to join,
/// calibrated shard or not. The vector of a mapped row neither: a replica
/// could not follow it.
pub(in crate::node) fn check_sealed_rows_have_vectors(guard: &ShardState) -> Result<(), Status> {
    let Some(Bm25Shard::Segmented(shard)) = guard.bm25.as_ref() else {
        return Ok(());
    };
    let frozen = shard.frozen().map_or(0, |(_, rows, _)| u64::from(rows));
    let provider = guard.index.as_ref().and_then(VectorIndex::as_segmented);
    let with_vectors = provider
        .and_then(SegmentedProvider::frozen)
        .map_or(0, |(_, held, _)| held as u64);
    let sealed_without_vectors =
        shard.snapshot().rows_without_vectors() + frozen.saturating_sub(with_vectors);
    if sealed_without_vectors > 0 {
        return Err(Status::failed_precondition(format!(
            "{sealed_without_vectors} rows are sealed in segments without vectors, so this \
             shard takes no vector any more, neither from AddVectors nor from IngestMapped; \
             a vector seals with its document. On a new shard, send AddVectors for each \
             AddDocuments batch before the next Flush, or both at once with IngestMapped"
        )));
    }
    Ok(())
}

/// Refuse an append whose exact-vector sidecar does not line up with the
/// provider.
fn check_exact_shape(guard: &ShardState, dim: usize, index_len: usize) -> Result<(), Status> {
    let exact = guard.exact_vectors.as_ref().expect("ensured above");
    if exact.len() != index_len || exact.dim() != Some(dim) {
        return Err(Status::failed_precondition(format!(
            "exact-vector sidecar shape {:?}x{} does not match provider shape {dim}x{index_len}",
            exact.dim(),
            exact.len()
        )));
    }
    Ok(())
}

impl NodeServiceImpl {
    fn matryoshka_enabled(&self) -> bool {
        !self.config.matryoshka_prefix_dims.is_empty()
            || self.config.matryoshka_active_dim.is_some()
    }

    /// The width of the vectors in `batch`, which this shard can take.
    pub(in crate::node) fn width_of(
        &self,
        guard: &ShardState,
        batch: &AddVectorsRequest,
    ) -> Result<usize, Status> {
        Ok(self.batch_shape(guard, batch, false)?.raw_dim)
    }

    fn batch_shape(
        &self,
        guard: &ShardState,
        batch: &AddVectorsRequest,
        has_stable_key: bool,
    ) -> Result<BatchShape, Status> {
        let matryoshka_enabled = self.matryoshka_enabled();
        let known_dim = guard.index.as_ref().and_then(|i| i.dim_opt());
        let raw_dim = if batch.dim != 0 {
            let d = batch.dim as usize;
            if !matryoshka_enabled {
                if let Some(known) = known_dim {
                    if known != d {
                        return Err(Status::invalid_argument(format!(
                            "batch dim {d} does not match shard dim {known}"
                        )));
                    }
                }
            }
            d
        } else {
            known_dim.ok_or_else(|| {
                Status::failed_precondition(
                    "shard has no index or calibration yet; set calibration first or pass dim",
                )
            })?
        };
        if !batch.vectors.len().is_multiple_of(raw_dim) {
            return Err(Status::invalid_argument(format!(
                "batch of {} floats is not a multiple of dim {raw_dim}",
                batch.vectors.len()
            )));
        }
        if has_stable_key && batch.vectors.len() / raw_dim != 1 {
            return Err(Status::invalid_argument(
                "each request in a replication stable-keys stream may carry exactly one vector",
            ));
        }
        if let Some((vi, ci, v)) = first_invalid_coordinate(&batch.vectors, raw_dim) {
            return Err(Status::invalid_argument(format!(
                "invalid input value at vector {vi}, coord {ci}: {v}"
            )));
        }
        check_sealed_rows_have_vectors(guard)?;
        let start_slot = guard.index.as_ref().map_or(0, VectorIndex::len);
        Ok(BatchShape {
            raw_dim,
            known_dim,
            start_slot,
        })
    }

    /// The vectors the provider stores and the rows retained beside them:
    /// client-materialized tiers, a Matryoshka projection, or the batch as sent.
    fn prepare_batch(
        &self,
        batch: AddVectorsRequest,
        materialized: Vec<RetainedVector>,
        shape: &BatchShape,
    ) -> Result<PreparedBatch, Status> {
        let BatchShape {
            raw_dim,
            known_dim,
            start_slot,
        } = *shape;
        let (vectors, dim, multi_rows) = if !materialized.is_empty() {
            if known_dim.is_some_and(|known| known != raw_dim)
                || self
                    .config
                    .matryoshka_active_dim
                    .is_some_and(|dim| dim as usize != raw_dim)
            {
                return Err(Status::invalid_argument(
                    "materialized active tier differs from shard dimension",
                ));
            }
            let rows = materialized
                .into_iter()
                .enumerate()
                .map(|(i, row)| {
                    u32::try_from(start_slot + i)
                        .map(|slot| (slot, row))
                        .map_err(|_| Status::resource_exhausted("retained vector slot exceeds u32"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            (batch.vectors, raw_dim, rows)
        } else if self.matryoshka_enabled() {
            let active_target = self
                .config
                .matryoshka_active_dim
                .filter(|&ad| (ad as usize) <= raw_dim);
            let (vecs, edim, rows) = crate::turbo_bridge::MultiResVectorOutput::project_batch(
                &batch.vectors,
                raw_dim,
                &self.config.matryoshka_prefix_dims,
                active_target,
                start_slot,
            )?;
            if let Some(known) = known_dim {
                if known != edim {
                    return Err(Status::invalid_argument(format!(
                        "projected matryoshka dim {edim} does not match shard dim {known}"
                    )));
                }
            }
            let retained = rows
                .into_iter()
                .map(|(slot, output)| (slot, crate::multi_res::RetainedVector { output }))
                .collect();
            (vecs, edim, retained)
        } else {
            (batch.vectors, raw_dim, Vec::new())
        };
        for (_, row) in &multi_rows {
            crate::multi_res_wal::require_tiers(
                row,
                &self.config.matryoshka_prefix_dims,
                self.config.matryoshka_active_dim,
            )
            .map_err(Status::invalid_argument)?;
        }
        Ok(PreparedBatch {
            vectors,
            dim,
            multi_rows,
        })
    }

    /// The batch's first global id, creating the provider and exact-vector
    /// store on a from-scratch shard.
    fn ensure_vector_stores(&self, guard: &mut ShardState, dim: usize) -> Result<u64, Status> {
        let (first_id, index_len) = {
            let index = match guard.index.as_mut() {
                Some(index) => index,
                None => {
                    // From-scratch: create the configured provider. Explicit
                    // provisioning is the multi-shard path; this remains the
                    // single-shard convenience path.
                    let created = self.fresh_index(guard.bm25.as_ref(), dim)?;
                    guard.index = Some(created);
                    guard.index.as_mut().expect("just constructed")
                }
            };
            (self.config.slot_offset + index.len() as u64, index.len())
        };
        if guard.exact_vectors.is_none() {
            if index_len != 0 {
                return Err(Status::failed_precondition(format!(
                    "the shard has {index_len} provider vectors but no exact-vector sidecar; \
                     rebuild or backfill the generation before appending"
                )));
            }
            let store = self.fresh_exact_store(dim)?;
            guard.exact_vectors = Some(store);
        }
        check_exact_shape(guard, dim, index_len)?;
        Ok(first_id)
    }

    /// Apply one batch to a caller-held [`ShardState`] (shared by live ingest under
    /// the write lock and compaction shadow tailing). Returns `(added, global id of the
    /// batch's first vector)`.
    pub(crate) fn apply_batch_locked(
        &self,
        guard: &mut ShardState,
        batch: AddVectorsRequest,
        stable_routing_key: Option<Vec<u8>>,
    ) -> Result<(u64, u64), Status> {
        let outcome = self.commit_batch(guard, batch, stable_routing_key);
        guard.note_waiting_rows();
        guard.count_unsealed(&self.config.write_memory);
        outcome
    }

    fn commit_batch(
        &self,
        guard: &mut ShardState,
        mut batch: AddVectorsRequest,
        stable_routing_key: Option<Vec<u8>>,
    ) -> Result<(u64, u64), Status> {
        self.check_takes_writes(guard)?;
        let spans = std::mem::take(&mut batch.source_spans);
        let materialized =
            crate::multi_res_wal::decode_batch(&batch).map_err(Status::invalid_argument)?;
        if batch.vectors.is_empty() {
            if stable_routing_key.is_some() {
                return Err(Status::invalid_argument(
                    "a keyed AddVectorsRequest must contain at least one vector",
                ));
            }
            if !spans.is_empty() {
                return Err(Status::invalid_argument(
                    "an AddVectorsRequest without vectors must not carry source spans",
                ));
            }
            return Ok((0, 0));
        }
        let shape = self.batch_shape(guard, &batch, stable_routing_key.is_some())?;
        let prepared = self.prepare_batch(batch, materialized, &shape)?;
        let logged_multi_rows = prepared
            .multi_rows
            .iter()
            .map(|(_, row)| crate::multi_res::encode(row))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                Status::invalid_argument(format!("retain multi-resolution vectors: {error}"))
            })?;
        let first_row = guard.index.as_ref().map_or(0, VectorIndex::len);
        let count = prepared.vectors.len() / prepared.dim;
        self.config
            .check_slot_room(first_row as u64, count as u64)?;
        super::spans::check_batch_spans(guard, &spans, first_row, count)?;
        check_log_takes_dimension(guard, prepared.dim)?;
        if stable_routing_key.is_some() {
            self.ensure_bm25_builder(guard)?;
        }
        // Invalidate before the first mutation, including failures after a
        // provider commit. Neither snapshot copy nor admitted physical reads
        // may keep using the pre-append generation claim.
        guard.advance_stats_epoch_keeping_rows();
        let had = (guard.index.is_some(), guard.exact_vectors.is_some());
        let stored = self.log_and_commit(
            guard,
            prepared,
            &logged_multi_rows,
            &spans,
            stable_routing_key.as_ref(),
        );
        let first_id = stored.inspect_err(|_| guard.drop_stores_beyond(had))?;
        super::spans::record_batch_spans(guard, &spans, first_row)?;
        super::keys::record_batch_key(guard, stable_routing_key.as_deref(), first_row)?;
        Ok((count as u64, first_id))
    }

    /// The batch in the log, and then in the shard; in neither after an error.
    fn log_and_commit(
        &self,
        guard: &mut ShardState,
        prepared: PreparedBatch,
        logged_multi_rows: &[Vec<u8>],
        spans: &[crate::pb::OffsetSpan],
        stable_routing_key: Option<&Vec<u8>>,
    ) -> Result<u64, Status> {
        let dim = prepared.dim;
        let first_id = self.ensure_vector_stores(guard, dim)?;
        let records = vector_records(
            &prepared,
            first_id,
            logged_multi_rows,
            spans,
            stable_routing_key,
        );
        let staged = stage(&mut guard.wal, records)?;
        if let Err(status) = commit_vectors(guard, prepared) {
            settle(&mut guard.wal, staged, false);
            return Err(status);
        }
        settle_vectors(guard, staged, dim)?;
        Ok(first_id)
    }
}
