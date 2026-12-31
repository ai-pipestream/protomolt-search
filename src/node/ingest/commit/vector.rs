//! Mapped-vector validation, provider commit, and WAL append.

use crate::multi_res::RetainedVector;
use crate::node::storage::vector_state::settle_log_or_degrade;
use crate::node::vectors::check_sealed_rows_have_vectors;
use crate::node::*;

/// Validated vector payload and multi-resolution projections ready for commit.
pub(super) struct PreparedVector {
    values: Vec<f32>,
    dim: usize,
    multi_rows: Vec<(u32, RetainedVector)>,
    multi_log: Vec<Vec<u8>>,
}

/// Vector record payload ready for WAL append after provider state is locked.
pub(super) struct LoggedVector {
    values: Vec<f32>,
    dim: usize,
    multi_log: Vec<Vec<u8>>,
}

struct ProjectedVector {
    values: Vec<f32>,
    dim: usize,
    multi_rows: Vec<(u32, RetainedVector)>,
}

impl NodeServiceImpl {
    /// Validate a mapped document's vector coordinates, Matryoshka projection,
    /// provider dimension, and exact-vector sidecar shape before any row mutates.
    pub(super) fn prepare_mapped_vector(
        &self,
        guard: &mut ShardState,
        vector: Option<Vec<f32>>,
        vector_tip: u32,
    ) -> Result<Option<PreparedVector>, Status> {
        let Some(raw) = vector else {
            return Ok(None);
        };
        let projected = self.project_mapped_vector(raw, vector_tip)?;
        self.ensure_mapped_vector_stores(guard, projected.dim, vector_tip)?;
        let multi_log = self.encode_multi_res_rows(&projected.multi_rows)?;
        Ok(Some(PreparedVector {
            values: projected.values,
            dim: projected.dim,
            multi_rows: projected.multi_rows,
            multi_log,
        }))
    }

    fn project_mapped_vector(
        &self,
        raw: Vec<f32>,
        vector_tip: u32,
    ) -> Result<ProjectedVector, Status> {
        let raw_dim = raw.len();
        if let Some((_, ci, value)) = first_invalid_coordinate(&raw, raw_dim) {
            return Err(Status::invalid_argument(format!(
                "mapped vector coordinate {ci} is {value}; vectors must be finite"
            )));
        }
        let matryoshka_enabled = !self.config.matryoshka_prefix_dims.is_empty()
            || self.config.matryoshka_active_dim.is_some();
        if !matryoshka_enabled {
            return Ok(ProjectedVector {
                values: raw,
                dim: raw_dim,
                multi_rows: Vec::new(),
            });
        }
        let active_target = self
            .config
            .matryoshka_active_dim
            .filter(|&ad| (ad as usize) <= raw_dim);
        let (values, dim, rows) = crate::turbo_bridge::MultiResVectorOutput::project_batch(
            &raw,
            raw_dim,
            &self.config.matryoshka_prefix_dims,
            active_target,
            vector_tip as usize,
        )?;
        let multi_rows = rows
            .into_iter()
            .map(|(slot, output)| (slot, RetainedVector { output }))
            .collect();
        Ok(ProjectedVector {
            values,
            dim,
            multi_rows,
        })
    }

    fn ensure_mapped_vector_stores(
        &self,
        guard: &mut ShardState,
        dim: usize,
        vector_tip: u32,
    ) -> Result<(), Status> {
        if let Some(known) = guard.index.as_ref().and_then(|i| i.dim_opt()) {
            if known != dim {
                return Err(Status::invalid_argument(format!(
                    "mapped vector has {dim} floats but the shard's index is dim {known}"
                )));
            }
        }
        if guard.index.is_none() {
            let created = self.fresh_index(guard.bm25.as_ref(), dim)?;
            guard.index = Some(created);
        }
        if guard.exact_vectors.is_none() {
            if vector_tip != 0 {
                return Err(Status::failed_precondition(format!(
                    "the shard has {vector_tip} provider vectors but no exact-vector \
                     sidecar; rebuild or backfill the generation before mapped ingest"
                )));
            }
            let store = self.fresh_exact_store(dim)?;
            guard.exact_vectors = Some(store);
        }
        let exact = guard.exact_vectors.as_ref().expect("ensured above");
        if exact.len() != vector_tip as usize || exact.dim() != Some(dim) {
            return Err(Status::failed_precondition(format!(
                "exact-vector sidecar shape {:?}x{} does not match provider shape \
                 {dim}x{vector_tip}",
                exact.dim(),
                exact.len()
            )));
        }
        Ok(())
    }

    fn encode_multi_res_rows(
        &self,
        multi_rows: &[(u32, RetainedVector)],
    ) -> Result<Vec<Vec<u8>>, Status> {
        for (_, row) in multi_rows {
            crate::multi_res_wal::require_tiers(
                row,
                &self.config.matryoshka_prefix_dims,
                self.config.matryoshka_active_dim,
            )
            .map_err(Status::invalid_argument)?;
        }
        multi_rows
            .iter()
            .map(|(_, row)| crate::multi_res::encode(row))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                Status::invalid_argument(format!("retain multi-resolution vectors: {error}"))
            })
    }
}

/// Refuse a vector that has no place beside its document, before anything
/// changes: both go into the next row, so the shard may hold no document
/// without a vector before them, sealed or not.
pub(super) fn check_legs_are_level(guard: &ShardState, vector_tip: u32) -> Result<(), Status> {
    check_sealed_rows_have_vectors(guard)?;
    let documents = guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
    if documents > vector_tip {
        return Err(Status::failed_precondition(format!(
            "the shard's document leg is ahead of its vector leg ({documents} documents, \
             {vector_tip} vectors); mapped ingest appends both legs in lockstep — \
             rebuild the shard or backfill vectors with AddVectors first"
        )));
    }
    Ok(())
}

/// Commit a prepared mapped vector to the provider and sidecar stores, and
/// have the log say how it is stored before a record of it is logged.
pub(super) fn apply_and_lock_mapped_vector(
    guard: &mut ShardState,
    prepared: Option<PreparedVector>,
) -> Result<Option<LoggedVector>, Status> {
    let Some(prepared) = prepared else {
        return Ok(None);
    };
    let dim = prepared.dim;
    let index = guard.index.as_mut().expect("ensured during validation");
    index.add(&prepared.values, dim).map_err(|e| {
        Status::internal(format!(
            "vector apply failed after validation: {e}; the shard's legs may have \
             diverged — the next mapped document will refuse if so"
        ))
    })?;
    guard
        .exact_vectors
        .as_mut()
        .expect("validated alongside provider index")
        .append(&prepared.values, dim)
        .map_err(|e| {
            Status::internal(format!(
                "exact-vector append failed after provider commit: {e}; refuse further \
                 ingest and rebuild this generation"
            ))
        })?;
    for (slot, out) in prepared.multi_rows {
        guard.multi_res_vectors.insert(slot, out);
    }
    let committed_config = guard
        .index
        .as_ref()
        .expect("provider index remains present")
        .backend_config()
        .map_err(|e| {
            Status::internal(format!(
                "read vector backend config after mapped ingest: {e}"
            ))
        })?;
    settle_log_or_degrade(&mut guard.wal, dim, &committed_config);
    Ok(Some(LoggedVector {
        values: prepared.values,
        dim,
        multi_log: prepared.multi_log,
    }))
}

/// Append `LoggedAddDocuments` and, when present, `LoggedAddVectors` in clock
/// order after both in-memory legs and the WAL manifest have settled.
pub(super) fn append_committed_wal_ops(
    wal_slot: &mut Option<WalWriter>,
    global_id: u64,
    doc: AddDocumentsRequest,
    stable_routing_key: Option<Vec<u8>>,
    logged_vector: Option<LoggedVector>,
) {
    wal_append_or_degrade(
        wal_slot,
        wal_record::Op::AddDocuments(LoggedAddDocuments {
            first_id: global_id,
            documents: vec![doc],
            stable_routing_keys: stable_routing_key.clone().into_iter().collect(),
            source_references: Vec::new(),
        }),
    );
    if let Some(vec_op) = logged_vector {
        wal_append_or_degrade(
            wal_slot,
            wal_record::Op::AddVectors(LoggedAddVectors {
                first_id: global_id,
                batch: Some(AddVectorsRequest {
                    materialized_rows: vec_op.multi_log,
                    vectors: vec_op.values,
                    dim: vec_op.dim as u32,
                    source_spans: Vec::new(),
                    embedding_model: String::new(),
                    first_row: None,
                }),
                stable_routing_keys: stable_routing_key.into_iter().collect(),
            }),
        );
    }
}
