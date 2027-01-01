//! Vector backend configuration, Matryoshka tier rescoring, and batch entry.

mod batch;
mod keys;
mod request;
mod spans;
mod splade;

pub(in crate::node) use self::batch::check_sealed_rows_have_vectors;

#[cfg(test)]
use crate::compaction::segment_staging_hook::{self, Point};
use crate::node::*;

impl NodeServiceImpl {
    /// Returns the retained [`crate::turbo_bridge::MultiResVectorOutput`] for `local_slot`.
    pub fn multi_res_row(
        &self,
        local_slot: u32,
    ) -> Option<crate::turbo_bridge::MultiResVectorOutput> {
        read_shard(&self.state)
            .multi_res_vectors
            .get(local_slot)
            .cloned()
    }

    /// `NodeService.RescoreMatryoshka`: [`Self::rescore_matryoshka_tier`]
    /// off the async runtime, the one computation behind a local and a
    /// remote shard's scores.
    pub(in crate::node) async fn handle_rescore_matryoshka(
        &self,
        request: Request<crate::pb::RescoreMatryoshkaRequest>,
    ) -> Result<Response<crate::pb::RescoreMatryoshkaResponse>, Status> {
        crate::metrics::timed(Route::RescoreMatryoshka, request, |request| async move {
            let service = self.clone();
            let req = request.into_inner();
            let scored = tokio::task::spawn_blocking(move || {
                service.rescore_matryoshka_tier(
                    crate::node::MatryoshkaRead {
                        field: &req.vector_field,
                        model: &req.embedding_model,
                        tier_dim: req.tier_dim,
                    },
                    &req.query,
                    &req.doc_ids,
                )
            })
            .await
            .map_err(|e| Status::internal(format!("Matryoshka rescore task failed: {e}")))??;
            let scores = scored
                .into_iter()
                .map(|(doc_id, score)| crate::pb::MatryoshkaScore { doc_id, score })
                .collect();
            Ok(Response::new(crate::pb::RescoreMatryoshkaResponse {
                scores,
            }))
        })
        .await
    }

    /// Rescores `candidate_global_ids` on this shard against retained Matryoshka
    /// `tier_dim` (prefix or full) vectors using normalized dot-product similarity.
    /// The read names the vector field and the query vector's embedding model,
    /// both checked as any vector read is, before a row is scored.
    pub fn rescore_matryoshka_tier(
        &self,
        read: crate::node::MatryoshkaRead<'_>,
        query_full_or_tier: &[f32],
        candidate_global_ids: &[u64],
    ) -> Result<Vec<(u64, f32)>, Status> {
        let tier_dim = read.tier_dim;
        if tier_dim == 0 || query_full_or_tier.len() < tier_dim as usize {
            return Err(Status::invalid_argument(format!(
                "query vector len {} is shorter than matryoshka tier_dim {tier_dim}",
                query_full_or_tier.len()
            )));
        }
        let q_multi = crate::turbo_bridge::MultiResVectorOutput::from_full_and_sentences(
            query_full_or_tier,
            &[tier_dim],
            None,
            Vec::new(),
        );
        let q_slice = q_multi.tier(tier_dim).ok_or_else(|| {
            Status::invalid_argument(format!("cannot slice query vector to tier_dim {tier_dim}"))
        })?;
        let guard = read_shard(&self.state);
        guard.vector_binding(read.field, read.model)?;
        let rows = &guard.multi_res_vectors;
        let offset = self.config.slot_offset;
        let mut out = Vec::with_capacity(candidate_global_ids.len());
        for &gid in candidate_global_ids {
            if gid < offset {
                continue;
            }
            let Ok(local) = u32::try_from(gid - offset) else {
                continue;
            };
            if guard.live_docs.is_deleted(local as usize) {
                continue;
            }
            if local as usize >= guard.index.as_ref().map_or(0, VectorIndex::len)
                || guard
                    .exact_vectors
                    .as_ref()
                    .is_some_and(|exact| !exact.contains_row(local as usize))
            {
                continue;
            }
            let doc_tier = rows
                .get(local)
                .and_then(|r| r.tier(tier_dim))
                .ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "retained vector tier {tier_dim} is unavailable for row {local}"
                    ))
                })?;
            {
                let dot: f32 = q_slice
                    .iter()
                    .zip(doc_tier.iter())
                    .map(|(a, b)| a * b)
                    .sum();
                out.push((gid, dot));
            }
        }
        out.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        Ok(out)
    }

    /// Apply one backend-owned configuration to an empty shard. This waits for
    /// a flush that is writing, so call it off the async runtime.
    pub(in crate::node) fn apply_backend_config(
        &self,
        req: ConfigureVectorBackendRequest,
    ) -> Result<bool, Status> {
        let dim = req.dim as usize;
        if dim == 0 {
            return Err(Status::invalid_argument(
                "vector dimension must be positive",
            ));
        }
        let config = internal_backend_config(
            req.config
                .ok_or_else(|| Status::invalid_argument("vector backend config is required"))?,
        )?;
        self.config
            .check_vector_backend(&config.backend_kind, "the requested setup")
            .map_err(Status::failed_precondition)?;
        // The rows that a flush took out of the tail are in no segment until
        // it ends. An index that starts in between would never count them.
        let _no_flush = self.seal_lock.lock().expect("seal lock poisoned");
        #[cfg(test)]
        if let Some(path) = self.config.index_path.as_ref() {
            segment_staging_hook::run_in_call(Point::Calibrating, self, path)?;
        }
        let mut guard = write_shard(&self.state);
        self.check_fence_for(Brings::Other)?;
        self.check_takes_writes(&guard)?;
        self.check_bound_store_width(&guard, dim)?;
        if let Some(index) = guard.index.as_ref() {
            check_same_config(index, dim, &config)?;
            return self.confirmed(Brings::Other, true);
        }
        if self.compacting.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Status::failed_precondition(
                "a compaction is rewriting this shard and would lose a calibration that comes \
                 now; send it again when the compaction has ended",
            ));
        }
        let built = VectorIndex::from_backend_config(dim, &config)
            .map_err(|e| Status::invalid_argument(format!("invalid backend config: {e}")))?;
        let adopted = Self::adopt_layout(guard.bm25.as_ref(), built)?;
        let exact = match guard.exact_vectors {
            Some(_) => None,
            None => Some(self.exact_store_beside(Some(&adopted), dim)?),
        };
        self.keep_calibration(&mut guard, &adopted, dim)?;
        guard.advance_stats_epoch();
        if exact.is_some() {
            guard.exact_vectors = exact;
        }
        guard.index = Some(adopted);
        self.confirmed(Brings::Other, false)
    }

    /// [`Self::apply_streamed_batch`] for a batch that goes behind the last vector,
    /// whatever is there.
    #[cfg(test)]
    pub(in crate::node) fn apply_batch(
        &self,
        batch: AddVectorsRequest,
        stable_routing_key: Option<Vec<u8>>,
    ) -> Result<(u64, u64), Status> {
        self.apply_streamed_batch(batch, stable_routing_key, false)
    }

    /// Apply one ingested batch under the write lock. The one that `begins` the
    /// vectors of a stream has to name the row it belongs to. Returns
    /// `(added, global id of the batch's first vector)`.
    pub(crate) fn apply_streamed_batch(
        &self,
        mut batch: AddVectorsRequest,
        stable_routing_key: Option<Vec<u8>>,
        begins: bool,
    ) -> Result<(u64, u64), Status> {
        let named = batch.first_row.take();
        let mut guard = self.write_in_stream()?;
        self.check_unmapped_vectors(&guard, &batch)?;
        if begins {
            check_sealed_rows_have_vectors(&guard)?;
            self.close_rows_before(&mut guard, named.as_ref(), &batch)?;
            self.check_vectors_join(&guard, named.as_ref())?;
        } else if named.is_some() {
            return Err(Status::invalid_argument(
                "first_row goes with the first vectors of a stream",
            ));
        }
        if !matches!(self.stream_brings, Brings::Replay(_)) {
            keys::check_batch_key(&guard, stable_routing_key.as_deref())?;
        }
        self.apply_batch_locked(&mut guard, batch, stable_routing_key)
    }
}

/// A shard that has a vector index takes only the configuration it has, and
/// only while the index is empty.
fn check_same_config(
    index: &VectorIndex,
    dim: usize,
    config: &VectorBackendConfig,
) -> Result<(), Status> {
    if !index.is_empty() {
        return Err(Status::failed_precondition(format!(
            "shard holds {} vectors; vector backend configuration is locked for the generation",
            index.len()
        )));
    }
    let existing = index
        .backend_config()
        .map_err(|e| Status::internal(format!("read vector backend config: {e}")))?;
    if index.dim_opt() == Some(dim) && existing == *config {
        return Ok(());
    }
    Err(Status::already_exists(
        "a different vector backend configuration is already locked on this shard",
    ))
}

/// What a Matryoshka rescore reads: the vector field, the embedding model
/// the query vector came from, and the tier (prefix) dimension to score in.
#[derive(Clone, Copy, Debug)]
pub struct MatryoshkaRead<'a> {
    pub field: &'a str,
    pub model: &'a str,
    pub tier_dim: u32,
}
