//! Write frozen segment artifacts after checking their catalog generation.

use super::{SealPlan, TailSealer};
use crate::node::*;

/// FP32 rows a seal reads into heap at a time.
const EXACT_ROWS: usize = 4096;

impl TailSealer {
    pub(in crate::node) fn write_segment(
        &self,
        plan: &SealPlan,
    ) -> Result<Arc<crate::segments::OpenedSegmentSet>, Status> {
        plan.catalog
            .check_current_generation()
            .map_err(Status::failed_precondition)?;
        let _ = std::fs::remove_dir_all(&plan.stage);
        std::fs::create_dir_all(&plan.stage)
            .map_err(|e| Status::internal(format!("stage {}: {e}", plan.stage.display())))?;
        let io = |what: &str, e: std::io::Error| Status::internal(format!("seal {what}: {e}"));
        let bm25_path = plan.stage.join("documents.bm25");
        plan.documents
            .save(&bm25_path)
            .map_err(|e| io("documents", e))?;
        let live_path = plan.stage.join("live-docs.bin");
        plan.live
            .write(&live_path, plan.rows as u64)
            .map_err(|e| io("live docs", e))?;
        let (vector_path, exact_path) = match plan.image.as_deref() {
            Some(image) => {
                let vector_path = plan.stage.join("vector.index");
                image
                    .write(&vector_path)
                    .map_err(|e| Status::internal(format!("seal vectors: {e}")))?;
                let exact_path = plan.stage.join("vectors.f32");
                self.write_exact_rows(plan, &exact_path)?;
                (Some(vector_path), Some(exact_path))
            }
            None => (None, None),
        };
        let multi_res_path = if plan.retained.is_empty() {
            None
        } else {
            let path = plan.stage.join(crate::multi_res::FILE_NAME);
            plan.retained
                .write(&path, plan.rows as u64)
                .map_err(|error| io("retained vectors", error))?;
            Some(path)
        };
        let source = crate::segments::SegmentSource {
            multi_res_path: multi_res_path.as_deref(),
            segment_id: &plan.segment_id,
            generation: plan.generation,
            base_label: plan.base as u64,
            backend_kind: &plan.backend_kind,
            vector_path: vector_path.as_deref(),
            exact_vector_path: exact_path.as_deref(),
            bm25_path: &bm25_path,
            live_docs_path: &live_path,
            partition_column: None,
            parents_colocated: plan.parents_colocated,
        };
        plan.catalog
            .append_recording(source, plan.embedding.as_ref())
            .map_err(|e| Status::internal(format!("seal segment: {e}")))
    }

    /// Copy the sealed rows' FP32 vectors to `path` in pieces, reading each
    /// under the shard lock and writing it with the lock free.
    fn write_exact_rows(&self, plan: &SealPlan, path: &Path) -> Result<(), Status> {
        let io = |e: std::io::Error| Status::internal(format!("seal exact rows: {e}"));
        let end = plan.base + plan.rows;
        let mut out: Option<ExactVectorStore> = None;
        for from in (plan.base..end).step_by(EXACT_ROWS) {
            let (dim, values) = self.exact_rows(from, end.min(from + EXACT_ROWS), end)?;
            let store = match &mut out {
                Some(store) => store,
                None => out.insert(ExactVectorStore::spilling(path, Some(dim)).map_err(io)?),
            };
            store.append(&values, dim).map_err(io)?;
        }
        if let Some(store) = out {
            store.write(path).map_err(io)?;
        }
        Ok(())
    }

    /// Rows `from..to` of a seal that covers every row below `end`.
    fn exact_rows(&self, from: usize, to: usize, end: usize) -> Result<(usize, Vec<f32>), Status> {
        let guard = read_shard(&self.state);
        let exact = guard.exact_vectors.as_ref().ok_or_else(|| {
            Status::failed_precondition(
                "sealing a segment with vectors needs the exact-vector sidecar for \
                             its FP32 rows; the node has none",
            )
        })?;
        if exact.len() < end {
            return Err(Status::failed_precondition(format!(
                "the exact-vector sidecar has {} rows, fewer than the {end} the seal covers",
                exact.len(),
            )));
        }
        let dim = exact
            .dim()
            .ok_or_else(|| Status::failed_precondition("exact-vector sidecar has no dim"))?;
        let values = exact
            .row_values(from, to)
            .map_err(|e| Status::internal(format!("seal exact rows: {e}")))?;
        Ok((dim, values))
    }
}
