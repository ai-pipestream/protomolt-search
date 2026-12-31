//! Locked per-document row, posting, and vector commit orchestration.

mod analysis;
mod columns;
mod store;
mod vector;

use self::columns::ValidatedColumns;
use crate::node::*;
use crate::postings::AnalyzedDoc;

/// One materialized document ready for a locked commit.
pub(crate) struct MaterializedDocument {
    pub(crate) doc: AddDocumentsRequest,
    pub(crate) analyzed: AnalyzedDoc,
    pub(crate) vector: Option<Vec<f32>>,
    pub(crate) stable_routing_key: Option<Vec<u8>>,
}

/// Inputs and output counters for one locked single-document commit.
struct DocumentCommit<'a> {
    doc: AddDocumentsRequest,
    analyzed: AnalyzedDoc,
    vector: Option<Vec<f32>>,
    stable_routing_key: Option<Vec<u8>>,
    added: &'a mut u64,
    first_id: &'a mut u64,
}

impl<'a> DocumentCommit<'a> {
    fn new(document: MaterializedDocument, added: &'a mut u64, first_id: &'a mut u64) -> Self {
        let MaterializedDocument {
            doc,
            analyzed,
            vector,
            stable_routing_key,
        } = document;
        Self {
            doc,
            analyzed,
            vector,
            stable_routing_key,
            added,
            first_id,
        }
    }
}

impl NodeServiceImpl {
    /// Apply a materialized document against a caller-held [`ShardState`]:
    /// id assignment, BM25 store insert, mapped vector commit, WAL manifest
    /// lock, and WAL record appends in lockstep.
    pub(crate) fn apply_document_locked(
        &self,
        guard: &mut ShardState,
        document: MaterializedDocument,
        added: &mut u64,
        first_id: &mut u64,
    ) -> Result<(), Status> {
        let req = DocumentCommit::new(document, added, first_id);
        let outcome = self.commit_document(guard, req);
        guard.note_waiting_rows();
        guard.count_unsealed(&self.config.write_memory);
        outcome
    }

    fn commit_document(
        &self,
        guard: &mut ShardState,
        req: DocumentCommit<'_>,
    ) -> Result<(), Status> {
        self.check_takes_writes(guard)?;
        validate_source_and_identity(&req.doc)?;
        let vector_tip = guard.index.as_ref().map_or(0, |i| i.len() as u32);
        if req.vector.is_some() {
            vector::check_legs_are_level(guard, vector_tip)?;
        }
        // Invalidate before any fallible mutation, including builder/provider
        // creation; a refused append must not leave old files marked current.
        guard.advance_stats_epoch_keeping_rows();

        let prepared_vector = self.prepare_mapped_vector(guard, req.vector, vector_tip)?;
        self.ensure_bm25_builder(guard)?;
        let documents = guard.bm25.as_ref().expect("builder just ensured");
        let doc_id = vector_tip.max(documents.next_doc_id());
        self.config.check_slot_room(u64::from(doc_id), 1)?;
        self.validate_and_record_analysis(guard, &req.doc, &req.analyzed)?;

        let global_id = self.config.slot_offset + u64::from(doc_id);
        {
            let shard = guard.bm25.as_ref().expect("builder just ensured");
            let columns = ValidatedColumns::validate(shard, &req.doc)?;
            if *req.added == 0 {
                *req.first_id = global_id;
            }
            let shard = guard.bm25.as_mut().expect("builder just ensured");
            store::apply_bm25_row(shard, doc_id, &req.doc, req.analyzed, &columns)?;
            if let Some(key) = &req.stable_routing_key {
                (shard.set_routing_key(doc_id, key)).map_err(Status::internal)?;
            }
            let keyed = req.stable_routing_key.is_some();
            if let Bm25Shard::Segmented(shard) = shard {
                if !crate::colocation::row_proves_parent_colocated(&req.doc, keyed) {
                    shard.note_scattered_parent();
                }
            }
        }

        let logged_vector = vector::apply_and_lock_mapped_vector(guard, prepared_vector)?;
        vector::append_committed_wal_ops(
            &mut guard.wal,
            global_id,
            req.doc,
            req.stable_routing_key,
            logged_vector,
        );
        *req.added += 1;
        Ok(())
    }

    /// Ensure `guard.bm25` holds an active builder, adopting any pre-existing
    /// plain vector index as the segmented provider's tail on a persisted shard.
    pub(in crate::node) fn ensure_bm25_builder(
        &self,
        guard: &mut ShardState,
    ) -> Result<(), Status> {
        if guard.bm25.is_some() {
            return Ok(());
        }
        let builder = self.new_builder()?;
        guard.bm25 = Some(builder);
        let snapshot = match guard.bm25.as_ref() {
            Some(Bm25Shard::Segmented(g)) => Some(g.snapshot().clone()),
            _ => None,
        };
        if let Some(set) = snapshot {
            if guard
                .index
                .as_ref()
                .is_some_and(|index| index.as_segmented().is_none())
            {
                let plain = guard.index.take().expect("checked above");
                let provider = SegmentedProvider::adopt(set, plain)
                    .map_err(|e| Status::failed_precondition(format!("{e}")))?;
                guard.index = Some(VectorIndex::from_provider(provider));
            }
        }
        Ok(())
    }
}

fn validate_source_and_identity(doc: &AddDocumentsRequest) -> Result<(), Status> {
    match &doc.original_source {
        Some(source) if source.descriptor_set.is_empty() || source.message_type.is_empty() => {
            return Err(Status::invalid_argument(
                "original source requires descriptor bytes and message type",
            ));
        }
        None if doc.source_chunk_ordinal.is_some() => {
            return Err(Status::invalid_argument(
                "source chunk ordinal requires an original source",
            ));
        }
        _ => {}
    }
    if let Some(identity) = &doc.identity {
        if doc.original_source.is_none() {
            return Err(Status::invalid_argument(
                "document identity requires an original source",
            ));
        }
        crate::source_archive::validate_identity(identity, doc.source_chunk_ordinal)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
    }
    Ok(())
}
