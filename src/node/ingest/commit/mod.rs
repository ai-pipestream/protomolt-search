//! Locked per-document row, posting, and vector commit orchestration.

mod analysis;
mod columns;
mod store;
mod vector;

use self::columns::ValidatedColumns;
use self::vector::PreparedVector;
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

/// A checked document with its place in the shard.
struct Row {
    doc: AddDocumentsRequest,
    analyzed: AnalyzedDoc,
    vector: Option<PreparedVector>,
    routing_key: Option<Vec<u8>>,
    doc_id: u32,
    global_id: u64,
}

impl Row {
    fn document_record(&self) -> wal_record::Op {
        wal_record::Op::AddDocuments(LoggedAddDocuments {
            first_id: self.global_id,
            documents: vec![self.doc.clone()],
            stable_routing_keys: self.routing_key.clone().into_iter().collect(),
            source_references: Vec::new(),
        })
    }

    /// The row in the log, and then in the shard. What the shard does not take is not in
    /// the log after an error either.
    fn log_and_apply(mut self, guard: &mut ShardState) -> Result<(), Status> {
        let documents = guard.bm25.as_ref().expect("builder just ensured");
        let columns = ValidatedColumns::validate(documents, &self.doc)?;
        let vector = self.vector.iter();
        let vector = vector.map(|it| it.record(self.global_id, self.routing_key.as_ref()));
        let records = std::iter::once_with(|| self.document_record()).chain(vector);
        let staged = stage(&mut guard.wal, records)?;

        let end = match &self.vector {
            Some(vector) => match vector.keep_exact(guard) {
                Ok(end) => Some(end),
                Err(status) => {
                    settle(&mut guard.wal, staged, false);
                    return Err(status);
                }
            },
            None => None,
        };
        let shard = guard.bm25.as_mut().expect("builder just ensured");
        let analyzed = std::mem::take(&mut self.analyzed);
        let applied = store::apply_bm25_row(shard, self.doc_id, &self.doc, analyzed, &columns);
        let has_landed = shard.next_doc_id() > self.doc_id;
        let mut stored = applied;
        if has_landed {
            self.note_scattered_parent(shard);
            stored = stored.and(self.keep_routing_key(shard));
        }
        if let (Ok(()), Some(vector)) = (&stored, self.vector.take()) {
            let dim = vector.dim();
            stored = vector.commit(guard);
            if stored.is_ok() {
                return settle_vectors(guard, staged, dim);
            }
        }
        if let (Err(_), Some(end)) = (&stored, end) {
            let exact = guard.exact_vectors.as_mut();
            exact.expect("it took the vector").go_back(end);
            settle(&mut guard.wal, staged, false);
            if has_landed {
                // The document is there without its vector, so the log says that.
                let alone = [self.document_record()];
                let alone = stage(&mut guard.wal, alone)
                    .map_err(|refusal| lacks_the_document(guard, &refusal))?;
                settle(&mut guard.wal, alone, true);
            }
            return stored;
        }
        settle(&mut guard.wal, staged, has_landed);
        stored
    }

    fn keep_routing_key(&self, shard: &mut Bm25Shard) -> Result<(), Status> {
        let Some(key) = &self.routing_key else {
            return Ok(());
        };
        (shard.set_routing_key(self.doc_id, key)).map_err(Status::internal)
    }

    fn note_scattered_parent(&self, shard: &mut Bm25Shard) {
        if let Bm25Shard::Segmented(shard) = shard {
            let keyed = self.routing_key.is_some();
            if !crate::colocation::row_proves_parent_colocated(&self.doc, keyed) {
                shard.note_scattered_parent();
            }
        }
    }
}

/// Neither the vector nor a record of the document could be stored. The log lacks a row of
/// the shard then, so it takes nothing that would follow it.
fn lacks_the_document(guard: &ShardState, refusal: &Status) -> Status {
    if let Some(wal) = guard.wal.as_ref() {
        wal.lacks_a_row(refusal.message());
    }
    Status::internal(format!(
        "the document is in the shard without its vector, and not in the log, so it is gone \
         after a restart: {}",
        refusal.message()
    ))
}

impl NodeServiceImpl {
    /// Apply a materialized document against a caller-held [`ShardState`]:
    /// id assignment, its records in the log, BM25 store insert and mapped
    /// vector commit in lockstep.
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

        let had = (guard.index.is_some(), guard.exact_vectors.is_some());
        let vector = self.prepare_mapped_vector(guard, req.vector, vector_tip)?;
        self.ensure_bm25_builder(guard)?;
        let documents = guard.bm25.as_ref().expect("builder just ensured");
        let doc_id = vector_tip.max(documents.next_doc_id());
        self.config.check_slot_room(u64::from(doc_id), 1)?;
        self.validate_and_record_analysis(guard, &req.doc, &req.analyzed)?;

        let row = Row {
            doc: req.doc,
            analyzed: req.analyzed,
            vector,
            routing_key: req.stable_routing_key,
            doc_id,
            global_id: self.config.slot_offset + u64::from(doc_id),
        };
        if *req.added == 0 {
            *req.first_id = row.global_id;
        }
        let stored = row.log_and_apply(guard);
        if stored.is_err() && guard.index.as_ref().is_some_and(VectorIndex::is_empty) {
            guard.drop_stores_beyond(had);
        }
        stored?;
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
