//! WAL tail replay and live-WAL watermark fsync for online compaction.

use std::collections::BTreeMap;

use tonic::Status;

use crate::node::{Bm25Shard, NodeServiceImpl, ShardState};
use crate::pb::wal::{wal_record, LoggedAddDocuments, LoggedAddVectors};
use crate::pb::AddDocumentsRequest;

use crate::wal::{ClockedTail, WalWriter};

use super::super::{Analyze, Preflight, Shadow};

type RecordTextsBatch<'a> = (
    Vec<(
        &'a str,
        Option<&'a crate::pb::AnalysisSpec>,
        crate::analyzer::SessionLayers,
    )>,
    Vec<Vec<usize>>,
);

impl Shadow {
    /// The rows of `call` follow it here as they do in the live log.
    fn note_write_call(&mut self, call: crate::pb::wal::LoggedWriteCall) -> Result<(), Status> {
        let wal = self.state.wal.as_mut();
        let wal = wal.ok_or_else(|| Status::internal("the shadow lost its log"))?;
        wal.append(wal_record::Op::WriteCall(call))
            .map_err(|e| Status::internal(format!("rewrite a write call: {e}")))?;
        Ok(())
    }
}

impl NodeServiceImpl {
    /// Apply the log through clock `watermark` to `shadow`, a piece of the log
    /// at a time. The rows are written out into another output each time they
    /// take their part of the write memory limit, so a compaction holds no
    /// more of them than that however long it runs. Returns the number of
    /// records.
    pub(in crate::compaction) fn apply_tail(
        &self,
        shadow: &mut Shadow,
        tail: &mut ClockedTail,
        watermark: u64,
        analyze: &mut Analyze<'_>,
    ) -> Result<usize, Status> {
        let mut count = 0;
        while tail.applied() < watermark {
            let records = tail
                .read_some(watermark, self.replay_bytes())
                .map_err(|e| Status::failed_precondition(format!("tail the live WAL: {e}")))?;
            count += records.len();
            self.apply_pass(shadow, records, analyze)?;
        }
        Ok(count)
    }

    /// Write the shadow's tail into another staged output, unless documents
    /// in it still wait for their vectors.
    fn write_out_tail(&self, shadow: &mut Shadow) -> Result<(), Status> {
        if !self.seal_shadow_tail(&mut shadow.state)? {
            return Ok(());
        }
        let Some(Bm25Shard::Segmented(shard)) = shadow.state.bm25.as_ref() else {
            return Err(Status::internal("the segmented shadow lost its catalog"));
        };
        shadow
            .staged
            .clone_from(&shard.snapshot().manifest().segments);
        Ok(())
    }

    /// Batch-analyzes documents in `records` and applies the pass to `shadow`
    /// in clock order. Looks after every record whether the tail is due to be
    /// written out: with documents and vectors logged in turn, only a few
    /// places in the log leave one that can be.
    fn apply_pass(
        &self,
        shadow: &mut Shadow,
        records: Vec<crate::pb::wal::WalRecord>,
        analyze: &mut Analyze<'_>,
    ) -> Result<(), Status> {
        let docs: Vec<&AddDocumentsRequest> = records
            .iter()
            .filter_map(|record| match &record.op {
                Some(wal_record::Op::AddDocuments(add)) => Some(add.documents.iter()),
                _ => None,
            })
            .flatten()
            .collect();
        let mut analyzed = self.analyze_records(&docs, analyze)?.into_iter();
        for record in records {
            let retires = matches!(
                record.op,
                Some(wal_record::Op::DeleteDocument(_) | wal_record::Op::Replacement(_))
            );
            let source = record.clock;
            self.apply_to_shadow(shadow, record, &mut analyzed)?;
            if let (true, Some(wal)) = (retires, shadow.state.wal.as_ref()) {
                shadow
                    .tailed_retirements
                    .push((source, wal.high_watermark()));
            }
            if self.copy_is_due(shadow.state.unsealed_bytes()) {
                self.write_out_tail(shadow)?;
            }
        }
        if analyzed.next().is_some() {
            return Err(Status::internal(
                "the tail analyzed more documents than it applied",
            ));
        }
        Ok(())
    }

    fn apply_tailed_vectors(
        &self,
        shadow: &mut Shadow,
        add: LoggedAddVectors,
    ) -> Result<(), Status> {
        let batch = add
            .batch
            .ok_or_else(|| Status::internal("WAL vector record has no batch"))?;
        let dim = batch.dim as usize;
        if dim == 0 || !batch.vectors.len().is_multiple_of(dim) {
            return Err(Status::internal("WAL vector record has invalid dimensions"));
        }
        let rows = (batch.vectors.len() / dim) as u64;
        let key = add
            .stable_routing_keys
            .into_iter()
            .next()
            .filter(|k| !k.is_empty());
        let (added, first) = self.apply_batch_locked(&mut shadow.state, batch, key)?;
        if added != rows {
            return Err(Status::internal(format!(
                "the shadow applied {added} of {rows} tailed vectors"
            )));
        }
        for i in 0..rows {
            map_tailed(&mut shadow.id_map, add.first_id + i, first + i)?;
        }
        Ok(())
    }

    fn apply_tailed_documents(
        &self,
        shadow: &mut Shadow,
        add: LoggedAddDocuments,
        analyzed: &mut std::vec::IntoIter<crate::postings::AnalyzedDoc>,
    ) -> Result<(), Status> {
        if add.stable_routing_keys.len() > add.documents.len() {
            return Err(Status::internal(
                "WAL document record carries more stable keys than documents",
            ));
        }
        let mut keys = add.stable_routing_keys.into_iter();
        for (i, doc) in add.documents.into_iter().enumerate() {
            let analyzed_doc = analyzed.next().ok_or_else(|| {
                Status::internal("the tail applied more documents than it analyzed")
            })?;
            let key = keys.next().filter(|k| !k.is_empty());
            let (doc, analyzed_doc) =
                self.materialize_document(doc, analyzed_doc, key.as_deref(), true)?;
            let mut added = 0u64;
            let mut first = 0u64;
            self.apply_document_locked(
                &mut shadow.state,
                crate::node::MaterializedDocument {
                    doc,
                    analyzed: analyzed_doc,
                    vector: None,
                    stable_routing_key: key,
                },
                &mut added,
                &mut first,
            )?;
            map_tailed(&mut shadow.id_map, add.first_id + i as u64, first)?;
        }
        Ok(())
    }

    fn apply_to_shadow(
        &self,
        shadow: &mut Shadow,
        record: crate::pb::wal::WalRecord,
        analyzed: &mut std::vec::IntoIter<crate::postings::AnalyzedDoc>,
    ) -> Result<(), Status> {
        match record.op {
            Some(wal_record::Op::AddVectors(add)) => self.apply_tailed_vectors(shadow, add)?,
            Some(wal_record::Op::AddDocuments(add)) => {
                self.apply_tailed_documents(shadow, add, analyzed)?;
            }
            Some(wal_record::Op::DeleteDocument(delete)) => {
                let new_id = mapped(&shadow.id_map, delete.doc_id)?;
                let response = self.delete_documents_locked(&mut shadow.state, &[new_id], None)?;
                if response.deleted != 1 {
                    return Err(Status::internal(format!(
                        "tailed delete of source id {} (shadow id {new_id}) hit a row the shadow \
                         already tombstoned; the log and the shadow disagree",
                        delete.doc_id
                    )));
                }
            }
            Some(wal_record::Op::Replacement(replacement)) => {
                let old = mapped(&shadow.id_map, replacement.old_doc_id)?;
                let new = mapped(&shadow.id_map, replacement.new_doc_id)?;
                let response = self.commit_replacements_locked(
                    &mut shadow.state,
                    &[crate::pb::Replacement {
                        old_doc_id: old,
                        new_doc_id: new,
                    }],
                    None,
                )?;
                if response.committed != 1 {
                    return Err(Status::internal(format!(
                        "tailed replacement of source id {} hit a row the shadow already \
                         tombstoned; the log and the shadow disagree",
                        replacement.old_doc_id
                    )));
                }
            }
            Some(wal_record::Op::Bind(bind)) => {
                Self::apply_binding_locked(
                    &mut shadow.state,
                    crate::postings::StoredBinding {
                        plan_fingerprint: bind.plan_fingerprint,
                        body_path: bind.body_path,
                        materialize_sha: bind.materialize_sha,
                        analysis_sha: bind.analysis_sha,
                        analysis_contract: bind.analysis_contract,
                        vector_binding: bind.vector_binding,
                        index_contract: bind.index_contract,
                    },
                )?;
            }
            Some(wal_record::Op::Snapshot(snapshot)) => {
                return Err(Status::aborted(format!(
                    "a snapshot was installed on this shard during compaction (marker at clock \
                     {}, superseding generation {}); the compaction is aborted and the live \
                     shard is untouched",
                    record.clock, snapshot.source_generation
                )));
            }
            Some(wal_record::Op::WriteCall(call)) => return shadow.note_write_call(call),
            Some(wal_record::Op::Flush(_)) => return Ok(()),
            None => return Err(Status::internal("WAL record without an operation")),
        }
        shadow.tail_records += 1;
        if shadow.state.wal.is_none() {
            return Err(Status::internal(
                "the rewritten WAL generation failed to append and was retired; the compaction \
                 is aborted",
            ));
        }
        Ok(())
    }

    fn collect_record_texts<'a>(
        &self,
        docs: &[&'a AddDocumentsRequest],
    ) -> Result<RecordTextsBatch<'a>, Status> {
        let mut batch = Vec::new();
        let mut slots = Vec::with_capacity(docs.len());
        for doc in docs {
            batch.push((
                doc.text.as_str(),
                doc.analysis.as_ref(),
                crate::analyzer::SessionLayers {
                    sentences: !doc.sentence_fields.is_empty(),
                    dual_cased: !doc.cased_field.is_empty(),
                    ..Default::default()
                },
            ));
            let mut own = Vec::with_capacity(doc.fields.len());
            for field in &doc.fields {
                let fi = self
                    .config
                    .bm25_fields
                    .iter()
                    .position(|n| *n == field.field)
                    .ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "logged document names field {:?}, which this node's table {:?} \
                             lacks",
                            field.field, self.config.bm25_fields
                        ))
                    })?;
                own.push(fi);
                batch.push((
                    field.text.as_str(),
                    field.analysis.as_ref(),
                    crate::analyzer::SessionLayers {
                        sentences: doc.sentence_fields.iter().any(|n| n == &field.field),
                        ..Default::default()
                    },
                ));
            }
            slots.push(own);
        }
        Ok((batch, slots))
    }

    fn analyze_records(
        &self,
        docs: &[&AddDocumentsRequest],
        analyze: &mut Analyze<'_>,
    ) -> Result<Vec<crate::postings::AnalyzedDoc>, Status> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let (batch, slots) = self.collect_record_texts(docs)?;
        let results = analyze(&batch)
            .map_err(|e| Status::unavailable(format!("analyze tailed documents: {e}")))?;
        if results.len() != batch.len() {
            return Err(Status::internal(format!(
                "analysis returned {} results for {} texts",
                results.len(),
                batch.len()
            )));
        }
        let mut results = results.into_iter();
        let mut out = Vec::with_capacity(docs.len());
        for (doc, own) in docs.iter().zip(slots) {
            let body = results.next().expect("counted above");
            let mut extras = Vec::with_capacity(own.len());
            for fi in own {
                let analyzed = results.next().expect("counted above");
                extras.push((fi, Some(analyzed.into_body())));
            }
            let cased =
                crate::node::cased_field_index(&self.config, self.phrase_index.as_deref(), doc)?;
            out.push(crate::node::join_fields(body, extras, cased)?);
        }
        Ok(out)
    }

    /// Syncs the live WAL and returns the clock it is durable through. The
    /// records are handed to the kernel under the shard's write lock and
    /// synced without it, so readers do not wait for the disk.
    pub(in crate::compaction) fn sync_live_wal(&self, pre: &Preflight) -> Result<u64, Status> {
        let failed =
            |e: std::io::Error| Status::internal(format!("wal fsync during compaction: {e}"));
        let sync = {
            let mut guard = crate::node::write_shard(&self.state);
            compacted_wal(&mut guard, pre)?
                .begin_sync()
                .map_err(failed)?
        };
        #[cfg(test)]
        crate::compaction::segment_staging_hook::run(
            crate::compaction::segment_staging_hook::Point::LiveWalSyncing,
            self,
            &pre.index_path,
        )
        .map_err(|error| Status::internal(format!("live WAL sync hook: {error}")))?;
        let synced = sync.finish().map_err(failed)?;
        let through = synced.through();
        let mut guard = crate::node::write_shard(&self.state);
        compacted_wal(&mut guard, pre)?.note_synced(synced);
        Ok(through)
    }

    /// Note in the shadow's log that it holds the rows of the live one up to
    /// `watermark`, and of the logs that one has passed through. The cutover
    /// does not happen when that one has gone on since.
    pub(in crate::compaction) fn note_log_before(
        &self,
        pre: &Preflight,
        shadow: &mut Shadow,
        watermark: u64,
    ) -> Result<LogEnd, Status> {
        // Reading what the live log is changes nothing in the shard.
        let (origin, log_id, mut took_in) = {
            let guard = crate::node::read_shard(&self.state);
            let wal = guard.wal.as_ref().ok_or_else(lost_wal)?;
            still_compacted(wal, pre)?;
            (
                wal.origin_at(watermark),
                wal.log_id().to_string(),
                wal.manifest().passed_through(),
            )
        };
        let log_end = LogEnd {
            watermark,
            passed_through: took_in.clone(),
        };
        // The new log has every record of the live one up to `watermark`, and
        // of each log that one passed through: naming them all keeps a copy
        // from before an earlier compaction comparable after the next one,
        // which overwrites `made_from`.
        took_in.push(crate::wal::EarlierLog {
            log_id,
            end_clock: watermark,
        });
        let wal = shadow.state.wal.as_mut();
        wal.expect("the shadow keeps its writer")
            .takes_over_from(origin, took_in)
            .map_err(|e| Status::internal(format!("name the log before the compaction: {e}")))?;
        Ok(log_end)
    }
}

/// Where the live log stood when the shadow's log took over from it. A primary
/// that takes over names the log before in its own, without a record.
pub(in crate::compaction) struct LogEnd {
    watermark: u64,
    passed_through: Vec<crate::wal::EarlierLog>,
}

impl LogEnd {
    pub(in crate::compaction) fn is_current(&self, live: &WalWriter) -> bool {
        live.high_watermark() == self.watermark
            && live.manifest().passed_through() == self.passed_through
    }
}

/// The live WAL under the caller's write guard, while it is still the
/// generation this run compacts: a snapshot install rotates it, and the run
/// then has nothing left to cut over.
pub(in crate::compaction) fn compacted_wal<'a>(
    guard: &'a mut ShardState,
    pre: &Preflight,
) -> Result<&'a mut WalWriter, Status> {
    let wal = guard.wal.as_mut().ok_or_else(lost_wal)?;
    still_compacted(wal, pre)?;
    Ok(wal)
}

fn lost_wal() -> Status {
    Status::failed_precondition("the shard lost its WAL during compaction")
}

/// Whether the live WAL is still the generation this run compacts.
fn still_compacted(wal: &WalWriter, pre: &Preflight) -> Result<(), Status> {
    if wal.generation() != pre.cutoff_generation {
        return Err(Status::aborted(format!(
            "a snapshot was installed on this shard during compaction (the WAL rotated from \
             generation {} to {}); the compaction is aborted and the live shard is untouched",
            pre.cutoff_generation,
            wal.generation()
        )));
    }
    Ok(())
}

fn map_tailed(id_map: &mut BTreeMap<u64, u64>, old: u64, new: u64) -> Result<(), Status> {
    match id_map.insert(old, new) {
        None => Ok(()),
        Some(held) if held == new => Ok(()),
        Some(held) => Err(Status::internal(format!(
            "tailed source id {old} landed at shadow id {new} but its other leg landed at \
             {held}; the shadow's legs diverged"
        ))),
    }
}

fn mapped(id_map: &BTreeMap<u64, u64>, old: u64) -> Result<u64, Status> {
    id_map.get(&old).copied().ok_or_else(|| {
        Status::internal(format!(
            "the tail names source id {old}, which the compaction never saw as a live row; \
             the log and the dense image disagree"
        ))
    })
}
