//! The rows that the last stop kept in the log, brought back into the shard.
//!
//! A shard that opens over such rows serves its sealed ones at once and
//! counts the others. It takes no write until they are back, because theirs
//! are the next ids. They go through the ingest that a replica uses, so
//! their documents are analyzed again.

use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use prost::Message;
use tokio::sync::OwnedRwLockWriteGuard;

use crate::node::*;
use crate::wal::{CallRows, KeptRecords, KeptRows};

/// What one step holds in memory beside the shard.
const STEP_RECORDS: usize = 512;
const STEP_BYTES: usize = 8 << 20;

/// The waits between two attempts that nobody asked for.
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(60);

impl ShardState {
    /// The rows that the log keeps for the shard, until it holds all of them.
    pub(in crate::node) fn rows_in_the_log(&self) -> Option<&KeptRows> {
        self.wal.as_ref()?.kept_rows()
    }

    pub(crate) fn check_rows_are_back(&self) -> Result<(), Status> {
        self.rows_are_back_or("this one came too early")
    }

    /// Refuse, for the reason `why`, while rows are still in the log.
    fn rows_are_back_or(&self, why: &str) -> Result<(), Status> {
        let (Some(wal), Some(kept)) = (self.wal.as_ref(), self.rows_in_the_log()) else {
            return Ok(());
        };
        Err(Status::unavailable(format!(
            "the last stop kept {} rows in the log, and this shard takes no write before they \
             are back: {why}. The shard tries again by itself. To go on without them, remove {} \
             while the shard is stopped",
            kept.rows(),
            wal::note_path(wal.dir()).display()
        )))
    }

    /// The vectors and the document slots of the shard, those included that
    /// its log still keeps for it.
    pub(in crate::node) fn vector_and_document_slots(&self) -> (u64, u64) {
        let vectors = self.index.as_ref().map_or(0, |index| index.len() as u64);
        let documents = self
            .bm25
            .as_ref()
            .map_or(0, |shard| u64::from(shard.next_doc_id()));
        let kept = self.rows_in_the_log().map_or((0, 0), KeptRows::slots);
        (vectors.max(kept.0), documents.max(kept.1))
    }

    /// The rows of the shard, those included that its log still keeps for it.
    pub(in crate::node) fn rows_with_the_log(&self) -> u64 {
        let (vectors, documents) = self.vector_and_document_slots();
        physical_rows(self).max(vectors).max(documents)
    }

    /// The deleted and replaced rows of the shard, those included that its
    /// log retires. The shard retires them itself once all rows are back.
    pub(in crate::node) fn deleted_with_the_log(&self) -> u64 {
        let mut deleted = self.live_docs.deleted_count();
        if let (Some(wal), Some(kept)) = (self.wal.as_ref(), self.rows_in_the_log()) {
            let slots: HashSet<u64> = wal
                .retired_after(wal.durable_clock())
                .map(|(_, row)| kept.slot_of(row))
                .filter(|slot| !self.live_docs.is_deleted(*slot as usize))
                .collect();
            deleted += slots.len() as u64;
        }
        deleted.min(self.rows_with_the_log())
    }
}

/// Kept rows that are applied in one go: the documents, then the vectors.
/// Both take the slots that their records name.
#[derive(Default)]
struct Step {
    documents: Vec<LoggedAddDocuments>,
    vectors: Vec<LoggedAddVectors>,
    bytes: usize,
}

impl Step {
    fn is_empty(&self) -> bool {
        self.documents.is_empty() && self.vectors.is_empty()
    }

    fn is_full(&self) -> bool {
        self.documents.len() + self.vectors.len() >= STEP_RECORDS || self.bytes >= STEP_BYTES
    }

    /// Whether the document of `next` takes its slot in this step. One that
    /// follows a vector without a document takes the slot behind that vector,
    /// so the vector has to be there first.
    fn takes(&self, next: &LoggedAddDocuments) -> bool {
        match self.documents.last() {
            Some(last) => last.first_id + last.documents.len() as u64 == next.first_id,
            None => self.vectors.is_empty(),
        }
    }
}

/// The kept rows, read step by step.
struct Steps {
    records: KeptRecords,
    /// Read already, and the first document of the next step.
    ahead: Option<LoggedAddDocuments>,
}

impl Steps {
    /// The next step. An empty one is the last.
    fn next_step(&mut self) -> std::io::Result<Step> {
        let mut step = Step::default();
        if let Some(document) = self.ahead.take() {
            step.bytes += document.encoded_len();
            step.documents.push(document);
        }
        while !step.is_full() {
            let Some(record) = self.records.next()? else {
                break;
            };
            let bytes = record.encoded_len();
            match record.op {
                Some(wal_record::Op::AddDocuments(add)) if !step.takes(&add) => {
                    self.ahead = Some(add);
                    break;
                }
                Some(wal_record::Op::AddDocuments(add)) => step.documents.push(add),
                Some(wal_record::Op::AddVectors(add)) => step.vectors.push(add),
                // The open took the binding, and what is deleted goes once
                // every row is there.
                _ => continue,
            }
            step.bytes += bytes;
        }
        Ok(step)
    }
}

/// The documents of a step that have an id from `tip` on. An attempt that
/// failed can have left the others in the shard.
fn documents_from(tip: u64, logged: Vec<LoggedAddDocuments>) -> (u64, VecDeque<IngestDoc>) {
    let mut first = None;
    let mut documents = VecDeque::new();
    for add in logged {
        let mut keys = add.stable_routing_keys.into_iter();
        for (id, req) in (add.first_id..).zip(add.documents) {
            let stable_routing_key = keys.next().filter(|key| !key.is_empty());
            if id < tip {
                continue;
            }
            first.get_or_insert(id);
            documents.push_back(IngestDoc {
                req,
                vector: None,
                stable_routing_key,
                logged: true,
            });
        }
    }
    (first.unwrap_or(tip), documents)
}

/// Brings the kept rows back while it holds every other write off.
struct Restorer {
    /// The shard, with a mutation gate of its own.
    node: NodeServiceImpl,
    /// Shared with the blocking steps: one that runs on after its caller has
    /// gone still holds the other writes off.
    writes: Arc<OwnedRwLockWriteGuard<()>>,
}

impl Restorer {
    fn new(node: &NodeServiceImpl, writes: OwnedRwLockWriteGuard<()>) -> Self {
        Self {
            node: NodeServiceImpl {
                mutation_gate: Arc::default(),
                // The process that took the documents has counted their terms.
                vocab: None,
                restores_rows: true,
                // The rows are of the shard's own log, so no fence is for them.
                stream_brings: Brings::OwnLog,
                ..node.clone()
            },
            writes: Arc::new(writes),
        }
    }

    async fn blocking<T: Send + 'static>(
        &self,
        step: impl FnOnce(&NodeServiceImpl) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let (node, writes) = (self.node.clone(), Arc::clone(&self.writes));
        let done = tokio::task::spawn_blocking(move || {
            let _writes = writes;
            step(&node)
        });
        done.await
            .map_err(|error| Status::internal(format!("the task ended: {error}")))?
    }

    async fn run(self) -> Result<(), Status> {
        let Some(mut steps) = self.blocking(NodeServiceImpl::steps_of_kept_rows).await? else {
            return Ok(());
        };
        loop {
            let (step, rest) = self
                .blocking(move |_| {
                    let step = steps.next_step().map_err(unreadable)?;
                    Ok((step, steps))
                })
                .await?;
            steps = rest;
            if step.is_empty() {
                break;
            }
            self.add_documents(step.documents).await?;
            self.blocking(|node| node.add_kept_vectors(step.vectors))
                .await?;
        }
        self.blocking(NodeServiceImpl::go_on_behind_the_kept_rows)
            .await
    }

    async fn add_documents(&self, logged: Vec<LoggedAddDocuments>) -> Result<(), Status> {
        let tip = {
            let guard = read_shard(&self.node.state);
            guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id)
        };
        let tip = self.node.config.slot_offset + u64::from(tip);
        let (first, documents) = documents_from(tip, logged);
        if documents.is_empty() {
            return Ok(());
        }
        self.node.require_document_tip(first)?;
        let addr = self.node.config.analysis_addr.clone().ok_or_else(|| {
            Status::unavailable("no analysis backend configured for this shard (analysis_addr)")
        })?;
        let mut source = IngestSource::Kept(documents);
        self.node
            .run_ingest_source(&addr, &mut source, CallRows::default())
            .await?;
        Ok(())
    }
}

fn unreadable(error: std::io::Error) -> Status {
    Status::data_loss(format!("read the log: {error}"))
}

impl NodeServiceImpl {
    /// Refuse a write that may not reach the shard now: a source-managed
    /// index takes none, and nothing goes before the rows that the last stop
    /// kept in the log.
    pub(in crate::node) fn check_takes_writes(&self, guard: &ShardState) -> Result<(), Status> {
        guard.check_index_owned_write()?;
        match self.restores_rows {
            true => Ok(()),
            false => guard.check_rows_are_back(),
        }
    }

    /// Return once the shard holds the rows that the last stop kept in the
    /// log. The first caller brings them back, and the others wait for it.
    /// After a failure the next one goes on where it stopped.
    pub(crate) async fn rows_restored(&self) -> Result<(), Status> {
        if read_shard(&self.state).rows_in_the_log().is_none() {
            return Ok(());
        }
        let writes = Arc::clone(&self.mutation_gate).write_owned().await;
        // On the heap, as it is large and seldom needed: every write and every step of the
        // node worker that can open a shard would hold it otherwise.
        let restored = Box::pin(Restorer::new(self, writes).run()).await;
        let Err(status) = restored else {
            self.config.write_memory.report_past_limit();
            return Ok(());
        };
        read_shard(&self.state).rows_are_back_or(status.message())?;
        Err(status)
    }

    /// Whether the shard holds all its rows, and its log keeps none for it.
    #[cfg(feature = "net")]
    pub(crate) fn has_its_rows(&self) -> bool {
        read_shard(&self.state).rows_in_the_log().is_none()
    }

    /// What an answer that starts now has to say of rows it may lack. It does
    /// not wait for the shard: a write that holds it would hold off every
    /// search before its stream is open.
    pub(in crate::node) fn rows_coming_back(&self) -> Option<crate::pb::RowsComingBack> {
        let rows = *self.kept_rows.upgrade()?;
        Some(crate::pb::RowsComingBack { rows, shards: 1 })
    }

    /// Bring the rows back without a write that asks for them. `None` when
    /// the log keeps none.
    pub fn spawn_row_restoration(&self) -> Option<tokio::task::JoinHandle<()>> {
        read_shard(&self.state).rows_in_the_log()?;
        let node = self.clone();
        Some(tokio::spawn(async move {
            let mut wait = FIRST_WAIT;
            while let Err(status) = node.rows_restored().await {
                eprintln!("wal: {}", status.message());
                tokio::time::sleep(wait).await;
                wait = LONGEST_WAIT.min(wait * 2);
            }
        }))
    }

    fn steps_of_kept_rows(&self) -> Result<Option<Steps>, Status> {
        let guard = read_shard(&self.state);
        let Some(kept) = guard.rows_in_the_log() else {
            return Ok(None);
        };
        let records = kept.records().map_err(unreadable)?;
        Ok(Some(Steps {
            records,
            ahead: None,
        }))
    }

    fn add_kept_vectors(&self, logged: Vec<LoggedAddVectors>) -> Result<(), Status> {
        #[cfg(test)]
        if let Some(index_path) = self.config.index_path.as_ref() {
            use crate::compaction::segment_staging_hook::{run_in_call, Point};
            run_in_call(Point::DocumentsBack, self, index_path)?;
        }
        for add in logged {
            // One lock for each vector, so searches get in between.
            let mut guard = write_shard(&self.state);
            let held = guard.index.as_ref().map_or(0, VectorIndex::len);
            let tip = self.config.slot_offset + held as u64;
            if add.first_id < tip {
                continue;
            }
            if add.first_id > tip {
                return Err(Status::data_loss(format!(
                    "the log goes on with the vector of row {}, and the shard's next one is {tip}",
                    add.first_id
                )));
            }
            let key = add.stable_routing_keys.into_iter().next();
            let key = key.filter(|key| !key.is_empty());
            self.apply_batch_locked(&mut guard, add.batch.unwrap_or_default(), key)?;
        }
        Ok(())
    }

    /// Every kept row is in the shard: delete what the log deletes, and let
    /// it take records again.
    fn go_on_behind_the_kept_rows(&self) -> Result<(), Status> {
        let mut guard = write_shard(&self.state);
        let Some(kept) = guard.rows_in_the_log() else {
            return Ok(());
        };
        let rows = kept.rows();
        let wal = guard.wal.as_ref().expect("it keeps the rows");
        let deleted: Vec<u64> = wal
            .retired_after(wal.durable_clock())
            .map(|(_, row)| row)
            .collect();
        self.delete_documents_locked(&mut guard, &deleted, None)?;
        let wal = guard.wal.as_mut().expect("it keeps the rows");
        if !wal.rows_are_back() {
            return Err(Status::unavailable("the process ends"));
        }
        eprintln!(
            "wal: the {rows} rows that the last stop kept in {} are back",
            wal.dir().display()
        );
        Ok(())
    }
}
