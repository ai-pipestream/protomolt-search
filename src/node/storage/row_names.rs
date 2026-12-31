//! Which row a vector belongs to, and whether a shard can take more rows.
//!
//! A vector goes on the first document that has none, so what brings it says
//! which one it was made for. Else the vectors of one client would land on the
//! documents that another one left without theirs.

use std::time::SystemTime;

use crate::node::vectors::check_sealed_rows_have_vectors;
use crate::node::*;
use crate::pb::RowRef;
use crate::wal::{CallRows, WalManifest};

/// What ends the wait of rows whose client does not come back.
const IF_GONE: &str = "If their client is gone, send those vectors with AddVectors: Health names \
                       the first of them (waits_for_vector) and GetDocuments has their texts. Or \
                       give them up with DeleteDocuments";

/// The rows that waited for their vectors when a compaction ended. Their client
/// knows them by their old numbers.
pub(crate) struct Renumbered {
    /// The log that had them.
    log: WalManifest,
    /// The first of them there and here, without the offset of the shard.
    from: u64,
    pub(crate) to: u64,
}

impl Renumbered {
    /// What waits in `before`, which `after` replaces. `None` if nothing does.
    pub(crate) fn between(before: &ShardState, after: &ShardState) -> Option<Self> {
        let (from, to) = (before.waits_from()?, after.waits_from()?);
        let log = before.wal.as_ref()?.manifest().clone();
        Some(Self { log, from, to })
    }
}

impl ShardState {
    /// The name of the first document that has no vector.
    pub(in crate::node) fn waits_for_vector(
        &self,
        slot_offset: u64,
    ) -> Result<Option<RowRef>, Status> {
        if check_sealed_rows_have_vectors(self).is_err() {
            return Ok(None);
        }
        let first = self.waits_from().map(|slot| slot_offset + slot);
        first.map(|id| self.name_of(id)).transpose()
    }

    /// The global id that the row has now which `row` names, if it is one of this
    /// shard.
    fn id_now(&self, row: &RowRef, slot_offset: u64) -> Option<u64> {
        let Some(wal) = self.wal.as_ref() else {
            return (row.log_id == self.lifetime().ok()?).then_some(row.id);
        };
        if wal.manifest().holds_position(&row.log_id, row.clock) {
            // A crash cuts off the end of the log, which keeps its name until the next record.
            let is_cut = row.log_id == wal.log_id() && row.clock > wal.high_watermark();
            return (!is_cut).then_some(row.id);
        }
        let moved = self.renumbered.as_ref()?;
        let behind = row.id.checked_sub(slot_offset + moved.from)?;
        let is_known = moved.log.holds_position(&row.log_id, row.clock);
        is_known.then_some(slot_offset + moved.to + behind)
    }

    /// The name of the row `id`, which is there.
    fn name_of(&self, id: u64) -> Result<RowRef, Status> {
        let (log_id, clock) = match self.wal.as_ref() {
            Some(wal) => (wal.log_id().to_string(), wal.high_watermark()),
            None => (self.lifetime()?, 0),
        };
        Ok(RowRef { id, log_id, clock })
    }

    /// Names the rows of a shard that keeps no log, until a restart or another
    /// image numbers them from its last flush on again.
    fn lifetime(&self) -> Result<String, Status> {
        let bytes = self.stats_incarnation.bytes()?;
        Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
    }
}

impl NodeServiceImpl {
    /// The first document of a call that has just `added` some behind the ones that its
    /// earlier tries had `stored`. `None` if others came between: one stream of vectors
    /// does not reach all of its rows then.
    pub(crate) fn first_of_the_call(
        &self,
        guard: &ShardState,
        stored: CallRows,
        added: u64,
    ) -> Result<Option<RowRef>, Status> {
        if stored.are_apart {
            return Ok(None);
        }
        let added = stored.documents + added;
        let documents = guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        match u64::from(documents).checked_sub(added) {
            Some(first) if added > 0 => guard.name_of(self.config.slot_offset + first).map(Some),
            _ => Ok(None),
        }
    }

    /// The rows before `named` that nobody brings vectors for any more are out of the
    /// way of `batch`, which begins there.
    pub(in crate::node) fn close_rows_before(
        &self,
        guard: &mut ShardState,
        named: Option<&RowRef>,
        batch: &AddVectorsRequest,
    ) -> Result<(), Status> {
        let offset = self.config.slot_offset;
        let id = named.and_then(|row| guard.id_now(row, offset));
        let Some(slot) = id.and_then(|id| id.checked_sub(offset)) else {
            return Ok(());
        };
        if guard.deleted_calls_that_wait(slot).is_empty() {
            return Ok(());
        }
        // The width of the shard's first vectors stays, so it has to come from good ones.
        let width = self.width_of(guard, batch)?;
        self.close_deleted_rows(guard, slot, Some(width))
    }

    /// Refuse vectors that begin at the row `named`, unless it is the one that the
    /// shard's next vector goes on. Where no document waits, they may open rows and
    /// name none.
    pub(in crate::node) fn check_vectors_join(
        &self,
        guard: &ShardState,
        named: Option<&RowRef>,
    ) -> Result<(), Status> {
        let offset = self.config.slot_offset;
        let next = offset + guard.index.as_ref().map_or(0, VectorIndex::len) as u64;
        let waiting = guard.waits_from().map(|_| waiting_rows(guard, offset));
        // Its turn comes once the documents before it have their vectors.
        let mut comes_early = false;
        let why = match (named, &waiting) {
            (None, None) => return Ok(()),
            (None, Some(_)) => "these vectors do not say which rows they belong to \
                                (AddVectorsRequest.first_row)"
                .to_string(),
            (Some(row), _) => match guard.id_now(row, offset) {
                Some(id) if id == next => return Ok(()),
                Some(id) => {
                    comes_early = id > next;
                    format!("these vectors belong to the rows from {id} on")
                }
                None => format!(
                    "these vectors name the row {} of the log {:?}, which this shard does not have. \
                     Its document may be lost, so send that again first",
                    row.id, row.log_id
                ),
            },
        };
        let there = match waiting {
            Some(rows) => format!(
                "the next vector goes on row {next}, because {rows} have documents and wait for \
                 theirs"
            ),
            None => format!("no document waits for a vector, and the next row is {next}"),
        };
        if comes_early {
            return Err(Status::unavailable(format!(
                "{why}, and {there}. Nothing of this call was stored, so send it again once the \
                 rows before it are complete. {IF_GONE}"
            )));
        }
        Err(Status::failed_precondition(format!(
            "{why}, and {there}. Nothing of this call was stored. AddDocuments answers with the \
             row to name (first_row)"
        )))
    }

    /// Refuse new documents while others wait for their vectors, on a shard that
    /// holds vectors. Theirs could not be stored before those. A writer whose own
    /// documents wait names the first of them as `own`, or sends their call again, of
    /// which `stored` are here.
    pub(in crate::node) async fn check_documents_go_on(
        &self,
        own: Option<&RowRef>,
        stored: CallRows,
    ) -> Result<(), Status> {
        let _mutation = self.mutation_gate.read().await;
        let mut guard = self.write_in_stream()?;
        let next = guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
        guard.waiting.begin_call(u64::from(next));
        if guard.holds_no_vectors() {
            return Ok(());
        }
        self.close_deleted_rows(&mut guard, u64::MAX, None)?;
        let offset = self.config.slot_offset;
        let Some(first) = guard.waits_from() else {
            return Ok(());
        };
        if check_sealed_rows_have_vectors(&guard).is_err() {
            return Ok(());
        }
        let is_own = !stored.are_apart && u64::from(next) - first <= stored.documents;
        if is_own || own.and_then(|row| guard.id_now(row, offset)) == Some(offset + first) {
            return Ok(());
        }
        let rows = waiting_rows(&guard, offset);
        if let Some(long) = guard.first_after_a_long_wait(SystemTime::now()) {
            eprintln!(
                "shard at {offset}: {rows} have waited for their vectors for {} s, and the \
                 shard refuses other rows meanwhile. {IF_GONE}",
                long.as_secs()
            );
        }
        Err(Status::unavailable(format!(
            "{rows} of this shard have documents and wait for their vectors, so it takes no other \
             rows, and nothing of this call was stored. If their client is between its two calls, \
             send this one again. {IF_GONE}. Clients that send documents \
             and vectors in one IngestMapped call never leave such rows"
        )))
    }
}

/// The documents without a vector, in words.
fn waiting_rows(guard: &ShardState, slot_offset: u64) -> String {
    let documents = guard.bm25.as_ref().map_or(0, Bm25Shard::next_doc_id);
    let vectors = guard.index.as_ref().map_or(0, VectorIndex::len) as u64;
    let last = slot_offset + u64::from(documents).saturating_sub(1);
    format!("rows {} to {last}", slot_offset + vectors)
}
