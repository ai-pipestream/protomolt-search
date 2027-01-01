//! The log's side of a seal: sync before data, and the flush marker a
//! reopen cuts the log back to.

use crate::node::*;

pub(super) fn sync_log(wal: &mut WalWriter) -> Result<(), Status> {
    wal.flush().map_err(|error| cannot_flush(wal, &error))
}

/// The log that a seal writes to: none while it hands over, since the next one has the rows
/// already.
fn of_a_seal(wal: &mut Option<WalWriter>) -> Option<&mut WalWriter> {
    wal.as_mut().filter(|log| !log.hands_over())
}

/// Publish the shard's binding into its catalog. Log before data: the
/// log that records the binding is synced before the catalog first
/// carries it, so a crash never leaves a bound catalog over a log cut
/// back to before the binding.
pub(super) fn publish_binding(guard: &mut ShardState) -> Result<(), Status> {
    let ShardState {
        bm25,
        wal,
        mapped_binding,
        ..
    } = guard;
    let (Some(binding), Some(Bm25Shard::Segmented(shard))) = (mapped_binding, bm25) else {
        return Ok(());
    };
    if shard.snapshot().manifest().binding.is_none() {
        of_a_seal(wal).map_or(Ok(()), sync_log)?;
    }
    shard
        .publish_binding(binding)
        .map_err(Status::failed_precondition)
}

/// The model of the vectors this seal makes durable, which the catalog
/// records in the same manifest as their segment. A shard with no vectors
/// names none, so a keyword-only shard keeps opening without a name.
pub(super) fn seal_embedding(
    guard: &ShardState,
) -> Result<Option<crate::pb::VectorEmbedding>, Status> {
    if guard.holds_no_vectors() {
        return Ok(None);
    }
    guard.stated_embedding()?.map(Some).ok_or_else(|| {
        Status::failed_precondition(
            "the shard holds vectors but states no embedding, so the seal cannot record \
             which model made them",
        )
    })
}

/// Stage the flush marker for the `sealed_rows` the catalog will hold
/// once the tail being frozen publishes, under the lock that freezes it:
/// every row record before the marker is then one of those rows. A log
/// that can't take it refuses the seal, and the rows stay in the tail.
pub(super) fn stage_flush_marker(
    wal: &mut Option<WalWriter>,
    sealed_rows: u64,
) -> Result<Option<wal::Staged>, Status> {
    let Some(wal) = of_a_seal(wal) else {
        return Ok(None);
    };
    let staged = wal.stage([wal_record::Op::Flush(FlushMarker { sealed_rows })]);
    staged.map(Some).map_err(|error| cannot_flush(wal, &error))
}

/// The rows stay where they are, so the same flush can be asked for again.
fn cannot_flush(wal: &WalWriter, error: &std::io::Error) -> Status {
    Status::unavailable(format!(
        "the log of this shard at {} can't be written at the moment: {error}. Nothing more is \
         flushed than before, and the rows stay; flush again",
        wal.dir().display()
    ))
}

/// Log before data, for a seal: hand the log to the kernel under the
/// lock and return the sync the sealer finishes before its segment
/// publishes. The fsyncs run without the lock, so a seal beside live
/// ingest stalls neither readers nor writers for them.
pub(super) fn begin_log_sync(wal: &mut Option<WalWriter>) -> Result<Option<wal::LogSync>, Status> {
    of_a_seal(wal)
        .map(|wal| wal.begin_sync().map_err(|error| cannot_flush(wal, &error)))
        .transpose()
}

/// Finish the sync a freeze began. A failure refuses the seal and leaves
/// its rows frozen for the next one.
pub(super) fn finish_log_sync(sync: Option<wal::LogSync>) -> Result<Option<wal::Synced>, Status> {
    sync.map(|sync| {
        sync.finish()
            .map_err(|e| Status::unavailable(format!("wal fsync before a seal publishes: {e}")))
    })
    .transpose()
}

fn slots(
    retired: impl Iterator<Item = (u64, u64)>,
    slot_offset: u64,
) -> impl Iterator<Item = usize> {
    retired
        .filter_map(move |(_, row)| row.checked_sub(slot_offset))
        .map(|slot| slot as usize)
}

/// The tombstones of the frozen rows `[base, base + rows)` as their
/// segment records them: those logged up to the marker their freeze
/// appended. A frozen part picked up after a failed seal has outlived
/// that marker, and a delete logged since can be cut from the log by a
/// reopen while the segment kept it; the open applies again the ones the
/// log keeps.
pub(super) fn frozen_live_docs(
    live_docs: &LiveDocs,
    wal: Option<&WalWriter>,
    slot_offset: u64,
    base: usize,
    rows: usize,
) -> Result<LiveDocs, Status> {
    let Some(wal) = wal.filter(|log| !log.hands_over()) else {
        return Ok(live_docs.slice(base, rows));
    };
    let marker = wal.first_marker_for((base + rows) as u64).ok_or_else(|| {
        Status::internal(format!(
            "the frozen rows {base}..{} have no flush marker in the log",
            base + rows
        ))
    })?;
    let later: Vec<usize> = slots(wal.retired_after(marker), slot_offset).collect();
    if later.is_empty() {
        return Ok(live_docs.slice(base, rows));
    }
    Ok(live_docs.without(later).slice(base, rows))
}

/// The tombstone overlay as a crash now would leave the log describing
/// it: without the rows retired after the flush marker in force.
pub(in crate::node) fn durable_live_docs(guard: &ShardState, slot_offset: u64) -> Option<LiveDocs> {
    let wal = guard.wal.as_ref()?;
    let unfenced: Vec<usize> = slots(wal.retired_after(wal.durable_clock()), slot_offset).collect();
    (!unfenced.is_empty()).then(|| guard.live_docs.without(unfenced))
}

/// Whether a delete or a replacement logged at or before `clock` is past
/// the flush marker in force: a crash now would bring its row back.
pub(super) fn strands_a_tombstone_through(guard: &ShardState, clock: u64) -> bool {
    guard.wal.as_ref().is_some_and(|wal| {
        wal.retired_after(wal.durable_clock())
            .any(|(logged, _)| logged <= clock)
    })
}

/// A flush that returns reports every delete and replacement logged up
/// to `clock`, where it began, durable.
pub(super) fn acknowledge_through(guard: &mut ShardState, clock: u64) {
    if let Some(wal) = guard.wal.as_mut() {
        wal.note_acknowledged(clock);
    }
}

/// The end of a flush: with no row left unsealed, everything the log
/// holds is in the shard's files, so a flush marker for the `sealed_rows`
/// goes in unless the log ends at one. The log is synced, and the last
/// marker for those rows is in force. With rows still in the tail a new
/// marker would claim them; the one that precedes the first of them is
/// the durable point then.
pub(super) fn mark_flushed(
    guard: &mut ShardState,
    tail_clear: bool,
    sealed_rows: u64,
) -> Result<(), Status> {
    let marked = guard
        .wal
        .as_ref()
        .is_none_or(|wal| wal.ends_at_marker_for(sealed_rows));
    if tail_clear && !marked {
        let staged = stage_flush_marker(&mut guard.wal, sealed_rows)?;
        settle(&mut guard.wal, staged, true);
    }
    let Some(wal) = guard.wal.as_mut() else {
        return Ok(());
    };
    sync_log(wal)?;
    wal.flush_marker_in_force(sealed_rows);
    Ok(())
}
