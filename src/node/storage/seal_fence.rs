//! The log's side of a seal: sync before data, and the flush marker a
//! reopen cuts the log back to.

use crate::node::*;

fn sync_log(wal: &mut WalWriter) -> Result<(), Status> {
    wal.flush()
        .map_err(|e| Status::internal(format!("wal fsync {}: {e}", wal.dir().display())))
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
        wal.as_mut().map_or(Ok(()), sync_log)?;
    }
    shard
        .publish_binding(binding)
        .map_err(Status::failed_precondition)
}

/// Log before data, for a seal: append the flush marker for the
/// `sealed_rows` the catalog will hold once the frozen tail publishes,
/// and sync the log through it, under the lock that freezes the tail.
/// Every row record before the marker is then one of those rows, and the
/// segment cannot reach disk ahead of the records it was built from. A
/// log whose append fails is retired like any other; one whose sync fails
/// refuses the seal with nothing frozen.
pub(super) fn log_flush_marker(
    wal: &mut Option<WalWriter>,
    sealed_rows: u64,
) -> Result<(), Status> {
    wal_append_or_degrade(wal, wal_record::Op::Flush(FlushMarker { sealed_rows }));
    wal.as_mut().map_or(Ok(()), sync_log)
}

/// The tombstones of the frozen rows `[base, base + rows)` as their
/// segment records them: those logged up to the rows' flush marker. A
/// frozen part picked up after a failed seal has outlived its marker, and
/// a delete logged since would be cut from the log by a reopen at that
/// marker while the segment kept it.
pub(super) fn frozen_live_docs(
    live_docs: &LiveDocs,
    wal: Option<&WalWriter>,
    slot_offset: u64,
    base: usize,
    rows: usize,
) -> Result<LiveDocs, Status> {
    let Some(wal) = wal else {
        return Ok(live_docs.slice(base, rows));
    };
    let marker = wal
        .pending_flush_marker((base + rows) as u64)
        .ok_or_else(|| {
            Status::internal(format!(
                "the frozen rows {base}..{} have no flush marker pending in the log",
                base + rows
            ))
        })?;
    let later: Vec<usize> = wal
        .rows_retired_after(marker)
        .filter_map(|row| row.checked_sub(slot_offset))
        .map(|slot| slot as usize)
        .collect();
    if later.is_empty() {
        return Ok(live_docs.slice(base, rows));
    }
    Ok(live_docs.without(later).slice(base, rows))
}

/// The tombstone overlay as a crash now would leave the log describing
/// it: without the rows retired after the flush marker in force.
pub(super) fn durable_live_docs(guard: &ShardState, slot_offset: u64) -> Option<LiveDocs> {
    let wal = guard.wal.as_ref()?;
    let unfenced: Vec<usize> = wal
        .rows_retired_after(wal.durable_clock())
        .filter_map(|row| row.checked_sub(slot_offset))
        .map(|slot| slot as usize)
        .collect();
    (!unfenced.is_empty()).then(|| guard.live_docs.without(unfenced))
}

/// The end of a flush that left no row unsealed: everything the log holds
/// is in the shard's files, so a flush marker for the `sealed_rows` goes
/// in, is synced, and is in force. A log whose last record is already the
/// marker in force gets none. With rows still in the tail the marker
/// would claim them, so the last seal's stays the durable point.
pub(super) fn mark_flushed(
    guard: &mut ShardState,
    tail_clear: bool,
    sealed_rows: u64,
) -> Result<(), Status> {
    let logged_since = guard
        .wal
        .as_ref()
        .is_some_and(|wal| wal.high_watermark() > wal.durable_clock());
    if !tail_clear || !logged_since {
        return Ok(());
    }
    log_flush_marker(&mut guard.wal, sealed_rows)?;
    if let Some(wal) = guard.wal.as_mut() {
        wal.flush_marker_in_force(sealed_rows);
    }
    Ok(())
}
