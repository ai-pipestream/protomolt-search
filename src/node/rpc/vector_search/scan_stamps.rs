//! What a streaming scan's last summary says about when its floor rose and
//! which rows it read.

use super::stream_scan::{poll_stream_control, StreamScanCtx};
use crate::node::*;

/// When a scan's floor rose: how often, the first raise's time and value,
/// and the last raise's time, in microseconds since the request arrived.
#[derive(Default)]
pub(super) struct FloorTimes {
    raises: u64,
    first: Option<(u64, f32)>,
    last_micros: u64,
}

impl FloorTimes {
    /// Poll the scan's control, noting when the floor `floor_now` rose.
    pub(super) fn poll(&mut self, ctx: &StreamScanCtx, floor_now: &mut f32) -> VectorStreamControl {
        let before = self.raises;
        let control = poll_stream_control(
            &ctx.scan_signals,
            ctx.stream_poll_delay,
            ctx.share_floors,
            floor_now,
            &mut self.raises,
        );
        if self.raises > before {
            let at = ctx.received.elapsed().as_micros() as u64;
            self.first.get_or_insert((at, *floor_now));
            self.last_micros = at;
        }
        control
    }

    pub(super) fn raises(&self) -> u64 {
        self.raises
    }

    pub(super) fn stamp(&self, terminal: &mut StreamSearchSummary) {
        if let Some((at, floor)) = self.first {
            terminal.first_floor_micros = at;
            terminal.first_floor = floor;
            terminal.last_floor_micros = self.last_micros;
        }
    }
}

/// Say which rows the scan read: whose they were, since which change, and
/// at which version of the shard's data.
pub(super) fn stamp_rows(
    terminal: &mut StreamSearchSummary,
    guard: &ShardState,
    start: &crate::pb::StartStreamSearch,
) -> Result<(), Status> {
    // Only a collapse scan answers, and from the guard it scanned under.
    terminal.parents_colocated = start.collapse_parents && guard.parents_colocated();
    terminal.without_vectors = guard.holds_no_vectors();
    let rows = guard.rows_read(&start.rows_since)?;
    terminal.rows_version = rows.version;
    terminal.rows_retired = rows.retired;
    terminal.data_version = guard.data_version_read(start.as_of.as_ref())?;
    Ok(())
}
