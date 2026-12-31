//! What a scan that went on after its pause adds to its summary.

use super::*;

fn paused_summary() -> StreamSearchSummary {
    StreamSearchSummary {
        emitted: 5,
        blocks_scanned: 100,
        widest_beam: 71,
        entry_restarts: 1,
        widening: Some(widening(true, false)),
        ..Default::default()
    }
}

fn went() -> Resumed {
    Resumed {
        emitted: 3,
        scored: 40,
        doublings: 1,
        beam: 142,
        restarts: 2,
        stopped: false,
    }
}

/// A walk that went on adds what it did to what its scan said at the
/// pause: its rows, its work, its widest beam, its doublings and the
/// times it set out again from the entry.
#[test]
fn a_walk_that_went_on_adds_its_restarts_and_its_work() {
    let mut summary = paused_summary();
    let told = GoOn::Told(StreamWidenBar { score: Some(0.5) });
    count_resumed(&mut summary, went(), told);
    let s = &summary;
    let counts = (s.emitted, s.blocks_scanned, s.widest_beam, s.beam_doublings);
    assert_eq!((counts, s.entry_restarts), ((8, 140, 142, 1), 3));
    let widening = summary.widening.unwrap();
    assert_eq!((widening.went_on, widening.at_once), (1, 0));
}

/// A scan that went on with no bar told, because it could not be kept,
/// counts as one that widened at once and alone, and skipped nothing.
#[test]
fn a_scan_that_went_on_alone_counts_as_widened_at_once() {
    let mut summary = paused_summary();
    count_resumed(&mut summary, went(), GoOn::Alone);
    let s = &summary;
    let counts = (s.emitted, s.blocks_scanned, s.widest_beam, s.beam_doublings);
    assert_eq!((counts, s.entry_restarts), ((8, 140, 142, 1), 3));
    let widening = summary.widening.unwrap();
    assert_eq!((widening.paused, widening.went_on), (1, 0));
    assert_eq!((widening.at_once, widening.skipped()), (1, 0));
}

/// No bar, or a caller's bar of none, lets every walk go on.
#[test]
fn going_on_alone_has_no_bar() {
    assert_eq!(GoOn::Alone.bar(), f32::NEG_INFINITY);
    assert_eq!(
        GoOn::Told(StreamWidenBar { score: None }).bar(),
        f32::NEG_INFINITY
    );
    assert_eq!(GoOn::Told(StreamWidenBar { score: Some(0.5) }).bar(), 0.5);
}
