//! Per-shard dense execution evidence, tallied from each consulted shard's
//! own report so a coverage certificate never rests on fleet-wide sums.

use crate::pb::{DenseFilterRegimes, DenseSelectionEvidence, ShardScanStats, StreamSearchSummary};

/// One consulted shard's report, reduced to what a certificate reads.
struct ShardReport<'a> {
    regimes: Option<&'a DenseFilterRegimes>,
    tail_enumerated_rows: u64,
    unfinished: bool,
    returned: u64,
    segments_total: u32,
    segments_skipped: u32,
}

impl ShardReport<'_> {
    fn walked(&self) -> bool {
        self.regimes
            .is_some_and(|r| r.filter_aware > 0 || r.plain > 0)
    }

    fn enumerated(&self) -> bool {
        self.regimes.is_some_and(|r| r.enumerate > 0)
            || self.tail_enumerated_rows > 0
            || self.returned == 0
    }

    fn parts(&self) -> u32 {
        if self.segments_total == 0 {
            1
        } else {
            self.segments_total.saturating_sub(self.segments_skipped)
        }
    }
}

fn tally<'a>(reports: impl Iterator<Item = ShardReport<'a>>) -> DenseSelectionEvidence {
    let mut evidence = DenseSelectionEvidence::default();
    for report in reports {
        evidence.shards_consulted += 1;
        evidence.parts = evidence.parts.saturating_add(report.parts());
        evidence.tail_parts += u32::from(report.tail_enumerated_rows > 0);
        if report.walked() || report.unfinished {
            continue;
        }
        evidence.shards_unwalked += 1;
        evidence.shards_enumerated += u32::from(report.enumerated());
    }
    evidence
}

/// The unary fan-out's shards, paired with the rows each returned. A shard
/// a summary ruled out reports no stats and is not consulted.
pub(in crate::coordinator) fn unary_evidence(
    stats: &[Option<ShardScanStats>],
    shard_hits: &[(u32, Vec<(u64, f32)>)],
) -> DenseSelectionEvidence {
    let returned = |index: usize| {
        if stats.len() == shard_hits.len() {
            shard_hits[index].1.len() as u64
        } else {
            u64::MAX
        }
    };
    tally(stats.iter().enumerate().filter_map(|(index, stats)| {
        let stats = stats.as_ref()?;
        Some(ShardReport {
            regimes: stats.filter_regimes.as_ref(),
            tail_enumerated_rows: stats.tail_enumerated_rows,
            unfinished: stats.patience_stopped > 0 || stats.floor_pruned > 0,
            returned: returned(index),
            segments_total: stats.segments_total,
            segments_skipped: stats.segments_skipped,
        })
    }))
}

/// The streaming fan-out's shards: a shard counts as finished only on the
/// node's own completion certificate.
pub(in crate::coordinator) fn stream_evidence(
    summaries: &[StreamSearchSummary],
) -> DenseSelectionEvidence {
    tally(summaries.iter().map(|summary| {
        ShardReport {
            regimes: summary.filter_regimes.as_ref(),
            tail_enumerated_rows: summary.tail_enumerated_rows,
            unfinished: !summary.completed
                || summary.patience_stopped > 0
                || summary.floor_pruned > 0
                || crate::vector::VectorStreamEndReason::from_proto(summary.end_reason)
                    .is_early_finish(),
            returned: summary.emitted,
            segments_total: summary.segments_total,
            segments_skipped: summary.segments_skipped,
        }
    }))
}
