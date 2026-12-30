//! A shard that a search counted on for its vectors is out of the count when
//! it says that it holds none. One that says nothing is still missed.

use super::*;

const ADDR: &str = "http://127.0.0.1:1";

fn holding(rows: u64) -> CoordinatorServiceImpl {
    let coordinator = CoordinatorServiceImpl::new(vec![ADDR.into()]);
    coordinator.note_vector_rows(0, rows);
    coordinator
}

/// `(consulted, reported)` of a unary scan and of a streamed one.
fn counted(coordinator: &CoordinatorServiceImpl, stats: ShardScanStats) -> [(u32, u32); 2] {
    let summary = StreamSearchSummary {
        status: crate::pb::QueryStatus::Success as i32,
        emitted: stats.candidates_collected,
        parts_total: stats.parts_total,
        fp32_rows_scored: stats.fp32_rows_scored,
        without_vectors: stats.without_vectors,
        ..Default::default()
    };
    [
        coordinator.evidence_from_shard_stats(&[(0, Some(&stats))], 0),
        coordinator.evidence_from_summaries(&[summary], None, 0, 0),
    ]
    .map(|exec| {
        let evidence = exec.evidence;
        (evidence.consulted_shards, evidence.reported_shards)
    })
}

#[test]
fn only_a_shard_that_says_it_holds_no_vectors_is_not_missed() {
    let without = ShardScanStats {
        without_vectors: true,
        ..Default::default()
    };
    // What the coordinator remembers can be older than the scan.
    assert_eq!(counted(&holding(5), without.clone()), [(0, 0); 2]);
    assert_eq!(counted(&holding(0), without), [(0, 0); 2]);
    let silent = ShardScanStats::default();
    assert_eq!(counted(&holding(5), silent), [(1, 0); 2]);
}

#[test]
fn a_shard_that_found_rows_is_not_believed_to_hold_none() {
    for (candidates_collected, fp32_rows_scored) in [(1, 0), (0, 1)] {
        let stats = ShardScanStats {
            without_vectors: true,
            candidates_collected,
            fp32_rows_scored,
            ..Default::default()
        };
        assert_eq!(counted(&holding(5), stats), [(1, 0); 2]);
    }
    let counts = ShardScanStats {
        without_vectors: true,
        parts_total: 1,
        ..Default::default()
    };
    assert_eq!(counted(&holding(5), counts), [(1, 1); 2]);
}
