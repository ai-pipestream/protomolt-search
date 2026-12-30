//! What a relay says of its children's vectors in one shard's name.

use super::{add_scan_stats, clear_part_counts};
use crate::pb::ShardScanStats;

fn sum(shares: &[ShardScanStats]) -> ShardScanStats {
    let mut acc = ShardScanStats::default();
    for (child, share) in shares.iter().enumerate() {
        add_scan_stats(&mut acc, *share, child).unwrap();
    }
    acc
}

#[test]
fn a_relay_holds_no_vectors_only_when_no_child_counts_a_part() {
    let without = ShardScanStats {
        without_vectors: true,
        ..Default::default()
    };
    let counting = ShardScanStats {
        parts_total: 1,
        parts_scanned: 1,
        ..Default::default()
    };
    assert!(sum(&[without, without]).without_vectors);
    for both in [[without, counting], [counting, without]] {
        let relay = sum(&both);
        assert!(!relay.without_vectors);
        assert_eq!(relay.parts_total, 1);
    }
}

/// A child that holds vectors and counts none takes the relay's counts away,
/// and with them the word of the child without vectors.
#[test]
fn a_child_that_misses_its_counts_is_not_covered_by_one_without_vectors() {
    let without = ShardScanStats {
        without_vectors: true,
        ..Default::default()
    };
    let mut relay = sum(&[without, ShardScanStats::default()]);
    clear_part_counts(&mut relay);
    assert!(!relay.without_vectors);
}
