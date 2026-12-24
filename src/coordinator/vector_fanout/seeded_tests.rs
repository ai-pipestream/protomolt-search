use super::*;
use crate::pb::ScoredHit;

fn done(shard: u32, rows: &[(u64, f32)]) -> ShardDone {
    let hits = rows
        .iter()
        .map(|&(vector_id, score)| ScoredHit {
            vector_id,
            score,
            ..Default::default()
        })
        .collect();
    (
        shard,
        0.0,
        SearchShardDone {
            hits,
            ..Default::default()
        },
    )
}

#[test]
fn seed_depth_is_the_ascent_gate_of_the_largest_share() {
    // Four equal shards: k p = 250, margin 16 sqrt(250 * 0.75) = 219.09.
    let even = [Some(250_000); 4];
    assert_eq!(seed_depth(1_000, &even), 470);
    // The largest share decides.
    assert_eq!(seed_depth(1_000, &[Some(100_000), Some(900_000)]), 1_000);
    // One shard holding everything asks the whole k.
    assert_eq!(seed_depth(10, &[Some(1_000_000)]), 10);
}

#[test]
fn seed_depth_counts_an_unknown_share_as_everything() {
    assert_eq!(seed_depth(64, &[Some(10_000), None]), 64);
    assert_eq!(seed_depth(64, &[]), 64);
}

#[test]
fn seed_depth_stays_within_one_and_k() {
    assert_eq!(seed_depth(0, &[Some(500_000)]), 0);
    assert_eq!(seed_depth(5, &[Some(0)]), 1);
    // A million rows asked of a shard holding one row in a million: k p = 1,
    // plus sixteen standard deviations of one.
    assert_eq!(seed_depth(1_000_000, &[Some(1)]), 17);
}

#[test]
fn cap_sits_just_under_the_kth_merged_seed_row() {
    let replies = [
        done(0, &[(1, 0.9), (2, 0.5)]),
        done(1, &[(10, 0.8), (11, 0.4)]),
    ];
    let cap = cap_of(&replies, 3).expect("four rows prove a cap for k = 3");
    assert_eq!(cap, 0.5f32.next_down());
    assert!(cap < 0.5);
}

#[test]
fn a_seed_short_of_k_rows_proves_no_cap() {
    let replies = [done(0, &[(1, 0.9)]), done(1, &[(10, 0.8)])];
    assert_eq!(cap_of(&replies, 3), None);
    assert_eq!(cap_of(&[], 1), None);
    assert_eq!(cap_of(&replies, 0), None);
}

/// Shards 0, 1, .. each answered by the copy named for it.
fn by(legs: &[Leg]) -> AnsweredBy {
    (0u32..).zip(legs.iter().copied()).collect()
}

fn seed_of(replies: Vec<ShardDone>, legs: &[Leg]) -> Seed {
    Seed {
        cap: None,
        answered_by: by(legs),
        replies,
        hedges: (0, 0),
    }
}

fn ids(reply: &ShardDone) -> Vec<u64> {
    reply.2.hits.iter().map(|hit| hit.vector_id).collect()
}

#[test]
fn fold_adds_only_missing_seed_rows_of_answering_shards() {
    let mut main = vec![done(0, &[(1, 0.9), (3, 0.7)]), done(2, &[(20, 0.6)])];
    let rows = vec![
        done(0, &[(1, 0.9), (2, 0.8)]),
        done(1, &[(10, 0.95)]),
        done(2, &[(20, 0.6)]),
    ];
    let seed = seed_of(rows, &[Leg::Primary; 3]);
    let mut answered_by = by(&[Leg::Primary; 3]);
    answered_by.remove(&1);
    fold_seed(&mut main, &answered_by, &seed);
    assert_eq!(ids(&main[0]), vec![1, 3, 2]);
    assert_eq!(ids(&main[1]), vec![20]);
    // Shard 1 did not answer the main pass: its seed row stays out.
    assert!(main.iter().all(|reply| reply.0 != 1));
}

#[test]
fn fold_leaves_out_the_seed_rows_of_another_copy() {
    use Leg::{Primary, Replica};
    for (seeded, answered) in [(Primary, Replica), (Replica, Primary)] {
        let mut main = vec![done(0, &[(1, 0.9)]), done(1, &[(10, 0.9)])];
        let rows = vec![done(0, &[(2, 0.8)]), done(1, &[(11, 0.8)])];
        let seed = seed_of(rows, &[seeded, seeded]);
        fold_seed(&mut main, &by(&[seeded, answered]), &seed);
        assert_eq!(ids(&main[0]), vec![1, 2]);
        assert_eq!(ids(&main[1]), vec![10]);
    }
}

#[test]
fn a_cap_stands_only_by_the_copies_it_was_measured_on() {
    use Leg::{Primary, Replica};
    let seed = seed_of(Vec::new(), &[Primary, Replica]);
    assert!(seed.stood_by(&by(&[Primary, Replica])));
    assert!(!seed.stood_by(&by(&[Primary, Primary])));
    assert!(!seed.stood_by(&by(&[Replica, Replica])));
    // Shard 1 is gone.
    assert!(!seed.stood_by(&by(&[Primary])));
    // A shard the seed did without backs nothing, whoever answers for it.
    assert!(seed.stood_by(&by(&[Primary, Replica, Replica])));
}
