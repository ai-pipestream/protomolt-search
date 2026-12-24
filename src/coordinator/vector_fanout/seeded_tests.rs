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
    assert_eq!(seed_depth(1_000, &even, 100), 470);
    // The largest share decides.
    assert_eq!(
        seed_depth(1_000, &[Some(100_000), Some(900_000)], 100),
        1_000
    );
    // One shard holding everything asks the whole k.
    assert_eq!(seed_depth(10, &[Some(1_000_000)], 100), 10);
}

#[test]
fn seed_depth_counts_an_unknown_share_as_everything() {
    assert_eq!(seed_depth(64, &[Some(10_000), None], 100), 64);
    assert_eq!(seed_depth(64, &[], 100), 64);
}

#[test]
fn seed_depth_stays_within_one_and_k() {
    assert_eq!(seed_depth(0, &[Some(500_000)], 100), 0);
    assert_eq!(seed_depth(5, &[Some(0)], 100), 1);
    // A million rows asked of a shard holding one row in a million: k p = 1,
    // plus sixteen standard deviations of one.
    assert_eq!(seed_depth(1_000_000, &[Some(1)], 100), 17);
}

#[test]
fn a_deeper_seed_multiplies_the_gate_up_to_k() {
    let even = [Some(250_000); 4];
    assert_eq!(seed_depth(1_000, &even, 150), 705);
    assert_eq!(seed_depth(1_000, &even, 200), 940);
    assert_eq!(seed_depth(1_000, &even, 300), 1_000);
    assert_eq!(seed_depth(1_000, &even, u32::MAX), 1_000);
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

fn ids(reply: &ShardDone) -> Vec<u64> {
    reply.2.hits.iter().map(|hit| hit.vector_id).collect()
}

#[test]
fn fold_adds_only_missing_seed_rows_of_answering_shards() {
    let mut main = vec![done(0, &[(1, 0.9), (3, 0.7)]), done(2, &[(20, 0.6)])];
    let seed = [
        done(0, &[(1, 0.9), (2, 0.8)]),
        done(1, &[(10, 0.95)]),
        done(2, &[(20, 0.6)]),
    ];
    fold_seed(&mut main, &seed);
    assert_eq!(ids(&main[0]), vec![1, 3, 2]);
    assert_eq!(ids(&main[1]), vec![20]);
    // Shard 1 did not answer the main pass: its seed row stays out.
    assert!(main.iter().all(|reply| reply.0 != 1));
}

/// A seed of two shards with two rows each, and what is left of it beside a
/// main pass whose shards 0, 1, .. said these of their rows went.
fn left_of_a_seed(retired: &[Option<&[u64]>]) -> (bool, Seed) {
    let replies = vec![
        done(0, &[(1, 0.9), (2, 0.5)]),
        done(1, &[(10, 0.8), (11, 0.4)]),
    ];
    let mut seed = Seed::of_replies(cap_of(&replies, 3), replies);
    let retired: Vec<_> = retired
        .iter()
        .map(|ids| {
            ids.map(|ids| crate::pb::RowsRetired {
                vector_ids: ids.to_vec(),
            })
        })
        .collect();
    let whole = seed.keep_standing(|shard| retired.get(shard as usize)?.as_ref());
    (whole, seed)
}

fn rows_of(seed: &Seed) -> Vec<(u32, Vec<u64>)> {
    let replies = seed.replies.iter();
    replies.map(|reply| (reply.0, ids(reply))).collect()
}

#[test]
fn only_the_rows_that_went_leave_a_seed() {
    let (whole, seed) = left_of_a_seed(&[Some(&[]), Some(&[])]);
    assert!(whole);
    assert_eq!(rows_of(&seed), [(0, vec![1, 2]), (1, vec![10, 11])]);
    // Row 99 went too, and was none of the seed's.
    let (whole, seed) = left_of_a_seed(&[Some(&[1, 99]), Some(&[11, 10])]);
    assert!(whole);
    assert_eq!(rows_of(&seed), [(0, vec![2]), (1, vec![])]);
}

#[test]
fn a_shard_that_cannot_account_for_its_rows_loses_them_all() {
    for retired in [&[Some(&[][..]), None][..], &[Some(&[])]] {
        let (whole, seed) = left_of_a_seed(retired);
        assert!(!whole, "shard 1 said nothing, or is gone");
        assert_eq!(rows_of(&seed), [(0, vec![1, 2])]);
    }
}

#[test]
fn a_lower_cap_is_measured_on_the_rows_that_stand() {
    let (_, mut seed) = left_of_a_seed(&[Some(&[1]), Some(&[])]);
    assert_eq!(seed.cap, Some(0.5f32.next_down()));
    assert!(seed.lower_cap(3));
    assert_eq!(seed.cap, Some(0.4f32.next_down()));
    let (_, mut seed) = left_of_a_seed(&[Some(&[1]), Some(&[10])]);
    assert!(!seed.lower_cap(3), "two rows are left");
}

#[test]
fn a_main_pass_asks_each_shard_about_the_version_its_seed_read() {
    let mut replies = vec![done(0, &[]), done(3, &[(1, 0.9)])];
    replies[0].2.rows_version = b"a".to_vec();
    replies[1].2.rows_version = b"b".to_vec();
    let seed = Seed::of_replies(Some(0.4), replies);
    let filters = seed.filters(&RequestFilters {
        floor_k: Some(7),
        ..Default::default()
    });
    assert_eq!((filters.prune_floor, filters.floor_k), (Some(0.4), Some(7)));
    assert_eq!(filters.rows_since_of(0), b"a");
    assert_eq!(filters.rows_since_of(3), b"b");
    assert!(filters.rows_since_of(1).is_empty());
}

#[test]
fn k_rows_at_or_over_the_cap_prove_it_wherever_they_are() {
    let replies = [
        done(0, &[(1, 0.9), (2, 0.5), (3, 0.1)]),
        done(1, &[(10, 0.5), (11, 0.4)]),
    ];
    assert!(proves(&replies, Some(0.5), 3), "ties at the cap count");
    assert!(!proves(&replies, Some(0.5), 4));
    assert!(!proves(&replies, Some(0.5f32.next_up()), 3));
    assert!(!proves(&[], Some(0.5), 1));
}

#[test]
fn a_pass_without_a_cap_has_nothing_to_prove() {
    assert!(proves(&[done(0, &[(1, 0.9)])], None, 3));
}
