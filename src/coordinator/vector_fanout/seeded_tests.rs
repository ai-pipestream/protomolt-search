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

fn ids(reply: &ShardDone) -> Vec<u64> {
    reply.2.hits.iter().map(|hit| hit.vector_id).collect()
}

#[test]
fn fold_adds_only_missing_seed_rows_of_answering_shards() {
    let mut main = vec![done(0, &[(1, 0.9), (3, 0.7)]), done(2, &[(20, 0.6)])];
    let seed = vec![
        done(0, &[(1, 0.9), (2, 0.8)]),
        done(1, &[(10, 0.95)]),
        done(2, &[(20, 0.6)]),
    ];
    fold_seed(&mut main, seed);
    assert_eq!(ids(&main[0]), vec![1, 3, 2]);
    assert_eq!(ids(&main[1]), vec![20]);
    // Shard 1 did not answer the main pass: its seed row stays out.
    assert!(main.iter().all(|reply| reply.0 != 1));
}

/// A seed whose shards 0, 1, .. gave these versions of their rows.
fn seed_of(versions: &[&[u8]]) -> Seed {
    let replies = (0u32..).zip(versions).map(|(shard, version)| {
        let mut reply = done(shard, &[(u64::from(shard), 0.5)]);
        reply.2.rows_version = version.to_vec();
        reply
    });
    Seed::for_tests(Some(0.4), replies.collect())
}

/// The shards whose seed rows stand beside a main pass whose shards 0, 1, ..
/// gave `versions`.
fn standing(seed: &[&[u8]], versions: &[&[u8]]) -> Vec<u32> {
    let replies = seed_of(seed).standing(|shard| versions.get(shard as usize).copied());
    replies.iter().map(|reply| reply.0).collect()
}

#[test]
fn seed_rows_stand_only_beside_the_very_rows_they_were_read_from() {
    assert_eq!(standing(&[b"a", b"b"], &[b"a", b"b"]), vec![0, 1]);
    assert_eq!(standing(&[b"a", b"b"], &[b"a", b"c"]), vec![0]);
    assert!(standing(&[b"a", b"b"], &[b"b", b"a"]).is_empty());
    // Shard 1 is gone.
    assert_eq!(standing(&[b"a", b"b"], &[b"a"]), vec![0]);
}

#[test]
fn an_answer_without_a_version_stands_by_nothing() {
    assert_eq!(standing(&[b"a", b"b"], &[b"a", b""]), vec![0]);
    assert_eq!(standing(&[b"a", b""], &[b"a", b"b"]), vec![0]);
    assert_eq!(standing(&[b"a", b""], &[b"a", b""]), vec![0]);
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
