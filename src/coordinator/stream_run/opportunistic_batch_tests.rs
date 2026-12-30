//! Rows a walk found past its deterministic end: set aside, never in the
//! heap or the floor, and checked like any other rows.

use super::*;

/// The rows of an opportunistic batch outscore everything held and still
/// take no place in the heap and raise no floor.
#[test]
fn an_opportunistic_batch_moves_neither_the_top_k_nor_the_floor() {
    let tagged = |rows: &[(u64, f32)]| StreamSearchBatch {
        opportunistic: true,
        ..row_batch(rows)
    };
    let mut rows = RowCollector::new(2, false);
    let mut completion = StreamCompletion::new(2, |_| None, None);
    // Enough tagged rows to fill the heap, before anything else arrived.
    let early = rows.batch(1, tagged(&[(20, 0.9), (21, 0.8)])).unwrap();
    assert!(completion.batch(early).is_none());
    let kth = rows.batch(0, row_batch(&[(1, 0.5), (2, 0.4)])).unwrap();
    assert_eq!(completion.batch(kth), Some(0.4f32.next_down()));
    let late = rows
        .batch(1, tagged(&[(22, 0.7), (23, 0.4), (24, 0.3)]))
        .unwrap();
    assert!(completion.batch(late).is_none());
    assert_eq!(completion.floors_sent, 1);
    let set_aside = rows.take_opportunistic();
    let ids: Vec<u64> = set_aside.iter().map(|(_, hit)| hit.vector_id).collect();
    assert_eq!(
        ids,
        [20, 21, 22, 23],
        "a row under the k-th best is dropped"
    );
    let held: Vec<u64> = rows
        .finish()
        .unwrap()
        .iter()
        .map(|row| row.hit.vector_id)
        .collect();
    assert_eq!(held, [1, 2]);
}

#[test]
fn an_opportunistic_batch_is_checked_like_any_other() {
    let mut rows = RowCollector::new(2, true);
    let unidentified = StreamSearchBatch {
        opportunistic: true,
        ..row_batch(&[(1, 0.5)])
    };
    assert!(rows.batch(0, unidentified).is_err());
    let identified = StreamSearchBatch {
        opportunistic: true,
        ..identified_batch(&[(1, 0.5, b"doc-1"), (2, 0.4, b"")])
    };
    rows.batch(0, identified).unwrap();
    let kept = rows.take_opportunistic();
    assert_eq!(kept[0].1.identity, Some(identity(b"doc-1")));
    assert_eq!(kept[1].1.identity, None);
}
