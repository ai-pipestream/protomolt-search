use super::Boundary::{MayBeMissed, MustBeThere};
use super::*;

/// A fetched list: one hit for each score, best first, numbered by its
/// score so that a row keeps its id whatever the fetch holds.
fn fetched(scores: &[u32]) -> Vec<QueryHit> {
    let hit = |score: &u32| QueryHit {
        doc_id: u64::from(*score),
        score: *score as f32,
        ..Default::default()
    };
    scores.iter().map(hit).collect()
}

fn ids(cut: &Cut) -> Vec<u64> {
    cut.hits.iter().map(|hit| hit.doc_id).collect()
}

/// The cursor that `cut` gave, as the next page reads it.
fn resumed(cut: &Cut) -> Cursor {
    Cursor::parse(&cut.next).unwrap()
}

/// A deeper search found a row before the boundary that the first page had
/// missed. The page after the boundary is one row short of its two, and it
/// is not the end: the fetch was as deep as asked, so the page has a cursor,
/// and it names the depth that would have held it whole. The row found late
/// is counted, and it is on neither page.
#[test]
fn a_page_short_for_a_row_before_its_cursor_is_not_the_end() {
    let first = page(fetched(&[90, 80]), 2, None, MustBeThere, true).unwrap();
    assert_eq!((ids(&first), first.boundary), (vec![90, 80], 0));
    assert_eq!(first.found_before(None), 0);
    let cursor = resumed(&first);

    let second = page(
        fetched(&[90, 85, 80, 70]),
        2,
        Some(&cursor),
        MustBeThere,
        true,
    )
    .unwrap();
    assert_eq!((ids(&second), second.boundary), (vec![70], 3));
    assert_eq!(second.found_before(Some(&cursor)), 1);
    assert_eq!(second.depth_of_whole_page(2, 4, true), Some(5));
    let next = resumed(&second);
    assert_eq!((next.rank, next.doc_id), (4, 70));

    // That deeper fetch holds the page whole, and the count stays.
    let again = page(
        fetched(&[90, 85, 80, 70, 60]),
        2,
        Some(&cursor),
        MustBeThere,
        true,
    )
    .unwrap();
    assert_eq!(ids(&again), [70, 60]);
    assert_eq!(again.found_before(Some(&cursor)), 1);
    assert_eq!(again.depth_of_whole_page(2, 5, true), None);
    assert_eq!(resumed(&again).rank, 5);
}

/// A search that came back with fewer rows than asked has nothing after
/// them: its short page ends the list, rows before the cursor or not.
#[test]
fn a_short_page_of_a_search_that_ran_out_ends_the_list() {
    let first = page(fetched(&[90, 80]), 2, None, MustBeThere, true).unwrap();
    let cursor = resumed(&first);
    for scores in [&[90, 80, 70][..], &[90, 85, 80, 70], &[90, 80]] {
        let last = page(fetched(scores), 2, Some(&cursor), MustBeThere, false).unwrap();
        assert_eq!(last.next, "", "{scores:?}");
        assert_eq!(last.depth_of_whole_page(2, 4, false), None, "{scores:?}");
    }
    // A full page has a cursor even then, as it always had.
    let full = page(
        fetched(&[90, 80, 70, 60]),
        2,
        Some(&cursor),
        MustBeThere,
        false,
    )
    .unwrap();
    assert_eq!((ids(&full), resumed(&full).rank), (vec![70, 60], 4));
}

/// As many rows before the boundary as the page is long leave it empty.
/// Its cursor stays at the boundary and takes the boundary's new rank, so
/// the next page searches deeper and the list goes on.
#[test]
fn an_empty_page_of_a_full_search_keeps_its_boundary_and_goes_deeper() {
    let first = page(fetched(&[90, 80]), 2, None, MustBeThere, true).unwrap();
    let cursor = resumed(&first);
    let empty = page(
        fetched(&[90, 86, 84, 80]),
        2,
        Some(&cursor),
        MustBeThere,
        true,
    )
    .unwrap();
    assert_eq!(
        (ids(&empty), empty.found_before(Some(&cursor))),
        (vec![], 2)
    );
    let next = resumed(&empty);
    assert_eq!((next.rank, next.doc_id), (4, 80));
    assert_eq!(next.score_bits, cursor.score_bits);
    assert_eq!(empty.depth_of_whole_page(2, 4, true), Some(6));

    let ended = page(
        fetched(&[90, 86, 84, 80]),
        2,
        Some(&cursor),
        MustBeThere,
        false,
    )
    .unwrap();
    assert_eq!(ended.next, "");
}

/// A search that holds fewer rows before the boundary than the cursor
/// counted lost some: nothing was found late, and the page is whole.
#[test]
fn rows_gone_from_before_the_cursor_are_not_counted() {
    let cursor = Cursor {
        rank: 3,
        score_bits: 70f32.to_bits(),
        keys: None,
        doc_id: 70,
    };
    let cut = page(
        fetched(&[90, 70, 60, 50, 40]),
        2,
        Some(&cursor),
        MustBeThere,
        true,
    )
    .unwrap();
    assert_eq!((ids(&cut), cut.boundary), (vec![60, 50], 2));
    assert_eq!(cut.found_before(Some(&cursor)), 0);
    assert_eq!(cut.depth_of_whole_page(2, 5, true), None);
}

/// A deeper walk did not find the cursor's own row again, though nothing
/// changed. In a list in the order of its scores the row has a place, and
/// the page starts there: the rows after it are the same either way. The
/// missed row keeps its rank, so a row found late beside it is counted, and
/// the missed row is not when a later walk finds it again.
#[test]
fn a_page_starts_at_the_place_of_a_boundary_the_walk_missed() {
    let first = page(fetched(&[90, 80, 70]), 2, None, MustBeThere, true).unwrap();
    let cursor = resumed(&first);
    let missed = fetched(&[90, 70, 60, 50]);
    let cut = page(missed.clone(), 2, Some(&cursor), MayBeMissed, true).unwrap();
    assert_eq!((ids(&cut), cut.boundary), (vec![70, 60], 2));
    assert_eq!(cut.found_before(Some(&cursor)), 0);
    let ranks: Vec<u32> = cut.hits.iter().map(|hit| hit.rank).collect();
    assert_eq!((ranks, resumed(&cut).rank), (vec![3, 4], 4));
    let late = fetched(&[90, 85, 70, 60, 50]);
    let cut = page(late, 2, Some(&cursor), MayBeMissed, true).unwrap();
    assert_eq!((ids(&cut), cut.boundary), (vec![70, 60], 3));
    assert_eq!(cut.found_before(Some(&cursor)), 1);
    let next = resumed(&cut);
    let found_again = fetched(&[90, 85, 80, 70, 60, 50, 40]);
    let after = page(found_again, 2, Some(&next), MayBeMissed, true).unwrap();
    assert_eq!(
        (ids(&after), after.found_before(Some(&next))),
        (vec![50, 40], 0)
    );
    let refused = page(missed, 2, Some(&cursor), MustBeThere, true).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("no longer in the result set"));
}

/// The place is certain only in a list that falls by score and holds no
/// other row of the boundary's score, which could stand before it or
/// after. Otherwise the page is refused as it was, and so is one whose
/// boundary is there with another score.
#[test]
fn a_missed_boundary_without_a_certain_place_refuses_the_page() {
    let cursor = Cursor {
        rank: 2,
        score_bits: 80f32.to_bits(),
        keys: None,
        doc_id: 80,
    };
    let mut tied = fetched(&[90, 81, 70]);
    tied[1].score = 80.0;
    let mut rising = fetched(&[90, 60, 70]);
    let mut moved = fetched(&[90, 80, 70]);
    moved[1].score = 79.0;
    for (list, said) in [
        (tied, "no longer in the result set"),
        (std::mem::take(&mut rising), "no longer in the result set"),
        (moved, "score moved"),
    ] {
        let refused = page(list, 2, Some(&cursor), MayBeMissed, true).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
        assert!(refused.message().contains(said), "{refused}");
    }
    let last = page(fetched(&[90]), 2, Some(&cursor), MayBeMissed, false).unwrap();
    assert_eq!(
        (ids(&last), last.boundary, last.next.as_str()),
        (vec![], 2, "")
    );
}
