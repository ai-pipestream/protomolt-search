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
    let first = page(fetched(&[90, 80]), 2, None, true).unwrap();
    assert_eq!((ids(&first), first.boundary), (vec![90, 80], 0));
    assert_eq!(first.found_before(None), 0);
    let cursor = resumed(&first);

    let second = page(fetched(&[90, 85, 80, 70]), 2, Some(&cursor), true).unwrap();
    assert_eq!((ids(&second), second.boundary), (vec![70], 3));
    assert_eq!(second.found_before(Some(&cursor)), 1);
    assert_eq!(second.depth_of_whole_page(2, 4, true), Some(5));
    let next = resumed(&second);
    assert_eq!((next.rank, next.doc_id), (4, 70));

    // That deeper fetch holds the page whole, and the count stays.
    let again = page(fetched(&[90, 85, 80, 70, 60]), 2, Some(&cursor), true).unwrap();
    assert_eq!(ids(&again), [70, 60]);
    assert_eq!(again.found_before(Some(&cursor)), 1);
    assert_eq!(again.depth_of_whole_page(2, 5, true), None);
    assert_eq!(resumed(&again).rank, 5);
}

/// A search that came back with fewer rows than asked has nothing after
/// them: its short page ends the list, rows before the cursor or not.
#[test]
fn a_short_page_of_a_search_that_ran_out_ends_the_list() {
    let first = page(fetched(&[90, 80]), 2, None, true).unwrap();
    let cursor = resumed(&first);
    for scores in [&[90, 80, 70][..], &[90, 85, 80, 70], &[90, 80]] {
        let last = page(fetched(scores), 2, Some(&cursor), false).unwrap();
        assert_eq!(last.next, "", "{scores:?}");
        assert_eq!(last.depth_of_whole_page(2, 4, false), None, "{scores:?}");
    }
    // A full page has a cursor even then, as it always had.
    let full = page(fetched(&[90, 80, 70, 60]), 2, Some(&cursor), false).unwrap();
    assert_eq!((ids(&full), resumed(&full).rank), (vec![70, 60], 4));
}

/// As many rows before the boundary as the page is long leave it empty.
/// Its cursor stays at the boundary and takes the boundary's new rank, so
/// the next page searches deeper and the list goes on.
#[test]
fn an_empty_page_of_a_full_search_keeps_its_boundary_and_goes_deeper() {
    let first = page(fetched(&[90, 80]), 2, None, true).unwrap();
    let cursor = resumed(&first);
    let empty = page(fetched(&[90, 86, 84, 80]), 2, Some(&cursor), true).unwrap();
    assert_eq!(
        (ids(&empty), empty.found_before(Some(&cursor))),
        (vec![], 2)
    );
    let next = resumed(&empty);
    assert_eq!((next.rank, next.doc_id), (4, 80));
    assert_eq!(next.score_bits, cursor.score_bits);
    assert_eq!(empty.depth_of_whole_page(2, 4, true), Some(6));

    let ended = page(fetched(&[90, 86, 84, 80]), 2, Some(&cursor), false).unwrap();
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
    let cut = page(fetched(&[90, 70, 60, 50, 40]), 2, Some(&cursor), true).unwrap();
    assert_eq!((ids(&cut), cut.boundary), (vec![60, 50], 2));
    assert_eq!(cut.found_before(Some(&cursor)), 0);
    assert_eq!(cut.depth_of_whole_page(2, 5, true), None);
}
