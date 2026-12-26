//! Listings without scores while rows are coming back.

use super::*;

/// Listings without scores: what a filter keeps, by id, and what holds a text,
/// by a column.
pub(super) fn listings() -> [(&'static str, QueryRequest); 2] {
    let shape = |selection| QueryRequest {
        k: 10,
        selection: Some(selection),
        ..Default::default()
    };
    let by_year = QuerySort {
        column: "year".into(),
        ..Default::default()
    };
    [
        ("browse", shape(cel_filter("f", "year >= 2"))),
        (
            "sorted text",
            QueryRequest {
                sort: vec![by_year],
                ..shape(lexical_leaf("lex", "zebra"))
            },
        ),
    ]
}

/// A listing without the rows that are away gives no cursor, though its page
/// is full: the next page could not hold them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_gives_no_cursor_while_rows_are_coming_back() {
    let fleet = Restarted::start("coming_back_pages").await;
    let coordinator = fleet.coordinator();
    for back in [false, true] {
        for (name, listing) in listings() {
            let request = QueryRequest {
                k: 2,
                allow_partial_results: Some(true),
                ..listing
            };
            let answer = query(&coordinator, request).await.unwrap();
            assert_eq!(answer.hits.len(), 2, "{name}: a full page");
            assert_eq!(answer.next_cursor.is_empty(), !back, "{name}");
            if !back {
                assert_says_so(name, &answer.into(), &fleet.addrs[1]);
            }
        }
        fleet.bring_back().await;
    }
}
