//! Moved from `boolean_pushdown.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_walk_the_order_one_deep_page_has() {
    let fleet = fleet("pages").await;
    let c = &fleet.coordinator;
    let selection = || {
        boolean(
            vec![lexical("l", "search"), dense("v", 3)],
            vec![],
            vec![cel("f", "year == 2003")],
            0,
            None,
        )
    };
    let deep = query(c, request(selection(), 35)).await;
    assert_eq!(deep.hits.len(), 35);
    assert!(deep.hits.iter().all(|h| h.doc_id % 25 != 3));
    let mut walked = Vec::new();
    let mut cursor = String::new();
    for _ in 0..5 {
        let page = query(
            c,
            QueryRequest {
                cursor: cursor.clone(),
                ..request(selection(), 7)
            },
        )
        .await;
        assert_eq!(page.hits.len(), 7);
        cursor = page.next_cursor.clone();
        assert!(!cursor.is_empty());
        walked.extend(page.hits);
    }
    assert_eq!(bits(&walked), bits(&deep.hits));
    assert_eq!(
        walked.iter().map(|h| h.rank).collect::<Vec<_>>(),
        (1..=35).collect::<Vec<_>>()
    );
    fleet.stop();
}
