//! Moved from `embedded.rs` unchanged, to keep that file under its line
//! ceiling.

use super::*;

#[tokio::test]
async fn authorized_named_embedded_service_defaults_and_routes_to_its_collection() {
    let embedded = populated_named_embedded().await;
    let service = embedded.authorized_service(named_principals());
    let default =
        SearchService::query(&service, authorized(lexical_query("zebra"), "books-reader"))
            .await
            .unwrap()
            .into_inner();
    assert_eq!(default.hits.len(), 2);

    let mut explicit = lexical_query("zebra");
    explicit.collection = "books".into();
    let explicit = SearchService::query(&service, authorized(explicit, "books-reader"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(explicit.hits, default.hits);
    assert_eq!(explicit.executed, default.executed);
}
