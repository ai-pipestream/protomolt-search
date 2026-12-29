//! A shard whose documents are not as many as the rows they reach over.

use super::*;

/// A document behind a vector without one gets the row after it, so the shard
/// has more rows than vectors or documents. A relay passes on all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relays_find_a_document_behind_a_vector_without_one() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let last = &leaves.addrs[LEX_LEAVES - 1];
    add_vectors(last, leaves.corpus[..DIM].to_vec()).await;
    add_documents(last, &["latecomer"]).await;
    let found = |children: Vec<String>| {
        let coordinator = CoordinatorServiceImpl::new(children)
            .with_bm25(Some(leaves.analysis.clone()), Default::default());
        async move { run_query(&coordinator, lexical_clause("late", "latecomer")).await }
    };
    let direct = query_bits(&found(leaves.addrs.clone()).await.unwrap());
    assert_eq!(direct.len(), 1);
    assert_eq!(direct[0].0, (LEX_LEAVES * LEX_ROWS + 1) as u64);
    for (tree, tops) in relay_trees(&leaves.addrs).await {
        let hits = found(tops).await.expect(tree);
        assert_eq!(query_bits(&hits), direct, "{tree}");
    }
}
