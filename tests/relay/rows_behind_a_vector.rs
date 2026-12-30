//! A shard whose documents are not as many as the rows they reach over.

use super::aggregates_and_browse::exact_aggregate;
use super::*;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::PreviewDocumentsRequest;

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

/// Without a filter a fold counts every row, the one without a document too.
/// The document behind that one is in the folds as any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relays_fold_a_document_behind_a_vector_without_one() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let last = &leaves.addrs[LEX_LEAVES - 1];
    add_vectors(last, leaves.corpus[..DIM].to_vec()).await;
    add_columned_documents(last, LEX_LEAVES, &["latecomer".into()]).await;
    let fold = |children: Vec<String>, filter: &str| {
        let coordinator = CoordinatorServiceImpl::new(children)
            .with_bm25(Some(leaves.analysis.clone()), Default::default());
        let request = tonic::Request::new(exact_aggregate(filter));
        async move {
            coordinator
                .aggregate(request)
                .await
                .map(|it| it.into_inner())
        }
    };
    let late = format!("year >= {}", year_of(LEX_LEAVES * LEX_ROWS));
    let counts = [("", LEX_LEAVES * LEX_ROWS + 2), (late.as_str(), 1)];
    for (filter, count) in counts {
        let direct = fold(leaves.addrs.clone(), filter).await.unwrap();
        assert_eq!(direct.matched, count as u64, "{filter}");
        for (tree, tops) in relay_trees(&leaves.addrs).await {
            assert_eq!(fold(tops, filter).await.expect(tree), direct, "{tree}");
        }
    }
}

/// A preview says which ids no shard has room for. A relay that lists its
/// children in another order than their rows has room for all of theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn previews_through_relays_route_every_row() {
    let leaves = lexical_leaves(&[true; LEX_LEAVES]).await;
    let rows = (LEX_LEAVES * LEX_ROWS) as u64;
    let preview = |children: Vec<String>| {
        let coordinator = CoordinatorServiceImpl::new(children);
        let request = PreviewDocumentsRequest {
            doc_ids: (0..=rows).collect(),
            ..Default::default()
        };
        async move {
            let answer = coordinator
                .preview_documents(tonic::Request::new(request))
                .await;
            let answer = answer.unwrap().into_inner();
            let mut texts: Vec<_> = answer
                .documents
                .into_iter()
                .map(|it| (it.doc_id, it.snippet))
                .collect();
            texts.sort();
            (texts, answer.unrouted)
        }
    };
    let direct = preview(leaves.addrs.clone()).await;
    assert_eq!((direct.0.len() as u64, &direct.1), (rows, &vec![rows]));
    for (tree, tops) in relay_trees(&leaves.addrs).await {
        assert_eq!(preview(tops).await, direct, "{tree}");
    }
}
