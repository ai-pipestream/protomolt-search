//! `Query` collapsed into groups and into whole documents while a shard is
//! written to, and what one shard answers of its documents as of a version.

use super::queries::{both, check, of, vectors, words};
use super::*;

fn grouped(selection: SelectionQuery, column: &str, inner_hits: u32) -> QueryRequest {
    QueryRequest {
        collapse: Some(CollapseSpec {
            column: column.into(),
            inner_hits,
            ..Default::default()
        }),
        ..of(selection)
    }
}

/// Every chunk of the best documents. The pool holds enough of them also when
/// the write's own rows, which are chunks of one, take places in it.
fn whole(selection: SelectionQuery, order: DocumentChunkOrder) -> QueryRequest {
    QueryRequest {
        selection_k: 60,
        document: Some(DocumentMode {
            max_chunks_per_document: 200,
            chunk_order: order as i32,
        }),
        ..grouped(selection, "parent_id", 0)
    }
}

pub(super) fn of_groups() -> Vec<(&'static str, QueryRequest)> {
    let by_color = QueryRequest {
        k: 2,
        ..grouped(words("row 5"), "color", 3)
    };
    let deepened = QueryRequest {
        selection_k: 0,
        ..grouped(vectors(), "parent_id", 0)
    };
    vec![
        ("text, a hit of each color", by_color),
        (
            "text, a hit of each document",
            grouped(words("row 5"), "parent_id", 2),
        ),
        ("vectors, a hit of each document", deepened),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_collapsed_query() {
    check(of_groups()).await;
}

pub(super) fn of_whole_documents() -> Vec<(&'static str, QueryRequest)> {
    use selection_score_strategy::Strategy;
    use DocumentChunkOrder::{Position, Score};
    vec![
        ("text", whole(words("row 5"), Score)),
        ("vectors, filtered", whole(filtered(vectors()), Position)),
        (
            "ranks",
            whole(both(Strategy::Rrf(Default::default())), Score),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn writes_do_not_refuse_or_change_a_query_for_whole_documents() {
    check(of_whole_documents()).await;
}

type Documents = (
    Vec<StoredDocument>,
    Vec<ResolvedParent>,
    Vec<ExpandedParent>,
);

/// What the shard's three document calls answer under `named`, of every row
/// and parent there may be.
async fn read(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
    visibility: Option<DocumentVisibility>,
) -> Result<Documents, Status> {
    let doc_ids: Vec<u64> = (0..ROWS as u64 + 20).collect();
    let (epoch, incarnation) = (named.stats_epoch, &named.stats_incarnation);
    let mut link = NodeLink::local(node.clone());
    let texts = GetDocumentsRequest {
        doc_ids: doc_ids.clone(),
        visibility: visibility.clone(),
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation.clone(),
        as_of: named.rows.clone(),
    };
    let texts = link.get_documents(texts).await?.into_inner();
    let parents = ResolveParentsRequest {
        doc_ids: doc_ids.clone(),
        visibility: visibility.clone(),
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let parents = link.resolve_parents(parents).await?.into_inner();
    let own = doc_ids.iter().map(|row| 1 << 63 | row);
    let expanded = ExpandParentsRequest {
        parent_ids: (0..40).chain([1 << 40, 1 << 41]).chain(own).collect(),
        visibility,
        filter: pipestream_search::cel::compile_filter("").unwrap(),
        max_rows_per_parent: 10,
        expected_stats_epoch: epoch,
        expected_stats_incarnation: incarnation.clone(),
        as_of: named.rows.clone(),
        ..Default::default()
    };
    let expanded = link.expand_parents(expanded).await?.into_inner();
    for answered in [texts.stats_epoch, parents.stats_epoch, expanded.stats_epoch] {
        assert_eq!(answered, epoch);
    }
    Ok((texts.documents, parents.parents, expanded.parents))
}

async fn both_views(
    node: &Arc<NodeServiceImpl>,
    named: &TermStatsResponse,
) -> Result<[Documents; 2], Status> {
    let small = DocumentVisibility {
        filter: pipestream_search::cel::compile_filter("size < 30").unwrap(),
    };
    Ok([
        read(node, named, None).await?,
        read(node, named, Some(small)).await?,
    ])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_answers_every_document_call_as_of_a_version() {
    let dir = dir::tempdir("documents-as-of");
    let node = node(0, Some(dir.as_ref())).await;
    delete(&node, vec![3, 7]).await;
    let first = version(&node).await;
    let before = both_views(&node, &first).await.unwrap();
    assert_eq!(before[0].0.len(), ROWS - 2);
    assert!(before[1].0.len() < ROWS - 2 && !before[1].0.is_empty());

    add(&node, [target(), target()].concat(), 1 << 40).await;
    assert_eq!(both_views(&node, &first).await.unwrap(), before, "added");
    delete(&node, vec![4, 5, 60]).await;
    assert_eq!(both_views(&node, &first).await.unwrap(), before, "gone");
    let second = version(&node).await;
    let now = both_views(&node, &second).await.unwrap();
    assert_eq!(now[0].1.len(), ROWS - 3);
    assert_ne!(now[0].2, before[0].2);

    let mut link = NodeLink::local(node.clone());
    link.flush(FlushRequest {}).await.unwrap();
    add(&node, target(), 1 << 41).await;
    assert_eq!(both_views(&node, &first).await.unwrap(), before, "sealed");
    assert_eq!(both_views(&node, &second).await.unwrap(), now);

    let compacted = node.clone();
    tokio::task::spawn_blocking(move || compacted.compact_shard(&CompactShardRequest::default()))
        .await
        .unwrap()
        .unwrap();
    let refused = both_views(&node, &first).await.unwrap_err();
    assert!(is_stale_stats_epoch(&refused), "{refused}");
}

/// A vector row without a document is its own parent. The next document gets the
/// row after it, which a version before that document does not hold.
#[tokio::test(flavor = "multi_thread")]
async fn a_document_behind_a_vector_without_one_joins_its_parent_only_afterwards() {
    let node = node(0, None).await;
    let mut link = NodeLink::local(node.clone());
    let vectors = AddVectorsRequest::vectors_only(target(), DIM as u32, TEST_MODEL);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([vectors]))
        .await
        .unwrap();
    let first = version(&node).await;
    let before = both_views(&node, &first).await.unwrap();
    let alone = ROWS as u64;
    let own = 1 << 63 | alone;
    let of_parent = |read: &Documents, parent| {
        let found = read.2.iter().find(|expanded| expanded.parent_id == parent);
        let rows = found.map_or(&[][..], |expanded| &expanded.rows);
        rows.iter().map(|row| row.doc_id).collect::<Vec<_>>()
    };
    assert_eq!(of_parent(&before[0], own), [alone]);
    assert_eq!(of_parent(&before[0], 0), [0, 1, 2]);
    assert_eq!(before[0].1.last().unwrap().parent_id, own);

    let document = AddDocumentsRequest {
        text: "late".into(),
        analysis: Some(body_spec()),
        lineage: Some(DocLineage::default()),
        ..Default::default()
    };
    link.add_documents(tokio_stream::iter([document]))
        .await
        .unwrap();
    assert_eq!(both_views(&node, &first).await.unwrap(), before);
    let second = version(&node).await;
    let now = read(&node, &second, None).await.unwrap();
    assert_eq!(of_parent(&now, own), [alone]);
    assert_eq!(of_parent(&now, 0), [0, 1, 2, alone + 1]);
}
