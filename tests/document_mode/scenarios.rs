//! Document mode against the uncollapsed oracle: dense and lexical
//! leaves, both chunk orders, filters, deletes and the size cap.

use super::*;
use pipestream_search::pb::{
    node_service_client::NodeServiceClient, selection_query, CompositeSearchStrategy,
    DeleteDocumentsRequest, FilterQuery, SelectionOperator,
};

/// Checks `response` against the oracle built from `every`: document
/// order, every admitted chunk, bitwise scores, pool flags and ranks.
fn check_documents(
    response: &QueryResponse,
    every: &[QueryHit],
    k: usize,
    admitted: impl Fn(usize) -> bool,
) {
    let expected = oracle(every, admitted);
    let scores = scores_by_row(every);
    assert_eq!(response.groups.len(), k.min(expected.len()));
    assert_eq!(response.hits.len(), response.groups.len());
    for ((group, (key, rows)), rep) in response.groups.iter().zip(&expected).zip(&response.hits) {
        assert_eq!(group_key(group), *key);
        assert!(group.complete);
        assert!(
            group.pool_missed_best_chunk == Some(false),
            "an exact selection misses nothing"
        );
        assert_eq!(group.document_chunks as usize, rows.len());
        assert_eq!(
            group.best_chunk_score.map(f32::to_bits),
            Some(rep.score.to_bits())
        );
        let mut listed: Vec<usize> = group.hits.iter().map(|h| h.doc_id as usize).collect();
        listed.sort_unstable();
        assert_eq!(&listed, rows, "every chunk of document {key}");
        assert_eq!(
            group.hits[0].doc_id, rep.doc_id,
            "the best chunk leads in score order"
        );
        for (i, hit) in group.hits.iter().enumerate() {
            assert_eq!(hit.rank as usize, i + 1);
            match scores.get(&hit.doc_id) {
                Some(score) => {
                    assert_eq!(hit.score.to_bits(), score.to_bits(), "row {}", hit.doc_id)
                }
                None => {
                    assert_eq!(hit.score, 0.0);
                    assert!(hit.signals.is_empty() && !hit.in_pool);
                }
            }
        }
        assert!(group.hits.iter().any(|h| h.in_pool));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dense_documents_carry_every_chunk_with_the_scores_a_full_search_gives() {
    let fleet = start_fleet().await;
    let every = every_score(&fleet, dense_leaf(&fleet.qvec)).await;
    assert_eq!(every.len(), ROWS);
    for k in [1usize, 3, 10] {
        let response = query(
            &fleet.coordinator,
            QueryRequest {
                k: k as u32,
                selection: Some(dense_leaf(&fleet.qvec)),
                collapse: parent_collapse(),
                document: document_mode(16, DocumentChunkOrder::Score),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(response.executed, "search+collapse");
        check_documents(&response, &every, k, |_| true);
        for group in &response.groups {
            let scores: Vec<f32> = group.hits.iter().map(|h| h.score).collect();
            assert!(scores.windows(2).all(|w| w[0] >= w[1]), "{scores:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn position_order_lists_chunks_in_reading_order() {
    let fleet = start_fleet().await;
    let response = query(
        &fleet.coordinator,
        QueryRequest {
            k: 10,
            selection: Some(dense_leaf(&fleet.qvec)),
            collapse: parent_collapse(),
            document: document_mode(16, DocumentChunkOrder::Position),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        response.groups.len(),
        10,
        "eight documents and two unlined rows"
    );
    for group in &response.groups {
        let spans: Vec<u32> = group
            .hits
            .iter()
            .map(|h| parent_of(h.doc_id as usize).map_or(0, |_| span_of(h.doc_id as usize)))
            .collect();
        assert!(spans.windows(2).all(|w| w[0] < w[1]), "{spans:?}");
    }
    let unlined: Vec<&QueryGroup> = response
        .groups
        .iter()
        .filter(|g| group_key(g) & (1 << 63) != 0)
        .collect();
    assert_eq!(unlined.len(), 2);
    assert!(unlined
        .iter()
        .all(|g| g.hits.len() == 1 && g.document_chunks == 1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lexical_documents_list_chunks_without_the_term_after_the_scored_ones() {
    let fleet = start_fleet().await;
    let every = every_score(&fleet, lexical_leaf("zebra")).await;
    assert!(every.len() < ROWS, "some chunks have no zebra");
    let response = query(
        &fleet.coordinator,
        QueryRequest {
            k: 3,
            selection: Some(lexical_leaf("zebra")),
            collapse: parent_collapse(),
            document: document_mode(16, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    check_documents(&response, &every, 3, |_| true);
    let scored = scores_by_row(&every);
    for group in &response.groups {
        let first_unscored = group
            .hits
            .iter()
            .position(|h| !scored.contains_key(&h.doc_id));
        if let Some(cut) = first_unscored {
            assert!(group.hits[cut..]
                .iter()
                .all(|h| !scored.contains_key(&h.doc_id)));
        }
    }
    assert!(
        response
            .groups
            .iter()
            .any(|g| g.hits.iter().any(|h| !scored.contains_key(&h.doc_id))),
        "the fixture gives some selected document a chunk without the term"
    );
}

pub(super) fn filtered(vector: &[f32], cel: &str) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: SelectionOperator::And as i32,
            clauses: vec![
                dense_leaf(vector),
                SelectionQuery {
                    node: Some(selection_query::Node::Filter(FilterQuery {
                        id: "f".into(),
                        predicate: Some(pipestream_search::pb::filter_query::Predicate::Cel(
                            cel.into(),
                        )),
                    })),
                },
            ],
            scoring: None,
        })),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_selections_filter_admits_only_matching_chunks_of_each_document() {
    let fleet = start_fleet().await;
    let every = every_score(&fleet, filtered(&fleet.qvec, "year >= 12")).await;
    assert_eq!(every.len(), ROWS - 12);
    let response = query(
        &fleet.coordinator,
        QueryRequest {
            k: 4,
            selection: Some(filtered(&fleet.qvec, "year >= 12")),
            collapse: parent_collapse(),
            document: document_mode(16, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    check_documents(&response, &every, 4, |row| row >= 12);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deleted_chunk_leaves_its_document() {
    let fleet = start_fleet().await;
    let before = every_score(&fleet, dense_leaf(&fleet.qvec)).await;
    let top = key_of(before[0].doc_id as usize);
    let victim = (0..ROWS)
        .rev()
        .find(|&r| key_of(r) == top && r != before[0].doc_id as usize)
        .expect("the top document has two chunks");
    let shard = victim / SHARD_ROWS;
    NodeServiceClient::connect(fleet.addrs[shard].clone())
        .await
        .unwrap()
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![victim as u64],
            expected_wal_generation: None,
        })
        .await
        .unwrap();
    let every = every_score(&fleet, dense_leaf(&fleet.qvec)).await;
    let response = query(
        &fleet.coordinator,
        QueryRequest {
            k: 2,
            selection: Some(dense_leaf(&fleet.qvec)),
            collapse: parent_collapse(),
            document: document_mode(16, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    check_documents(&response, &every, 2, |row| row != victim);
    assert!(response.groups[0]
        .hits
        .iter()
        .all(|h| h.doc_id as usize != victim));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_document_over_the_cap_refuses_by_name_and_is_never_cut() {
    let fleet = start_fleet().await;
    let every = every_score(&fleet, dense_leaf(&fleet.qvec)).await;
    let (key, rows) = oracle(&every, |_| true).remove(0);
    assert!(rows.len() > 2, "the top document spans several shards");
    let result = query(
        &fleet.coordinator,
        QueryRequest {
            k: 1,
            selection: Some(dense_leaf(&fleet.qvec)),
            collapse: parent_collapse(),
            document: document_mode(rows.len() as u32 - 1, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await;
    expect_refusal(
        result,
        Code::FailedPrecondition,
        &format!("parent {key} has {} admitted chunks", rows.len()),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_over_max_k_chunks_refuses_by_name_though_no_document_is() {
    let fleet = start_fleet().await;
    let every = every_score(&fleet, dense_leaf(&fleet.qvec)).await;
    let documents = oracle(&every, |_| true);
    let (first, second) = (documents[0].1.len(), documents[1].1.len());
    // Each document fits under the cap and the coordinator's max_k; the
    // two together do not.
    let max_k = first.max(second) as u32;
    assert!((first + second) as u32 > max_k);
    let coordinator = CoordinatorServiceImpl::new(fleet.addrs.clone()).with_max_k(max_k);
    let result = query(
        &coordinator,
        QueryRequest {
            k: 2,
            selection: Some(dense_leaf(&fleet.qvec)),
            collapse: parent_collapse(),
            document: document_mode(max_k, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await;
    expect_refusal(
        result,
        Code::FailedPrecondition,
        &format!(
            "the 2 documents of this page hold {} chunks, above the coordinator's max_k \
             ({max_k})",
            first + second
        ),
    );
    // One document alone under the same coordinator is served whole.
    let one = query(
        &coordinator,
        QueryRequest {
            k: 1,
            selection: Some(dense_leaf(&fleet.qvec)),
            collapse: parent_collapse(),
            document: document_mode(max_k, DocumentChunkOrder::Score),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(one.groups[0].hits.len(), first);
}
