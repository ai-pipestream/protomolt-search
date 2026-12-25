//! Document mode on a fused two-leaf selection: discovery is the plain
//! collapse of the same composite, the pool chunks keep their fused
//! scores and signals, and the chunks outside the pool carry each leg's
//! own signal but no fused score.

use super::*;
use pipestream_search::pb::{
    selection_query, selection_score_strategy, BlendScore, CascadeScore, CompositeSearchStrategy,
    DecomposedScore, RrfScore, SelectionOperator, SelectionScoreStrategy,
};

use selection_score_strategy::Strategy;

pub(super) fn composite(
    fleet: &Fleet,
    operator: SelectionOperator,
    strategy: Strategy,
) -> SelectionQuery {
    SelectionQuery {
        node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
            operator: operator as i32,
            clauses: vec![dense_leaf(&fleet.qvec), lexical_leaf("zebra")],
            scoring: Some(SelectionScoreStrategy {
                strategy: Some(strategy),
            }),
        })),
    }
}

pub(super) fn fused_strategies() -> [(&'static str, Strategy); 3] {
    [
        ("rrf", Strategy::Rrf(RrfScore::default())),
        ("blend", Strategy::ScoreBlend(BlendScore::default())),
        (
            "decomposed",
            Strategy::Decomposed(DecomposedScore::default()),
        ),
    ]
}

/// A fused pool is fixed (deepening it would change its ranking), so the
/// position test sizes it to hold every row.
const POOL: u32 = ROWS as u32;

/// The same selection collapsed without document mode, listing up to a
/// whole shard of pool chunks per group.
async fn plain_collapse(
    fleet: &Fleet,
    selection: SelectionQuery,
    k: u32,
    pool: u32,
) -> QueryResponse {
    let collapse = CollapseSpec {
        column: "parent_id".into(),
        map_key: None,
        inner_hits: SHARD_ROWS as u32,
    };
    query(
        &fleet.coordinator,
        QueryRequest {
            k,
            selection_k: pool,
            selection: Some(selection),
            collapse: Some(collapse),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

fn signal_of(hit: &QueryHit, id: &str) -> Option<u32> {
    hit.signals
        .iter()
        .find(|s| s.id == id)
        .map(|s| s.score.to_bits())
}

/// Checks one document group against the plain collapse's group and the
/// legs' own scores over every row. Returns how many chunks came from
/// outside the pool.
fn check_group(
    name: &str,
    group: &QueryGroup,
    plain: &QueryGroup,
    dense: &HashMap<u64, f32>,
    lexical: &HashMap<u64, f32>,
) -> usize {
    let key = group_key(group);
    assert_eq!(
        key,
        group_key(plain),
        "{name}: discovery is the plain collapse"
    );
    let rows: Vec<usize> = (0..ROWS).filter(|&r| key_of(r) == key).collect();
    let mut listed: Vec<usize> = group.hits.iter().map(|h| h.doc_id as usize).collect();
    listed.sort_unstable();
    assert_eq!(listed, rows, "{name}: every chunk of document {key}");
    assert!(group.complete);
    assert_eq!(group.document_chunks as usize, rows.len());
    assert_eq!(
        group.pool_missed_best_chunk, None,
        "{name}: no fused score outside"
    );
    assert_eq!(group.best_chunk_score, None, "{name}");
    let pool: Vec<&QueryHit> = group.hits.iter().filter(|h| h.in_pool).collect();
    assert_eq!(
        pool.len(),
        plain.hits.len(),
        "{name}: the pool chunks of {key}"
    );
    for (hit, expected) in pool.iter().zip(&plain.hits) {
        assert_eq!(
            hit.doc_id, expected.doc_id,
            "{name}: pool chunks lead in fused order"
        );
        assert_eq!(hit.score.to_bits(), expected.score.to_bits(), "{name}");
        assert_eq!(hit.signals, expected.signals, "{name}");
    }
    let outside: Vec<&QueryHit> = group.hits[pool.len()..].iter().collect();
    let added = outside.len();
    assert!(
        outside.iter().all(|h| !h.in_pool),
        "{name}: pool chunks come first"
    );
    assert!(
        outside.windows(2).all(|w| w[0].doc_id < w[1].doc_id),
        "{name}: chunks outside the pool follow by doc id"
    );
    for hit in outside {
        assert_eq!(hit.score, 0.0, "{name}: row {}", hit.doc_id);
        let want_dense = dense.get(&hit.doc_id).map(|s| s.to_bits());
        let want_lexical = lexical.get(&hit.doc_id).map(|s| s.to_bits());
        assert_eq!(
            signal_of(hit, "d"),
            want_dense,
            "{name}: row {}",
            hit.doc_id
        );
        assert_eq!(
            signal_of(hit, "t"),
            want_lexical,
            "{name}: row {}",
            hit.doc_id
        );
        assert_eq!(
            hit.signals.len(),
            usize::from(want_dense.is_some()) + usize::from(want_lexical.is_some())
        );
    }
    for (i, hit) in group.hits.iter().enumerate() {
        assert_eq!(hit.rank as usize, i + 1);
    }
    added
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fused_documents_list_every_chunk_with_each_legs_own_signal() {
    let fleet = start_fleet().await;
    let dense = scores_by_row(&every_score(&fleet, dense_leaf(&fleet.qvec)).await);
    let lexical = scores_by_row(&every_score(&fleet, lexical_leaf("zebra")).await);
    let mut added = 0;
    // Shallow pools, so most of each document's chunks lie outside them. In
    // the blend's pool of five, a chunk of both legs ties with one of the
    // same document that only the dense leg holds.
    for (k, pool) in [(1, 3), (2, 5), (2, 8)] {
        for (name, strategy) in fused_strategies() {
            let selection = composite(&fleet, SelectionOperator::Or, strategy);
            let plain = plain_collapse(&fleet, selection.clone(), k, pool).await;
            let response = query(
                &fleet.coordinator,
                QueryRequest {
                    k,
                    selection_k: pool,
                    selection: Some(selection),
                    collapse: parent_collapse(),
                    document: document_mode(SHARD_ROWS as u32, DocumentChunkOrder::Score),
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|status| panic!("{name}: {status:?}"));
            assert_eq!(response.groups.len(), k as usize, "{name}");
            assert_eq!(plain.groups.len(), k as usize, "{name}");
            for (group, plain) in response.groups.iter().zip(&plain.groups) {
                added += check_group(name, group, plain, &dense, &lexical);
            }
        }
    }
    assert!(added > 0, "the pools left no chunk to add");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fused_documents_in_position_order_read_in_span_order() {
    let fleet = start_fleet().await;
    let selection = composite(
        &fleet,
        SelectionOperator::Or,
        Strategy::Rrf(RrfScore::default()),
    );
    let response = query(
        &fleet.coordinator,
        QueryRequest {
            k: 2,
            selection_k: POOL,
            selection: Some(selection),
            collapse: parent_collapse(),
            document: document_mode(SHARD_ROWS as u32, DocumentChunkOrder::Position),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(response.groups.len(), 2);
    for group in &response.groups {
        let spans: Vec<(u32, u64)> = group
            .hits
            .iter()
            .map(|h| (span_of(h.doc_id as usize), h.doc_id))
            .collect();
        assert!(spans.windows(2).all(|w| w[0] < w[1]), "{spans:?}");
        assert!(group.hits.iter().any(|h| h.in_pool));
    }
}

/// A fused pool is not deepened, so one cut before it holds `k` documents
/// refuses instead of returning a short page. Only a pool that reached the
/// end of the selection serves fewer than `k`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pool_too_shallow_for_k_documents_is_refused_never_a_short_page() {
    let fleet = start_fleet().await;
    for (name, strategy) in fused_strategies() {
        let ask = |k: u32, selection_k: u32| QueryRequest {
            k,
            selection_k,
            selection: Some(composite(&fleet, SelectionOperator::Or, strategy.clone())),
            collapse: parent_collapse(),
            document: document_mode(SHARD_ROWS as u32, DocumentChunkOrder::Score),
            ..Default::default()
        };
        // Left unset, the pool is as deep as k: ten chunks of fewer
        // documents.
        for selection_k in [0, 10] {
            expect_refusal(
                query(&fleet.coordinator, ask(10, selection_k)).await,
                Code::FailedPrecondition,
                "re-run with a larger selection_k",
            );
        }
        // A pool deeper than the corpus reached the end: ten documents are
        // all there are.
        let depth = ROWS as u32 + 1;
        let all = query(&fleet.coordinator, ask(12, depth))
            .await
            .unwrap_or_else(|status| panic!("{name}: {status:?}"));
        assert_eq!(all.groups.len(), 10, "{name}");
        assert!(all.next_cursor.is_empty(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cascade_is_refused() {
    let fleet = start_fleet().await;
    let cascade = composite(
        &fleet,
        SelectionOperator::Unspecified,
        Strategy::Cascade(CascadeScore {
            gate_id: "d".into(),
        }),
    );
    expect_refusal(
        query(
            &fleet.coordinator,
            QueryRequest {
                k: 2,
                selection: Some(cascade),
                collapse: parent_collapse(),
                document: document_mode(8, DocumentChunkOrder::Score),
                ..Default::default()
            },
        )
        .await,
        Code::InvalidArgument,
        "not served on a cascade",
    );
}
