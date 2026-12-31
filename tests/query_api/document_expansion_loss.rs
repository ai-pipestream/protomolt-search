//! Document mode when a shard cannot list its chunks: the expansion reads
//! the copy the selection was pinned to, and a shard that fails it is left
//! out under the request's lost-shard policy, leaving its documents marked
//! incomplete, or fails the request when it refuses a partial answer.

use super::*;
use pipestream_search::pb::{
    BlendScore, CollapseSpec, DocumentChunkOrder, DocumentMode, QueryIssueReason, QueryStage,
    QueryStatus,
};
use tonic::Code;

/// Every document of the fleet (four, of two chunks each, two per shard).
fn documents(qvec: &[f32], allow_partial_results: Option<bool>) -> QueryRequest {
    QueryRequest {
        k: 4,
        selection: Some(dense_leaf("vec", qvec)),
        collapse: Some(CollapseSpec {
            column: "parent_id".into(),
            map_key: None,
            inner_hits: 0,
        }),
        document: Some(DocumentMode {
            max_chunks_per_document: 4,
            chunk_order: DocumentChunkOrder::Position as i32,
        }),
        allow_partial_results,
        ..Default::default()
    }
}

/// Each group's parent, completeness and listed chunks, ascending.
fn groups(response: &QueryResponse) -> Vec<(u64, bool, Vec<u64>)> {
    response
        .groups
        .iter()
        .map(|group| {
            let parent = match group.key.as_ref().and_then(|k| k.value.as_ref()) {
                Some(pipestream_search::pb::sort_value::Value::UnsignedInteger(p)) => *p,
                other => panic!("not a parent key: {other:?}"),
            };
            let mut chunks: Vec<u64> = group.hits.iter().map(|h| h.doc_id).collect();
            chunks.sort_unstable();
            assert_eq!(group.document_chunks as usize, chunks.len());
            (parent, group.complete, chunks)
        })
        .collect()
}

/// The shard holding parent `parent`'s chunks (rows `2p` and `2p + 1`).
fn shard_of(parent: u64) -> usize {
    (2 * parent) as usize / SHARD_DOCS
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_fails_expansion_leaves_its_documents_incomplete_under_a_warning() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    let well = query(&coordinator, documents(&fleet.qvec, Some(true)))
        .await
        .unwrap();
    assert_eq!(well.status, QueryStatus::Success as i32);
    let whole = groups(&well);
    assert_eq!(whole.len(), 4);
    assert!(whole
        .iter()
        .all(|(p, complete, chunks)| *complete && *chunks == vec![2 * p, 2 * p + 1]));

    fleet.faults.refuse("ExpandParents", Code::Unavailable);
    let partial = query(&coordinator, documents(&fleet.qvec, Some(true)))
        .await
        .unwrap();
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    let issue = partial
        .issues
        .iter()
        .find(|issue| issue.stage == QueryStage::DocumentExpansion as i32)
        .unwrap_or_else(|| panic!("no expansion issue in {:?}", partial.issues));
    assert_eq!(issue.shard, Some(1));
    assert_eq!(issue.target, fleet.primary);
    assert_ne!(issue.reason, QueryIssueReason::Unspecified as i32);
    // Shard 1's rows leave the answer with it, as in a selection that lost
    // it: its two documents go, and shard 0's stay, every chunk listed but
    // none able to claim it is whole.
    let expected: Vec<(u64, bool, Vec<u64>)> = whole
        .iter()
        .filter(|(parent, _, _)| shard_of(*parent) == 0)
        .map(|(parent, _, chunks)| (*parent, false, chunks.clone()))
        .collect();
    assert_eq!(expected.len(), 2);
    assert_eq!(groups(&partial), expected);
    let representatives: Vec<u64> = partial.hits.iter().map(|h| h.doc_id).collect();
    assert!(representatives.iter().all(|id| *id < SHARD_DOCS as u64));
    assert_eq!(representatives.len(), 2);
    assert!(
        partial.next_cursor.is_empty(),
        "no paging across a lost shard"
    );

    let status = query(&coordinator, documents(&fleet.qvec, Some(false)))
        .await
        .unwrap_err();
    fleet.faults.heal();
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_primary_is_read_through_its_replica_for_every_chunk() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.replicated();
    let well = query(&coordinator, documents(&fleet.qvec, Some(false)))
        .await
        .unwrap();
    let asked_before = fleet.faults.calls("ExpandParents");
    fleet.faults.take_down(Code::Unavailable);
    let failed_over = query(&coordinator, documents(&fleet.qvec, Some(false)))
        .await
        .unwrap();
    fleet.faults.heal();
    assert_eq!(failed_over.status, QueryStatus::Warn as i32);
    assert_eq!(
        groups(&failed_over),
        groups(&well),
        "the same whole documents"
    );
    assert!(groups(&failed_over)
        .iter()
        .all(|(_, complete, _)| *complete));
    assert!(failed_over
        .issues
        .iter()
        .all(|issue| issue.reason == QueryIssueReason::ReplicaFailover as i32));
    assert_eq!(
        fleet.faults.calls("ExpandParents"),
        asked_before,
        "the dead primary is not asked"
    );
    assert!(fleet.steady_calls.calls("ExpandParents") > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_lost_before_expansion_is_not_asked_and_leaves_no_document_whole() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    fleet.faults.take_down(Code::Unavailable);
    let mut request = documents(&fleet.qvec, Some(true));
    request.k = 2;
    let partial = query(&coordinator, request.clone()).await.unwrap();
    // The parent collapse alone goes on without the shard too.
    request.document = None;
    let collapsed = query(&coordinator, request).await.unwrap();
    fleet.faults.heal();
    assert_eq!(collapsed.status, QueryStatus::Warn as i32);
    let representatives = |r: &QueryResponse| r.hits.iter().map(|h| h.doc_id).collect::<Vec<_>>();
    assert_eq!(representatives(&collapsed), representatives(&partial));
    assert_eq!(partial.status, QueryStatus::Warn as i32);
    let listed = groups(&partial);
    assert_eq!(listed.len(), 2);
    for (parent, complete, chunks) in listed {
        assert_eq!(shard_of(parent), 0);
        assert!(
            !complete,
            "the lost shard may hold more of document {parent}"
        );
        assert_eq!(chunks, vec![2 * parent, 2 * parent + 1]);
    }
    assert_eq!(fleet.faults.calls("ExpandParents"), 0);
    // The loss is reported once, by the stage that met it.
    let [issue] = partial.issues.as_slice() else {
        panic!("one lost shard, reported {:?}", partial.issues);
    };
    assert_eq!(issue.shard, Some(1));
    assert_ne!(issue.stage, QueryStage::DocumentExpansion as i32);
}

/// RRF and blend go on without a shard lost in expansion; decomposed
/// scoring needs every shard, so the loss fails its document query too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fused_selection_loses_a_shard_in_expansion_unless_it_needs_every_shard() {
    use selection_score_strategy::Strategy;
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    for strategy in [
        Strategy::Rrf(RrfScore::default()),
        Strategy::ScoreBlend(BlendScore::default()),
        Strategy::Decomposed(DecomposedScore::default()),
    ] {
        let fused = |allow_partial_results| {
            let mut request = documents(&fleet.qvec, allow_partial_results);
            request.selection_k = 8;
            request.selection = Some(SelectionQuery {
                node: Some(selection_query::Node::Composite(CompositeSearchStrategy {
                    operator: SelectionOperator::Or as i32,
                    clauses: vec![dense_leaf("vec", &fleet.qvec), lexical_leaf("lex", "zebra")],
                    scoring: Some(SelectionScoreStrategy {
                        strategy: Some(strategy.clone()),
                    }),
                })),
            });
            request
        };
        let whole = groups(&query(&coordinator, fused(Some(true))).await.unwrap());
        assert!(whole.iter().any(|(parent, _, _)| shard_of(*parent) == 1));
        assert!(whole.iter().all(|(_, complete, _)| *complete));
        fleet.faults.refuse("ExpandParents", Code::Unavailable);
        let lenient = query(&coordinator, fused(Some(true))).await;
        let strict = query(&coordinator, fused(Some(false))).await.unwrap_err();
        fleet.faults.heal();
        assert_eq!(strict.code(), Code::Unavailable, "{strategy:?}");
        if matches!(strategy, Strategy::Decomposed(_)) {
            assert_eq!(lenient.unwrap_err().code(), Code::Unavailable);
            continue;
        }
        let partial = lenient.unwrap_or_else(|status| panic!("{strategy:?}: {status:?}"));
        assert_eq!(partial.status, QueryStatus::Warn as i32, "{strategy:?}");
        let [issue] = partial.issues.as_slice() else {
            panic!("{strategy:?}: one lost shard, got {:?}", partial.issues);
        };
        assert_eq!(issue.shard, Some(1));
        assert_eq!(issue.stage, QueryStage::DocumentExpansion as i32);
        let expected: Vec<(u64, bool, Vec<u64>)> = whole
            .into_iter()
            .filter(|(parent, _, _)| shard_of(*parent) == 0)
            .map(|(parent, _, chunks)| (parent, false, chunks))
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(groups(&partial), expected, "{strategy:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shard_that_fails_the_lineage_read_is_left_out_where_partial_is_accepted() {
    let fleet = FaultyFleet::start().await;
    let coordinator = fleet.coordinator();
    for in_documents in [true, false] {
        let asked = |partial| {
            let mut request = documents(&fleet.qvec, Some(partial));
            request.document = request.document.filter(|_| in_documents);
            request
        };
        fleet.faults.refuse("ResolveParents", Code::Unavailable);
        let refused = query(&coordinator, asked(false)).await.unwrap_err();
        let partial = query(&coordinator, asked(true)).await.unwrap();
        fleet.faults.heal();
        assert_eq!(refused.code(), Code::Unavailable, "{refused:?}");
        assert_eq!(partial.status, QueryStatus::Warn as i32);
        assert_eq!(partial.coverage, coverage(2, 1, 1));
        assert!(!partial.hits.is_empty());
        let mut hits = partial.hits.iter();
        assert!(hits.all(|hit| hit.doc_id < SHARD_DOCS as u64));
    }
}
