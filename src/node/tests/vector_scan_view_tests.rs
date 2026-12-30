//! Coalesced vector scan authority and the parent-map cache.

use super::*;

/// A top-10 scan of the constant vector under `context`, with no filters,
/// floor exchange, or patience options.
fn scan_job(
    field: &str,
    context: crate::pb::VectorReadContext,
    ready_tx: mpsc::Sender<Result<SearchShardResponse, Status>>,
    done: tokio::sync::oneshot::Sender<Result<ScanOutcome, Status>>,
) -> ScanJob {
    ScanJob {
        vector_field: field.into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        read_context: Some(context),
        as_of: (None, 0),
        ready_tx,
        vector: vec![0.25; 16],
        k: 10,
        tie_complete: false,
        geo_filters: vec![],
        geo_regions: vec![],
        filter: None,
        enumerate_max_rows: None,
        filter_strategy: 0,
        enumerate_all: false,
        staged_selection: false,
        patience_saturation_ppm: None,
        patience_hops: None,
        floor_prune: None,
        floor_k: None,
        floor_share_ppm: None,
        floor_greediness_ppm: None,
        floor_clamp_min: None,
        prune_floor: None,
        rows_since: Vec::new(),
        max_opportunistic_hops: None,
        shard_beam: None,
        include_rerank_candidate: false,
        external: Box::new(|| None),
        publish: Box::new(|_| false),
        done,
    }
}

#[test]
fn one_coalesced_pass_keeps_each_jobs_authority_and_rejects_only_the_bad_job() {
    let mut store = crate::postings::Bm25Store::new()
        .with_columns(crate::postings::ColumnKind::Facet, &["audience"]);
    for (row, audience) in ["public", "private"].into_iter().enumerate() {
        store.add_document(
            row as u32,
            "word".into(),
            crate::postings::AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1),
        );
        store.set_facet(0, row as u32, audience);
    }
    let mut index =
        crate::vector::VectorIndex::create(crate::vector::EMBEDDED_TURBOVEC, 16, 4).unwrap();
    index.add(&[0.25; 48], 16).unwrap(); // final row has no document metadata
    let node = NodeServiceImpl::new(
        Some(index),
        crate::harness::stated_embedding(crate::harness::TEST_MODEL, 16),
    )
    .with_bm25(Some(Bm25Shard::Building(store)));
    let mut jobs = Vec::new();
    let mut outputs = Vec::new();
    for (field, predicate, expected) in [
        ("unbound", "audience == 'public'", None),
        ("vector", "audience == 'public'", Some(vec![0])),
        ("vector", "audience == 'private'", Some(vec![1])),
        ("vector", "!has(audience)", Some(vec![])),
    ] {
        let context = crate::pb::VectorReadContext {
            visibility: Some(crate::pb::DocumentVisibility {
                filter: crate::cel::compile_filter(predicate).unwrap(),
            }),
            ..Default::default()
        };
        let scope = crate::visibility::VisibilityScope::new(context.visibility.as_ref()).unwrap();
        let (ready_tx, ready_rx) = mpsc::channel(4);
        let (done, outcome) = tokio::sync::oneshot::channel();
        jobs.push(scan_job(field, context, ready_tx, done));
        outputs.push((scope, expected, ready_rx, outcome));
    }
    run_scan_batch(&node.state, 1, true, jobs);
    for (scope, expected, mut ready, outcome) in outputs {
        let result = outcome.blocking_recv().unwrap();
        if let Some(expected) = expected {
            let search_shard_response::Payload::ReadReady(receipt) =
                ready.blocking_recv().unwrap().unwrap().payload.unwrap()
            else {
                panic!("missing read receipt")
            };
            scope
                .validate_echo(
                    &receipt.visibility_fingerprint,
                    &receipt.visibility_columns_known,
                )
                .unwrap();
            assert_eq!(receipt.visibility_columns_known, vec![true]);
            assert_eq!(
                result
                    .unwrap()
                    .hits
                    .into_iter()
                    .map(|hit| hit.slot)
                    .collect::<Vec<_>>(),
                expected
            );
        } else {
            assert_eq!(
                result.err().unwrap().code(),
                tonic::Code::FailedPrecondition
            );
            assert!(ready.blocking_recv().is_none());
        }
    }
}
#[test]
fn kept_parents_do_not_outlive_the_rows_they_were_read_from() {
    fn store(parent: u64) -> Bm25Shard {
        let mut store = crate::postings::Bm25Store::new();
        store.add_document_with_lineage(
            0,
            "word".into(),
            crate::postings::AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1),
            Some(crate::postings::DocLineage {
                parent_id: parent,
                group_id: 0,
                span_start: 0,
                span_end: 4,
            }),
        );
        Bm25Shard::Building(store)
    }
    let node = NodeServiceImpl::new(None, Default::default()).with_bm25(Some(store(10)));
    let parents = |node: &NodeServiceImpl| read_shard(&node.state).parent_map(100, 1).unwrap();
    assert_eq!(parents(&node).rows.as_slice(), &[10]);
    let kept = parents(&node);
    assert!(Arc::ptr_eq(&kept.rows, &parents(&node).rows));
    let node = node.with_bm25(Some(store(20)));
    assert_eq!(parents(&node).rows.as_slice(), &[20]);
}

/// Rows added since the parents were kept are read anew, and one whose
/// document came after its vector gets the parent the document names.
#[test]
fn kept_parents_grow_with_the_shard() {
    let own = |slot: u64| 1 << 63 | (100 + slot);
    let document = |store: &mut crate::postings::Bm25Store, slot: u32, parent_id: u64| {
        store.add_document_with_lineage(
            slot,
            "word".into(),
            crate::postings::AnalyzedDoc::body(vec![("word".into(), 1, vec![(0, 4)])], 1),
            Some(crate::postings::DocLineage {
                parent_id,
                group_id: 0,
                span_start: 0,
                span_end: 4,
            }),
        );
    };
    let mut store = crate::postings::Bm25Store::new();
    document(&mut store, 0, 10);
    let node =
        NodeServiceImpl::new(None, Default::default()).with_bm25(Some(Bm25Shard::Building(store)));
    let mut guard = write_shard(&node.state);
    let first = guard.parent_map(100, 2).unwrap();
    assert_eq!(first.rows.as_slice(), &[10, own(1)]);
    let Some(Bm25Shard::Building(store)) = guard.bm25.as_mut() else {
        unreachable!("the shard is being built");
    };
    document(store, 1, 11);
    document(store, 2, 12);
    let grown = guard.parent_map(100, 4).unwrap();
    assert_eq!(grown.rows.as_slice(), &[10, 11, 12, own(3)]);
    assert_eq!(guard.parent_map(100, 1).unwrap().rows.as_slice(), &[10]);
    let again = guard.parent_map(100, 4).unwrap();
    assert!(Arc::ptr_eq(&grown.rows, &again.rows), "the longer is kept");
}
