//! Dense execution policy qualification under document views.

use super::*;

/// One node serving the fake ANN provider, and that provider's fingerprint.
fn fake_ann_node() -> (Arc<crate::node::NodeServiceImpl>, String) {
    let node = node(0, false);
    let fingerprint = {
        let mut guard = crate::node::write_shard(&node.state);
        let index = guard.index.take().unwrap();
        let fingerprint = crate::harness::fake_ann::fingerprint_of(&index);
        guard.index = Some(crate::harness::fake_ann::fake_ann_index(index));
        fingerprint
    };
    (node, fingerprint)
}

fn view_point(band: u32, candidates: u32, recall: u32) -> crate::pb::DensePolicyPoint {
    crate::pb::DensePolicyPoint {
        k: 1,
        filter_selectivity_ppm_min: band,
        filter_selectivity_ppm_max: band,
        candidates,
        measured_recall_ppm: recall,
        mode: DenseExecutionMode::Balanced as i32,
        technique: crate::pb::DenseTechnique::HnswWalk as i32,
        selection_precision: crate::pb::DenseScorePrecision::Quantized as i32,
        output_precision: crate::pb::DenseScorePrecision::Quantized as i32,
        filter_strategy: crate::pb::DenseFilterStrategy::Speed as i32,
        shape: crate::pb::DenseExecutionShape::Unary as i32,
        approximate_p50_us: 10,
        approximate_p99_us: 20,
        exhaustive_p50_us: 100,
        exhaustive_p99_us: 200,
        ..Default::default()
    }
}

/// The fake ANN node behind a coordinator holding a policy bound to the
/// node's live corpus version.
async fn view_owner() -> (CoordinatorServiceImpl, Arc<crate::node::NodeServiceImpl>) {
    let (node, fingerprint) = fake_ann_node();
    let unbound = CoordinatorServiceImpl::with_local_nodes(vec![node.clone()]);
    let policy = crate::dense_policy::DenseExecutionPolicy::from_document(
        crate::pb::DenseExecutionPolicyDocument {
            format_version: crate::dense_policy::FORMAT_VERSION,
            policy_id: "document-view".into(),
            embedding_model: "test".into(),
            provider_backend: "fake-ann".into(),
            scoring_fingerprint: fingerprint,
            corpus_version: unbound.dense_corpus_version().await.unwrap(),
            corpus_generation: 0,
            corpus_rows: 2,
            dimensions: 16,
            measured_queries: 20,
            target_recall_ppm: 950_000,
            hardware_fingerprint: crate::dense_policy::host_fingerprint(
                &crate::dense_policy::local_host_profile(),
            ),
            host: Some(crate::dense_policy::local_host_profile()),
            points: vec![
                view_point(1_000_000, 1, 990_000),
                view_point(500_000, 2, 980_000),
            ],
        },
    )
    .unwrap();
    (unbound.with_dense_execution_policy(policy), node)
}

const VIEW_KEY: DenseRequestKey<'static> = DenseRequestKey {
    k: 1,
    candidate_depth: 0,
    filters: None,
};

#[tokio::test]
async fn auto_ann_qualifies_the_document_view_instead_of_the_unfiltered_point() {
    let (owner, _node) = view_owner().await;
    let unrestricted = owner
        .resolve_dense_execution(auto(), 16, VIEW_KEY)
        .await
        .unwrap()
        .outcome;
    assert_eq!(unrestricted.candidate_depth, 1);
    assert!(unrestricted.policy_qualified);
    let reader = owner
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic")
        .unwrap();
    let restricted = reader
        .resolve_dense_execution(auto(), 16, VIEW_KEY)
        .await
        .unwrap()
        .outcome;
    assert_eq!(
        restricted.resolved_mode,
        DenseExecutionMode::Balanced as i32
    );
    assert_eq!(restricted.filter_selectivity_ppm, 500_000);
    assert_eq!(restricted.candidate_depth, 2);
    assert_eq!(
        restricted.policy_point.unwrap().measured_recall_ppm,
        980_000
    );
    // An explicit depth from the unfiltered point cannot borrow its evidence.
    let borrowed = DenseRequestKey {
        candidate_depth: 1,
        ..VIEW_KEY
    };
    let refused = reader.resolve_dense_execution(auto(), 16, borrowed).await;
    assert_eq!(
        refused.err().unwrap().code(),
        tonic::Code::FailedPrecondition
    );
}

/// A tombstone keeps the row count but moves the shard's statistics
/// version: the policy measured before it no longer qualifies AUTO. The
/// drift is counted, and a provider without an exhaustive technique to fall
/// back to refuses by naming it.
#[tokio::test]
async fn auto_fails_closed_when_a_write_moves_the_corpus_version() {
    let (owner, node) = view_owner().await;
    let before = owner.dense_corpus_version().await.unwrap();
    node.delete_documents(Request::new(DeleteDocumentsRequest {
        doc_ids: vec![0],
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_ne!(owner.dense_corpus_version().await.unwrap(), before);
    let drifts = crate::metrics::dense_policy_drift_total();
    let refused = owner.resolve_dense_execution(auto(), 16, VIEW_KEY).await;
    let message = refused.err().unwrap().message().to_string();
    assert!(message.contains("corpus_version"), "{message}");
    assert!(crate::metrics::dense_policy_drift_total() > drifts);
}

fn auto() -> crate::dense_execution::DenseRequest {
    crate::dense_execution::DenseRequest {
        mode: DenseExecutionMode::Auto,
        precision: crate::pb::DensePrecisionRequest::Auto,
        filter_strategy: crate::pb::DenseFilterStrategy::Default,
    }
}

#[tokio::test]
async fn dense_policy_selectivity_uses_authorized_vector_membership() {
    let nodes = vec![node_rows(0, false, 4, 2)];
    let owner = CoordinatorServiceImpl::with_local_nodes(nodes.clone());
    let reader = owner
        .for_access(Some(&access("semantic", FieldAction::Use)), "bm25_search")
        .unwrap()
        .for_vector_field("semantic")
        .unwrap();
    assert_eq!(
        reader.dense_filter_selectivity(None, 2).await.unwrap(),
        500_000
    );
    assert_eq!(
        reader
            .dense_filter_selectivity(Some(&RequestFilters::default()), 2)
            .await
            .unwrap(),
        500_000
    );
    let private = RequestFilters {
        tree: crate::cel::compile_filter("audience == 'private'").unwrap(),
        ..Default::default()
    };
    // Three matching documents, but only one owns an indexed vector.
    assert_eq!(
        owner
            .dense_filter_selectivity(Some(&private), 2)
            .await
            .unwrap(),
        500_000
    );
    assert_eq!(
        owner.dense_filter_selectivity(None, 2).await.unwrap(),
        1_000_000
    );
    assert_eq!(
        reader
            .dense_filter_selectivity(Some(&private), 2)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut decision = access("semantic", FieldAction::Use);
    decision
        .field_permissions
        .as_mut()
        .unwrap()
        .grants
        .push(FieldGrant {
            field: "audience".into(),
            actions: vec![FieldAction::Use as i32],
        });
    let reader = owner
        .for_access(Some(&decision), "bm25_search")
        .unwrap()
        .for_vector_field("semantic")
        .unwrap();
    assert_eq!(
        reader
            .dense_filter_selectivity(Some(&private), 2)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        owner
            .for_vector_field("missing")
            .unwrap()
            .dense_filter_selectivity(Some(&private), 2)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_pinned_selectivity_goes_stale(&nodes, &reader).await;
}

/// A read pinned before a delete refuses; a fresh read sees the new view.
async fn assert_pinned_selectivity_goes_stale(
    nodes: &[Arc<crate::node::NodeServiceImpl>],
    reader: &CoordinatorServiceImpl,
) {
    let (pinned, _) = reader.pin_read_versions().await.unwrap();
    nodes[0]
        .delete_documents(Request::new(DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        }))
        .await
        .unwrap();
    assert_eq!(
        pinned
            .dense_filter_selectivity(None, 2)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(reader.dense_filter_selectivity(None, 2).await.unwrap(), 0);
}
