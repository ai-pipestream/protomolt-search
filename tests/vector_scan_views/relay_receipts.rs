//! Scoped read receipts on every read route, at a node and through relays.

use super::*;

/// Both rescoring routes.
async fn both_rescores_are_scoped(
    fixture: &Fixture,
    client: &mut NodeServiceClient<Channel>,
    stats: &TermStatsResponse,
) {
    let visibility = fixture.context.visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let native = client
        .vector_rescore(VectorRescoreRequest {
            vector: fixture.vector.clone(),
            candidate_ids: vec![100, 101, 102, 103],
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            visibility: visibility.clone(),
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        native.hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
        [100]
    );
    assert_eq!(native.vector_binding.as_ref(), Some(&fixture.binding));
    assert_eq!(native.stats_epoch, stats.stats_epoch);
    assert_eq!(native.stats_incarnation, stats.stats_incarnation);
    scope
        .validate_echo(
            &native.visibility_fingerprint,
            &native.visibility_columns_known,
        )
        .unwrap();
    let exact = client
        .exact_vector_rescore(ExactVectorRescoreRequest {
            vector: fixture.vector.clone(),
            candidate_ids: vec![100, 101, 102, 103],
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            visibility: visibility.clone(),
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation.clone(),
            max_logical_bytes: 64,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        exact.hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
        [100]
    );
    assert_eq!(exact.logical_bytes, 64);
    assert_eq!(exact.vector_binding.as_ref(), Some(&fixture.binding));
    assert_eq!(exact.stats_epoch, stats.stats_epoch);
    scope
        .validate_echo(
            &exact.visibility_fingerprint,
            &exact.visibility_columns_known,
        )
        .unwrap();
}

/// The dense, lexical and filter bitmaps.
async fn every_bitmap_is_scoped(
    fixture: &Fixture,
    client: &mut NodeServiceClient<Channel>,
    stats: &TermStatsResponse,
) {
    let visibility = fixture.context.visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let dense = client
        .resolve_vector_bitmap(VectorBitmapRequest {
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            visibility: visibility.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(dense.base_label, 100);
    assert_eq!(dense.bits, [1]);
    assert_eq!(dense.vector_binding.as_ref(), Some(&fixture.binding));
    assert_eq!(dense.stats_epoch, stats.stats_epoch);
    scope
        .validate_echo(
            &dense.visibility_fingerprint,
            &dense.visibility_columns_known,
        )
        .unwrap();
    let lexical = client
        .resolve_lexical_bitmap(LexicalBitmapRequest {
            terms: vec!["word".into()],
            visibility: visibility.clone(),
            analysis_fingerprint: pipestream_search::analyzer::analysis_fingerprint(Some(
                &body_spec(),
            )),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(lexical.bits, [1]);
    assert_eq!(lexical.stats_epoch, stats.stats_epoch);
    scope
        .validate_echo(
            &lexical.visibility_fingerprint,
            &lexical.visibility_columns_known,
        )
        .unwrap();
    let filtered = client
        .resolve_filter_bitmap(FilterBitmapRequest {
            visibility: visibility.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(filtered.bits, [1]);
    assert_eq!(filtered.stats_epoch, stats.stats_epoch);
    scope
        .validate_echo(
            &filtered.visibility_fingerprint,
            &filtered.visibility_columns_known,
        )
        .unwrap();
}

/// Prefix expansion and suggestion.
async fn both_dictionaries_are_scoped(fixture: &Fixture, client: &mut NodeServiceClient<Channel>) {
    let visibility = fixture.context.visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let prefix = client
        .expand_term_prefix(ExpandTermPrefixRequest {
            field: "body".into(),
            prefix: "wo".into(),
            cap: 10,
            visibility: visibility.clone(),
            as_of: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(prefix.terms, ["word"]);
    scope
        .validate_echo(
            &prefix.visibility_fingerprint,
            &prefix.visibility_columns_known,
        )
        .unwrap();
    let suggest = client
        .suggest_terms(SuggestTermsRequest {
            field: "body".into(),
            prefix: "wo".into(),
            visibility: visibility.clone(),
            max_scan: 100,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(suggest.entries.len(), 1);
    assert_eq!(suggest.entries[0].df, 1);
    scope
        .validate_echo(
            &suggest.visibility_fingerprint,
            &suggest.visibility_columns_known,
        )
        .unwrap();
}

/// The boolean route.
async fn a_boolean_plan_is_scoped(
    fixture: &Fixture,
    client: &mut NodeServiceClient<Channel>,
    stats: &TermStatsResponse,
) {
    let visibility = fixture.context.visibility.clone();
    let scope = VisibilityScope::new(visibility.as_ref()).unwrap();
    let boolean = client
        .evaluate_boolean(BooleanShardRequest {
            root: Some(BooleanPlanGroup {
                must: vec![BooleanPlanNode {
                    node: Some(boolean_plan_node::Node::Leaf(0)),
                }],
                ..Default::default()
            }),
            leaves: vec![BooleanPlanLeaf {
                leaf: Some(boolean_plan_leaf::Leaf::Dense(BooleanPlanDense {
                    field: "semantic".into(),
                    embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                    vector: fixture.vector.clone(),
                    exact_fp32: false,
                })),
            }],
            depth: 4,
            visibility: visibility.clone(),
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        boolean
            .candidates
            .iter()
            .map(|candidate| candidate.doc_id)
            .collect::<Vec<_>>(),
        [100]
    );
    let receipt = boolean.read_receipt.unwrap();
    assert_eq!(receipt.stats_epoch, stats.stats_epoch);
    assert_eq!(receipt.stats_incarnation, stats.stats_incarnation);
    assert_eq!(receipt.vector_binding.as_ref(), Some(&fixture.binding));
    scope
        .validate_echo(
            &receipt.visibility_fingerprint,
            &receipt.visibility_columns_known,
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_read_routes_preserve_scoped_receipts_through_two_levels() {
    let mut fixture = fixture(false).await;
    let (first, _, first_task) =
        pipestream_search::harness::start_relay(vec![fixture.address.clone()]).await;
    let (second, _, second_task) =
        pipestream_search::harness::start_relay(vec![first.clone()]).await;
    let visibility = fixture.context.visibility.clone();
    let mut last_claim = None;
    for address in [fixture.address.clone(), first, second.clone()] {
        let mut client = NodeServiceClient::connect(address).await.unwrap();
        let stats = client
            .term_stats(TermStatsRequest {
                version_only: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        both_rescores_are_scoped(&fixture, &mut client, &stats).await;
        every_bitmap_is_scoped(&fixture, &mut client, &stats).await;
        both_dictionaries_are_scoped(&fixture, &mut client).await;
        a_boolean_plan_is_scoped(&fixture, &mut client, &stats).await;
        let refused = client
            .vector_rescore(VectorRescoreRequest {
                field: "wrong".into(),
                embedding_model: pipestream_search::harness::TEST_MODEL.into(),
                vector: fixture.vector.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(refused.code(), Code::FailedPrecondition);
        last_claim = Some(stats);
    }
    fixture
        .client
        .delete_documents(DeleteDocumentsRequest {
            doc_ids: vec![100],
            ..Default::default()
        })
        .await
        .unwrap();
    let stats = last_claim.unwrap();
    let refused = NodeServiceClient::connect(second)
        .await
        .unwrap()
        .vector_rescore(VectorRescoreRequest {
            field: "semantic".into(),
            embedding_model: pipestream_search::harness::TEST_MODEL.into(),
            vector: fixture.vector.clone(),
            visibility,
            expected_stats_epoch: stats.stats_epoch,
            expected_stats_incarnation: stats.stats_incarnation,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    first_task.abort();
    second_task.abort();
}
