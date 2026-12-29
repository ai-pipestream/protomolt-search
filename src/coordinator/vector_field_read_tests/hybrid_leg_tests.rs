//! Scoped hybrid legs and the lexical candidate rescore round.

use super::*;
use crate::coordinator::lexical_leg::LexicalLeg;

async fn run_scoped_hybrid(
    reader: &CoordinatorServiceImpl,
    query_id: &str,
    k: u32,
    legs: HybridLegs,
) -> Result<(Vec<HybridHit>, Option<HybridDebug>), Status> {
    let req = crate::pb::HybridSearchRequest {
        field: "vector".into(),
        embedding_model: crate::harness::TEST_MODEL.into(),
        text: "word".into(),
        vector: vec![0.25; 16],
        analysis: Some(crate::analyzer::body_spec()),
        ..Default::default()
    };
    let filters = RequestFilters::default();
    let query = crate::coordinator::HybridQuery::from_request(query_id, &req, k, legs, &filters)?;
    reader.fanout_hybrid_context(query).await
}

#[tokio::test]
async fn fused_legs_admit_empty_shards_and_apply_the_document_view_to_both_lists() {
    let mut decision = access("semantic", FieldAction::Use);
    decision
        .field_permissions
        .as_mut()
        .unwrap()
        .grants
        .push(FieldGrant {
            field: "body".into(),
            actions: vec![FieldAction::Use as i32],
        });
    for mode in [FusionMode::GlobalRank, FusionMode::TwoLevel] {
        for empty_incompatible in [false, true] {
            let nodes = vec![node(0, false), node_rows(100, empty_incompatible, 0, 0)];
            let reader = CoordinatorServiceImpl::with_local_nodes(nodes)
                .with_bm25(
                    Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
                    Default::default(),
                )
                .for_access(Some(&decision), "bm25_search")
                .unwrap()
                .for_vector_field("semantic", crate::harness::TEST_MODEL)
                .unwrap();
            let result = run_scoped_hybrid(
                &reader,
                "scoped-legs",
                4,
                HybridLegs {
                    leg_k: 4,
                    vector_weight: 1.0,
                    bm25_weight: 1.0,
                    rrf_k: 60.0,
                    fusion_mode: mode,
                    normalization: fusion::Normalization::MinMax,
                    combination: fusion::Combination::Arithmetic,
                    min_vector_score: 0.0,
                },
            )
            .await;
            if empty_incompatible {
                let error = result.unwrap_err();
                assert_eq!(error.code(), tonic::Code::FailedPrecondition);
                assert!(error.message().contains("binding"), "{error}");
            } else {
                let hits = result.unwrap().0;
                assert_eq!(
                    hits.iter().map(|hit| hit.doc_id).collect::<Vec<_>>(),
                    vec![0]
                );
                assert!(hits[0].vector_rank.is_some());
                assert!(hits[0].bm25_rank.is_some());
            }
        }
    }
}

#[tokio::test]
async fn decomposed_lexical_admission_matches_a_physically_restricted_corpus() {
    let reference = CoordinatorServiceImpl::with_local_nodes(vec![
        node_rows(0, false, 1, 1),
        node_rows(100, false, 1, 1),
    ])
    .with_bm25(
        Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        Default::default(),
    )
    .for_vector_field("semantic", crate::harness::TEST_MODEL)
    .unwrap();
    let mut decision = access("semantic", FieldAction::Use);
    decision
        .field_permissions
        .as_mut()
        .unwrap()
        .grants
        .push(FieldGrant {
            field: "body".into(),
            actions: vec![FieldAction::Use as i32],
        });
    let scoped = CoordinatorServiceImpl::with_local_nodes(vec![
        node_rows_with_private_terms(0, false, 2, 2, 100),
        node_rows_with_private_terms(100, false, 2, 2, 100),
    ])
    .with_bm25(
        Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
        Default::default(),
    )
    .for_access(Some(&decision), "bm25_search")
    .unwrap()
    .for_vector_field("semantic", crate::harness::TEST_MODEL)
    .unwrap();
    let legs = HybridLegs {
        leg_k: 1,
        vector_weight: 1.0,
        bm25_weight: 1.0,
        rrf_k: 60.0,
        fusion_mode: FusionMode::Decomposed,
        normalization: fusion::Normalization::MinMax,
        combination: fusion::Combination::Arithmetic,
        min_vector_score: 0.0,
    };
    let expected = run_scoped_hybrid(&reference, "restricted", 1, legs)
        .await
        .unwrap()
        .0;
    let actual = run_scoped_hybrid(&scoped, "scoped", 1, legs)
        .await
        .unwrap()
        .0;
    assert_eq!(expected[0].bm25_rank, Some(1));
    assert_eq!(actual, expected);
}

/// A restricted search has pinned its versions before it reads statistics.
/// Those count the pinned rows, whatever is written in between, and both legs
/// read them.
#[tokio::test]
async fn a_write_between_the_pin_and_the_statistics_refuses_no_restricted_hybrid() {
    for mode in [
        FusionMode::GlobalRank,
        FusionMode::TwoLevel,
        FusionMode::Decomposed,
    ] {
        let mut decision = access("semantic", FieldAction::Use);
        let fields = decision.field_permissions.as_mut().unwrap();
        fields.grants.push(FieldGrant {
            field: "body".into(),
            actions: vec![FieldAction::Use as i32],
        });
        let nodes = vec![node(0, false), node(100, false)];
        let reader = CoordinatorServiceImpl::with_local_nodes(nodes.clone())
            .with_bm25(
                Some(crate::analyzer::NATIVE_ANALYSIS_BACKEND.into()),
                Default::default(),
            )
            .for_access(Some(&decision), "bm25_search")
            .unwrap()
            .for_vector_field("semantic", crate::harness::TEST_MODEL)
            .unwrap();
        let legs = HybridLegs {
            leg_k: 4,
            vector_weight: 1.0,
            bm25_weight: 1.0,
            rrf_k: 60.0,
            fusion_mode: mode,
            normalization: fusion::Normalization::MinMax,
            combination: fusion::Combination::Arithmetic,
            min_vector_score: 0.0,
        };
        let (pinned, _) = reader.pin_read_versions().await.unwrap();
        let before = run_scoped_hybrid(&pinned, "before", 4, legs).await;
        let before = before.unwrap().0;
        pinned.invalidate_stats();
        let delete = DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        };
        nodes[0]
            .delete_documents(Request::new(delete))
            .await
            .unwrap();
        let hits = run_scoped_hybrid(&pinned, "pinned", 4, legs).await;
        let hits = hits.unwrap_or_else(|error| panic!("{mode:?}: {error}")).0;
        assert_eq!(hits, before, "{mode:?}");
        let mut rows: Vec<_> = hits.iter().map(|hit| hit.doc_id).collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![0, 100], "{mode:?}");
    }
}

#[tokio::test]
async fn lexical_candidate_round_enforces_views_fields_and_empty_read_versions() {
    let nodes = vec![node(0, false), node(100, false)];
    let owner = CoordinatorServiceImpl::with_local_nodes(nodes.clone());
    let reader = owner
        .for_access(Some(&access("body", FieldAction::Use)), "bm25_search")
        .unwrap();
    let terms = vec!["word".into()];
    let (global, claims) = reader.body_stats(&terms, false).await.unwrap();
    let lexical = LexicalLeg::body(terms, 0, global);
    let (scores, debug) = reader
        .bm25_rescore_round(
            &lexical,
            &claims,
            &HashMap::from([(0, vec![0, 1, 0]), (1, vec![100, 101])]),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        scores
            .keys()
            .copied()
            .collect::<std::collections::BTreeSet<_>>(),
        [0, 100].into_iter().collect()
    );
    assert_eq!(debug.len(), 2);
    assert!(debug.values().all(|(_, hits)| *hits == 1));
    let (scores, debug) = reader
        .bm25_rescore_round(&lexical, &claims, &HashMap::new(), &[])
        .await
        .unwrap();
    assert!(scores.is_empty());
    assert_eq!(
        debug.len(),
        2,
        "empty owners must acknowledge the authority view"
    );
    let denied = owner
        .for_access(Some(&access("body", FieldAction::Disclose)), "bm25_search")
        .unwrap();
    assert_eq!(
        denied
            .bm25_rescore_round(&lexical, &claims, &HashMap::new(), &[])
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_stage_column_denied(&reader, &lexical, &claims).await;
    nodes[0]
        .delete_documents(Request::new(DeleteDocumentsRequest {
            doc_ids: vec![0],
            ..Default::default()
        }))
        .await
        .unwrap();
    let pool = HashMap::from([(0, vec![0])]);
    let named = reader.bm25_rescore_round(&lexical, &claims, &pool, &[]);
    assert_eq!(named.await.unwrap().0.len(), 1, "the rows the claims name");
    let claims: Vec<_> = claims.into_iter().map(StatsClaim::enforced).collect();
    let none = HashMap::new();
    let refused = reader.bm25_rescore_round(&lexical, &claims, &none, &[]);
    let refused = refused.await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
}

/// A score stage over a column the caller cannot use is refused.
async fn assert_stage_column_denied(
    reader: &CoordinatorServiceImpl,
    lexical: &LexicalLeg,
    claims: &[crate::stats_identity::StatsClaim],
) {
    assert_eq!(
        reader
            .bm25_rescore_round(
                lexical,
                claims,
                &HashMap::new(),
                &[ScoreStage {
                    column: "audience".into(),
                    op: ScoreOp::AddLinear as i32,
                    ..Default::default()
                },]
            )
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}
