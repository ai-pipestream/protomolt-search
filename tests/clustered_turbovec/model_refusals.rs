//! The model check on clustered reads: no shard sees a clustered read, so
//! the product coordinator compares the query vector's model with the
//! collection's embedding itself.

use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::pb::search_service_server::SearchService;
use pipestream_search::pb::{FusionMode, HybridLegOptions, HybridSearchRequest, SearchRequest};
use tonic::Request;

use super::K;

/// The refusal of a clustered read whose `model` is not the collection's:
/// FAILED_PRECONDITION naming both models for a different one, and
/// INVALID_ARGUMENT naming the field for a missing one.
fn assert_model_refused(transport: &str, what: &str, model: &str, status: tonic::Status) {
    let named = |text: &str| status.message().contains(text);
    if model.is_empty() {
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "{transport} {what}: {status}"
        );
        assert!(named("embedding_model"), "{transport} {what}: {status}");
    } else {
        assert_eq!(
            status.code(),
            tonic::Code::FailedPrecondition,
            "{transport} {what}: {status}"
        );
        assert!(
            named(model)
                && named(pipestream_search::harness::TEST_MODEL)
                && named("clustered collection"),
            "{transport} {what}: {status}"
        );
    }
}

/// A clustered read naming another model, or none, is refused on Search,
/// every hybrid fusion (Decomposed seeds through the vector rescore) and
/// the dense boost alike.
pub(super) async fn refuses_other_models(
    transport: &str,
    coordinator: &CoordinatorServiceImpl,
    search: SearchRequest,
    query: &[f32],
) {
    for model in ["some-other-model", ""] {
        let mut search = search.clone();
        search.embedding_model = model.into();
        let status = SearchService::search(coordinator, Request::new(search))
            .await
            .unwrap_err();
        assert_model_refused(transport, "Search", model, status);
        for mode in [
            FusionMode::GlobalRank,
            FusionMode::TwoLevel,
            FusionMode::Cascade,
            FusionMode::ScoreBlend,
            FusionMode::Decomposed,
        ] {
            let hybrid = HybridSearchRequest {
                field: "vector".into(),
                embedding_model: model.into(),
                request_id: format!("clustered-wrong-model-{mode:?}"),
                text: "opinion".to_string(),
                vector: query.to_vec(),
                k: 9,
                legs: Some(HybridLegOptions {
                    fusion_mode: mode as i32,
                    leg_k: K as u32,
                    vector_weight: Some(1.0),
                    bm25_weight: Some(1.0),
                    rrf_k: K as f32,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let status = SearchService::hybrid_search(coordinator, Request::new(hybrid))
                .await
                .unwrap_err();
            assert_model_refused(transport, &format!("HybridSearch {mode:?}"), model, status);
        }
        let status = coordinator
            .dense_signal(query, &[0, 1], "vector", model)
            .await
            .unwrap_err();
        assert_model_refused(transport, "dense boost", model, status);
    }
}
