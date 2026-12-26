//! A score blend reads every row that ties the end of a clustered vector leg.

use super::clustered_loss::clustered_service;
use super::*;
use pipestream_search::clustered_turbovec::ClusteredTurboVecBackend;
use pipestream_search::pb::HybridSearchResponse;

/// The same provider asked over a socket of its own.
async fn external_backend() -> ClusteredTurboVecBackend {
    let service = clustered_service().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service.into_server())
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    ClusteredTurboVecBackend::external(&address, pipestream_search::MAX_MESSAGE_BYTES).unwrap()
}

async fn blend(coordinator: &CoordinatorServiceImpl) -> HybridSearchResponse {
    let request = HybridSearchRequest {
        field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        request_id: "clustered-leg-ties".into(),
        text: "6".into(),
        vector: vec![0.0; DIM],
        k: 1,
        legs: Some(HybridLegOptions {
            fusion_mode: FusionMode::ScoreBlend as i32,
            leg_k: 1,
            vector_weight: Some(1.0),
            bm25_weight: Some(1.0),
            ..Default::default()
        }),
        ..Default::default()
    };
    let response = coordinator.hybrid_search(Request::new(request)).await;
    response.unwrap().into_inner()
}

/// Every row scores the same for a zero vector, so `leg_k` 1 cuts the vector
/// leg inside one tie of the whole corpus. Row 6 is in that tie and is the
/// only lexical hit: a leg that ended at its first row would answer row 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blend_keeps_every_tie_of_the_clustered_leg() {
    let fleet = FaultyFleet::start().await;
    let want = blend(&fleet.coordinator()).await;
    let hit = &want.hits[0];
    assert_eq!(
        (hit.doc_id, hit.vector_rank, hit.bm25_rank),
        (6, Some(1), Some(1))
    );
    let in_process = ClusteredTurboVecBackend::in_process(clustered_service().await);
    for (transport, backend) in [
        ("in-process", in_process),
        ("external", external_backend().await),
    ] {
        let clustered = fleet.coordinator().with_clustered_turbovec(
            backend,
            "vector",
            pipestream_search::harness::embedding(pipestream_search::harness::TEST_MODEL, DIM),
        );
        let got = blend(&clustered).await;
        assert_eq!(got.hits, want.hits, "{transport}");
    }
}
