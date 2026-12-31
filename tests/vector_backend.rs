//! Conformance tests for the backend-neutral vector provisioning contract.

mod common;

use common::{embedded_backend_request, fit_calibration, start_empty_node, unit_vectors, DIM};
use pipestream_search::coordinator::CoordinatorServiceImpl;
use pipestream_search::harness::TEST_MODEL;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{
    AddVectorsRequest, BroadcastVectorBackendRequest, GetVectorBackendRequest,
    VectorQualityContract,
};
use pipestream_search::vector::EMBEDDED_TURBOVEC;
use pipestream_search::{node::NodeConfig, wal};

fn configured_request() -> pipestream_search::pb::ConfigureVectorBackendRequest {
    let sample = unit_vectors(512, DIM, 0xBACC_E001);
    let (shift, scale) = fit_calibration(DIM, 4, &sample);
    embedded_backend_request(DIM, 4, &shift, &scale)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn descriptor_and_opaque_config_round_trip_over_grpc() {
    let (addr, handle) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let request = configured_request();

    let first = client
        .configure_vector_backend(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(!first.already_configured);
    let retry = client
        .configure_vector_backend(request.clone())
        .await
        .unwrap()
        .into_inner();
    assert!(retry.already_configured);

    let report = client
        .get_vector_backend(GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    let descriptor = report.descriptor.unwrap();
    assert_eq!(descriptor.backend_kind, EMBEDDED_TURBOVEC);
    assert_eq!(descriptor.dim as usize, DIM);
    assert_eq!(descriptor.bits_per_dimension, 4);
    assert_eq!(
        descriptor.quality_contract,
        VectorQualityContract::ExhaustiveNativeScore as i32
    );
    assert!(!descriptor.scoring_fingerprint.is_empty());
    assert!(descriptor
        .capabilities
        .iter()
        .any(|c| c == "candidate_stream"));
    assert_eq!(report.config, request.config);

    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            unit_vectors(8, DIM, 0xBACC_E002),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    let error = client.configure_vector_backend(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_broadcasts_provider_config_and_reports_partial_failure() {
    let (addr_a, handle_a) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let (addr_b, handle_b) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let (addr_c, handle_c) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let occupied = NodeServiceClient::connect(addr_c.clone()).await.unwrap();
    pipestream_search::harness::add_vectors(
        &occupied,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            unit_vectors(4, DIM, 0xBACC_E003),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();

    let request = configured_request();
    let coordinator = CoordinatorServiceImpl::new(vec![addr_a, addr_b, addr_c]);
    let results = coordinator
        .fanout_vector_backend(&BroadcastVectorBackendRequest {
            collection: String::new(),
            dim: request.dim,
            config: request.config,
        })
        .await;
    assert_eq!(results.len(), 3);
    assert!(results[0].ok && !results[0].already_configured);
    assert!(results[1].ok && !results[1].already_configured);
    assert!(!results[2].ok);

    handle_a.abort();
    handle_b.abort();
    handle_c.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_batch_completes_generic_wal_provider_metadata() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("pipestream_vector_manifest_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let image = dir.join("shard.vector");
    let (addr, handle) = start_empty_node(NodeConfig {
        index_path: Some(image.clone()),
        wal: true,
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            unit_vectors(8, DIM, 0xBACC_E004),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
    client
        .flush(pipestream_search::pb::FlushRequest {})
        .await
        .unwrap();

    let (_, generation) = wal::latest_gen(&wal::wal_dir(&image))
        .unwrap()
        .expect("WAL generation");
    let manifest = wal::read_manifest(&generation).unwrap();
    let config = manifest.backend_config().unwrap();
    assert_eq!(config.backend_kind, EMBEDDED_TURBOVEC);
    assert!(!config.config_format.is_empty());
    assert!(!config.payload.is_empty());

    handle.abort();
    let _ = std::fs::remove_dir_all(dir);
}

/// Configure the node at `addr` with the pair `shift`, `scale` and add
/// `rows`.
async fn calibrate_and_load(addr: &str, shift: &[f32], scale: &[f32], rows: &[f32]) {
    let mut client = NodeServiceClient::connect(addr.to_string()).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, shift, scale,
        ))
        .await
        .unwrap();
    pipestream_search::harness::add_vectors(
        &client,
        tokio_stream::iter(vec![AddVectorsRequest::vectors_only(
            rows.to_vec(),
            DIM as u32,
            TEST_MODEL,
        )]),
    )
    .await
    .unwrap();
}

fn health_request() -> tonic::Request<pipestream_search::pb::ClusterHealthRequest> {
    tonic::Request::new(pipestream_search::pb::ClusterHealthRequest {
        ..Default::default()
    })
}

/// A fleet calibrated two ways refuses the search before a shard is asked,
/// names both shards in health, and takes no routed ingest.
async fn check_two_ways_refused(
    mixed: &CoordinatorServiceImpl,
    query: pipestream_search::pb::SearchRequest,
) {
    use pipestream_search::pb::search_service_server::SearchService;
    use pipestream_search::pb::RoutedMappedBind;
    use tonic::Request;

    let error = SearchService::search(mixed, Request::new(query))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        error.message().contains("provider preflight")
            && error.message().contains("scores")
            && error.message().contains("shard 0")
            && error.message().contains("shard 1"),
        "{}",
        error.message()
    );
    let health = SearchService::cluster_health(mixed, health_request())
        .await
        .unwrap()
        .into_inner();
    assert!(
        health.provider_mismatch.contains("shard 0")
            && health.provider_mismatch.contains("shard 1")
            && health.provider_mismatch.contains(EMBEDDED_TURBOVEC),
        "{}",
        health.provider_mismatch
    );
    let ingest = mixed
        .routed_ingest_mapped_bound(
            RoutedMappedBind {
                collection: String::new(),
                required_topology_generation: 1,
                bind: None,
            },
            tokio_stream::empty(),
        )
        .await
        .unwrap_err();
    assert_eq!(ingest.code(), tonic::Code::FailedPrecondition);
    assert!(
        ingest.message().contains("provider preflight"),
        "{}",
        ingest.message()
    );
}

/// Two shards calibrated two ways score in two spaces: Search refuses
/// before a shard is asked, ClusterHealth names the split, and routed
/// ingest takes no rows (docs/mmap-vectors.md). The same shards
/// calibrated one way serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fleet_calibrated_two_ways_is_refused_before_a_shard_is_asked() {
    use pipestream_search::pb::search_service_server::SearchService;
    use pipestream_search::pb::SearchRequest;
    use tonic::Request;

    let (addr_a, handle_a) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let (addr_b, handle_b) = start_empty_node(pipestream_search::harness::stated_embedding(
        TEST_MODEL, DIM,
    ))
    .await;
    let (addr_c, handle_c) = start_empty_node(NodeConfig {
        slot_offset: 1_000,
        ..pipestream_search::harness::stated_embedding(TEST_MODEL, DIM)
    })
    .await;
    let corpus = unit_vectors(96, DIM, 0xBACC_E010);
    let (shift_a, scale_a) = fit_calibration(DIM, 4, &unit_vectors(512, DIM, 0xBACC_E011));
    let (shift_c, scale_c) = fit_calibration(DIM, 4, &unit_vectors(512, DIM, 0xBACC_E012));
    assert_ne!(
        shift_a, shift_c,
        "the samples must fit different calibrations"
    );
    // A and B are calibrated alike; C under the other pair.
    for (addr, shift, scale, from) in [
        (&addr_a, &shift_a, &scale_a, 0usize),
        (&addr_b, &shift_a, &scale_a, 32usize),
        (&addr_c, &shift_c, &scale_c, 64usize),
    ] {
        calibrate_and_load(addr, shift, scale, &corpus[from * DIM..(from + 32) * DIM]).await;
    }
    let query = SearchRequest {
        field: "vector".into(),
        embedding_model: TEST_MODEL.into(),
        k: 3,
        vector: corpus[..DIM].to_vec(),
        ..Default::default()
    };
    // Alike: served, and the health line is empty.
    let alike = CoordinatorServiceImpl::new(vec![addr_a.clone(), addr_b.clone()])
        .with_topology_generation(1);
    let hits = SearchService::search(&alike, Request::new(query.clone()))
        .await
        .unwrap()
        .into_inner()
        .hits;
    assert_eq!(hits.len(), 3);
    let health = SearchService::cluster_health(&alike, health_request())
        .await
        .unwrap()
        .into_inner();
    assert!(
        health.provider_mismatch.is_empty(),
        "{}",
        health.provider_mismatch
    );

    // Two ways: refused before a shard is asked, named in health, and no
    // rows taken.
    let mixed = CoordinatorServiceImpl::new(vec![addr_a.clone(), addr_c.clone()])
        .with_topology_generation(1)
        .with_slot_offsets(vec![Some(0), Some(1_000)])
        .unwrap();
    check_two_ways_refused(&mixed, query).await;
    handle_a.abort();
    handle_b.abort();
    handle_c.abort();
}
