//! In-process coverage of the write path rules: vector backend lifecycle,
//! AddVectors validation, Flush persistence, and lossless search over
//! ingested data.

mod common;

use pipestream_search::harness::TEST_MODEL;
use pipestream_search::node::NodeConfig;
use pipestream_search::pb::node_service_client::NodeServiceClient;
use pipestream_search::pb::{AddVectorsRequest, FlushRequest, GetVectorBackendRequest};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use common::{fit_calibration, unit_vectors, DIM};

async fn push_batches(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    batches: Vec<AddVectorsRequest>,
) -> Result<pipestream_search::pb::AddVectorsResponse, tonic::Status> {
    let (tx, rx) = mpsc::channel(8);
    for batch in batches {
        tx.send(batch).await.unwrap();
    }
    drop(tx);
    Ok(
        pipestream_search::harness::add_vectors(client, ReceiverStream::new(rx))
            .await?
            .into_inner(),
    )
}

fn batch(vectors: Vec<f32>) -> AddVectorsRequest {
    AddVectorsRequest::vectors_only(vectors, 0, TEST_MODEL)
}

/// Seed the calibration, seed it again idempotently, then send another one.
async fn seed_then_reseed_then_disagree(
    client: &mut NodeServiceClient<tonic::transport::Channel>,
    shift: &[f32],
    scale: &[f32],
) {
    let first = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, shift, scale,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!first.already_configured);
    let second = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, shift, scale,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(second.already_configured);
    let conflicting = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM,
            4,
            &shift.iter().map(|x| x + 1.0).collect::<Vec<_>>(),
            scale,
        ))
        .await;
    assert_eq!(conflicting.unwrap_err().code(), tonic::Code::AlreadyExists);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calibration_lifecycle_and_ingest_rules() {
    let (addr, handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();

    // Fresh empty node: no calibration, no dim.
    let cal = client
        .get_vector_backend(GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert!(cal.descriptor.is_none());
    assert!(pipestream_search::harness::reported_calibration(&cal)
        .0
        .is_empty());

    // Malformed calibrations are INVALID_ARGUMENT.
    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(2_000, DIM, 0xCA11_0001));
    let bad = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM,
            4,
            &shift[..DIM - 1],
            &scale,
        ))
        .await;
    assert_eq!(bad.unwrap_err().code(), tonic::Code::InvalidArgument);

    seed_then_reseed_then_disagree(&mut client, &shift, &scale).await;

    // Ingest two batches: counts and first_id are exact.
    let resp = push_batches(
        &mut client,
        vec![
            batch(unit_vectors(500, DIM, 0xA000_0001)),
            batch(unit_vectors(700, DIM, 0xA000_0002)),
        ],
    )
    .await
    .unwrap();
    assert_eq!(resp.added, 1_200);
    assert_eq!(resp.total, 1_200);
    assert_eq!(resp.first_id, 0);

    // Once vectors exist, the backend configuration is locked.
    let locked = client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await;
    assert_eq!(locked.unwrap_err().code(), tonic::Code::FailedPrecondition);

    // Wrong-dim batch and wrong-dim query are INVALID_ARGUMENT.
    let wrong_dim = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(
            unit_vectors(10, 64, 0xA000_0003),
            64,
            TEST_MODEL,
        )],
    )
    .await;
    assert_eq!(wrong_dim.unwrap_err().code(), tonic::Code::InvalidArgument);

    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unseeded_from_scratch_add_constructs_index() {
    let (addr, handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();

    // No dim known and none supplied: FAILED_PRECONDITION.
    let no_dim = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(
            unit_vectors(10, DIM, 0xB0B0_0001),
            0,
            TEST_MODEL,
        )],
    )
    .await;
    assert_eq!(no_dim.unwrap_err().code(), tonic::Code::FailedPrecondition);

    // Supplying dim constructs an unseeded index. On the
    // explicit-calibration engine nothing fits on its own: the index
    // stays uncalibrated (plain TurboQuant, order-independent by
    // construction), and TQ+ arrives only through ConfigureVectorBackend
    // before the first add — which is what keeps a fleet's shards
    // comparable on purpose instead of by first-batch accident.
    let resp = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(
            unit_vectors(2_000, DIM, 0xB0B0_0002),
            DIM as u32,
            TEST_MODEL,
        )],
    )
    .await
    .unwrap();
    assert_eq!(resp.added, 2_000);
    let cal = client
        .get_vector_backend(GetVectorBackendRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(cal.descriptor.as_ref().unwrap().dim as usize, DIM);
    assert_eq!(cal.num_vectors, 2_000);
    let (shift, scale) = pipestream_search::harness::reported_calibration(&cal);
    assert!(
        shift.is_empty() && scale.is_empty(),
        "an unseeded index stays uncalibrated; nothing fits on its own"
    );

    handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_persists_and_reload_matches() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("turbovec_flush_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("shard.tv");

    let (shift, scale) = fit_calibration(DIM, 4, &unit_vectors(2_000, DIM, 0xCA11_0002));
    let vectors = unit_vectors(1_500, DIM, 0xA100_0001);

    let (addr, handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        index_path: Some(path.clone()),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    client
        .configure_vector_backend(pipestream_search::harness::embedded_backend_request(
            DIM, 4, &shift, &scale,
        ))
        .await
        .unwrap();
    push_batches(&mut client, vec![batch(vectors.clone())])
        .await
        .unwrap();

    let flushed = client.flush(FlushRequest {}).await.unwrap().into_inner();
    assert!(flushed.written);
    assert_eq!(flushed.num_vectors, 1_500);
    handle.abort();

    // The reloaded index must search identically to a freshly built one.
    let loaded = pipestream_search::vector::VectorIndex::load(
        pipestream_search::vector::EMBEDDED_TURBOVEC,
        &common::catalog::segment_vector(&path, 0),
    )
    .unwrap();
    assert_eq!(loaded.len(), 1_500);
    let query = unit_vectors(1, DIM, 0xA100_0002);
    let fresh = {
        let mut idx = pipestream_search::harness::seeded_index(DIM, 4, &shift, &scale);
        idx.add(&vectors, DIM).unwrap();
        idx
    };
    let a = loaded.search_unfiltered(&query, 10);
    let b = fresh.search_unfiltered(&query, 10);
    assert_eq!(a.scores, b.scores);
    assert_eq!(a.slots, b.slots);

    let _ = std::fs::remove_dir_all(&dir);
}

/// A batch with vectors names the model they came from, and the node takes
/// it only when its vector field holds that model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_batch_names_the_model_its_node_holds() {
    let model = TEST_MODEL;
    let (addr, handle) = common::start_empty_node(NodeConfig {
        vector_embedding: pipestream_search::harness::test_embedding(DIM),
        ..Default::default()
    })
    .await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let vectors = || unit_vectors(4, DIM, 0xA000_0010);

    let missing = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(vectors(), DIM as u32, "")],
    )
    .await
    .unwrap_err();
    assert_eq!(missing.code(), tonic::Code::InvalidArgument);
    assert!(missing.message().contains("embedding_model"), "{missing}");

    let other = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(
            vectors(),
            DIM as u32,
            "other-model",
        )],
    )
    .await
    .unwrap_err();
    assert_eq!(other.code(), tonic::Code::FailedPrecondition);
    assert!(
        other.message().contains("other-model") && other.message().contains(model),
        "{other}"
    );

    // A refused batch changes nothing; the right model is taken.
    let taken = push_batches(
        &mut client,
        vec![AddVectorsRequest::vectors_only(
            vectors(),
            DIM as u32,
            model,
        )],
    )
    .await
    .unwrap();
    assert_eq!((taken.first_id, taken.added), (0, 4));
    handle.abort();
}

/// A node that declares no embedding cannot confirm any model, so it takes
/// no vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_an_embedding_takes_no_vectors() {
    let (addr, handle) = common::start_empty_node(NodeConfig::default()).await;
    let mut client = NodeServiceClient::connect(addr).await.unwrap();
    let refused = push_batches(&mut client, vec![batch(unit_vectors(4, DIM, 0xA000_0011))])
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(
        refused.message().contains("declares no embedding"),
        "{refused}"
    );
    handle.abort();
}
